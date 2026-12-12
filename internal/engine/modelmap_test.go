package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"pi-workflow-controller/internal/contract"
	"pi-workflow-controller/internal/engine"
	"pi-workflow-controller/internal/runtime"
	"pi-workflow-controller/internal/testutil/protocol"
)

func TestLoadModelMap(t *testing.T) {
	dir := t.TempDir()
	for _, tc := range []struct {
		name, body, want string
		relative         bool
		models           engine.ModelMap
	}{
		{name: "valid", body: `{"provider-a/model-a":{"provider":"provider-b","id":"model-b"},"provider-a/model-c":{"provider":"provider-b","id":"model-b"}}`,
			models: engine.ModelMap{"provider-a/model-a": {Provider: "provider-b", ID: "model-b"}, "provider-a/model-c": {Provider: "provider-b", ID: "model-b"}}},
		// The key splits at its first "/": the rest is the id.
		{name: "slash inside id", body: `{"provider-a/accounts/a/models/model-a":{"provider":"provider-b","id":"route/model-b"}}`,
			models: engine.ModelMap{"provider-a/accounts/a/models/model-a": {Provider: "provider-b", ID: "route/model-b"}}},
		{name: "thinking in value", body: `{"provider-a/model-a":{"provider":"provider-b","id":"model-b","thinking":"low"}}`, want: "unknown field"},
		{name: "thinking capitalized", body: `{"provider-a/model-a":{"provider":"provider-b","id":"model-b","Thinking":"low"}}`, want: "unknown field"},
		{name: "unknown field", body: `{"provider-a/model-a":{"provider":"provider-b","id":"model-b","note":"x"}}`, want: "unknown field"},
		{name: "empty map", body: `{}`, want: "lists no model"},
		{name: "null", body: `null`, want: "lists no model"},
		{name: "not an object", body: `["provider-a/model-a"]`, want: "model map file"},
		{name: "malformed", body: `{"provider-a/model-a":`, want: "model map file"},
		{name: "trailing data", body: `{"provider-a/model-a":{"provider":"provider-b","id":"model-b"}} {}`, want: "data after"},
		{name: "key without slash", body: `{"model-a":{"provider":"provider-b","id":"model-b"}}`, want: "not provider/id"},
		{name: "key without provider", body: `{"/model-a":{"provider":"provider-b","id":"model-b"}}`, want: "not provider/id"},
		{name: "key without id", body: `{"provider-a/":{"provider":"provider-b","id":"model-b"}}`, want: "not provider/id"},
		{name: "empty provider", body: `{"provider-a/model-a":{"provider":"","id":"model-b"}}`, want: "needs provider and id"},
		{name: "missing id", body: `{"provider-a/model-a":{"provider":"provider-b"}}`, want: "needs provider and id"},
		{name: "null value", body: `{"provider-a/model-a":null}`, want: "needs provider and id"},
		{name: "relative path", body: `{"provider-a/model-a":{"provider":"provider-b","id":"model-b"}}`, relative: true, want: "not absolute"},
		{name: "missing file", want: "no such file"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(dir, strings.ReplaceAll(tc.name, " ", "-")+".json")
			if tc.body != "" {
				if err := os.WriteFile(path, []byte(tc.body), 0600); err != nil {
					t.Fatal(err)
				}
			}
			if tc.relative {
				t.Chdir(dir)
				path = filepath.Base(path)
			}
			models, err := engine.LoadModelMap(path)
			if tc.want != "" {
				if err == nil || !strings.Contains(err.Error(), tc.want) || models != nil {
					t.Fatalf("models=%v err=%v, want %q", models, err, tc.want)
				}
				return
			}
			if err != nil || !reflect.DeepEqual(models, tc.models) {
				t.Fatalf("models=%v err=%v, want %v", models, err, tc.models)
			}
		})
	}
}

// A mapped session starts the mapped model with the declared thinking, the
// handle and the committed role hold it, and the runtime drift checks of a
// Step compare against it. An unlisted model fails closed before any session
// is allocated. Only the Pi RPC boundary is a fixture.
func TestEngineProtocolModelMap(t *testing.T) {
	declared := runtime.ModelSpec{Provider: "provider-a", ID: "accounts/a/model-a", Thinking: "high"}
	mapped := runtime.ModelSpec{Provider: "provider-b", ID: "route/model-b", Thinking: "high"}
	for _, tc := range []struct {
		name     string
		models   engine.ModelMap
		want     runtime.ModelSpec
		unlisted bool
	}{
		{name: "no map", want: declared},
		{name: "mapped", models: engine.ModelMap{"provider-a/accounts/a/model-a": {Provider: "provider-b", ID: "route/model-b"}}, want: mapped},
		{name: "unlisted", models: engine.ModelMap{"provider-a/model-c": {Provider: "provider-b", ID: "route/model-b"}}, unlisted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := t.TempDir()
			bridge := filepath.Join(base, "bridge")
			if err := os.Mkdir(bridge, 0700); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			host, err := protocol.NewHost(ctx, 8)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := host.Close(); err != nil {
					t.Error(err)
				}
			}()
			executable, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			const uri = "https://fixture.local/model-map.json"
			schemas, err := contract.NewRegistry([]contract.Resource{{URI: uri, JSON: json.RawMessage(`{"type":"object","required":["value","source"],"additionalProperties":false,"properties":{"value":{"type":"string"},"source":{"type":"string"}}}`)}}, []contract.SchemaDefinition{{ID: "data.v1", URI: uri}})
			if err != nil {
				t.Fatal(err)
			}
			policy := engine.DefaultRunPolicy()
			policy.Runtime.StartupTimeout = 5 * time.Second
			policy.Runtime.HealthInterval = time.Hour
			role := engine.RoleSpec{Name: "worker", Model: declared}
			definition := engine.Definition{Name: "model-map", Version: "v1", Policy: policy, Execute: func(ctx context.Context, r *engine.Run, _ engine.Input) (engine.Result, error) {
				h, err := r.OpenSession(ctx, role)
				if tc.unlisted {
					var f *engine.Failure
					if h != nil || !errors.As(err, &f) || f.Code != engine.InvalidDefinition || !strings.Contains(f.Message, "provider-a/accounts/a/model-a") {
						return engine.Result{}, fmt.Errorf("unlisted model not rejected: handle=%v err=%v", h, err)
					}
					if snapshot := r.Snapshot(); len(snapshot.Sessions) != 0 {
						return engine.Result{}, fmt.Errorf("unlisted model allocated a session: %+v", snapshot.Sessions)
					}
					return engine.Result{}, err
				}
				if err != nil {
					return engine.Result{}, err
				}
				go func() {
					for e := range host.Events() {
						if e.Message.Type == "prompt" {
							_ = e.Reply(protocol.Control{Type: "settle"})
						}
					}
				}()
				step, err := r.Root().Step(ctx, engine.StepSpec{Key: "mapped", Session: h, Prompt: "anonymous value", Output: contract.Spec{SchemaID: "data.v1"}})
				if err != nil {
					return engine.Result{}, err
				}
				if _, err := r.CloseSessionReport(ctx, h); err != nil {
					return engine.Result{}, err
				}
				return engine.Result{Outputs: map[string]contract.Ref{"mapped": step.Output}}, nil
			}}
			opts := engine.Options{BaseDir: base, Schemas: schemas, ModelMap: tc.models, RuntimeOptions: runtime.Options{Executable: executable, Args: []string{"-test.run=^TestEngineProtocolSubprocess$", "--"}, Env: []string{"PWC_ENGINE_PROTOCOL=1", "PWC_ENGINE_CONTROL=" + host.Addr().String(), "GORACE=atexit_sleep_ms=0"}, BridgeDir: bridge}}
			r, err := engine.New(ctx, definition, engine.Input{Prompt: "anonymous model map", LaunchCWD: base}, opts)
			if err != nil {
				t.Fatal(err)
			}
			for key := range tc.models {
				// New keeps its own copy.
				tc.models[key] = runtime.ModelSpec{Provider: "changed-after-New", ID: "model-x"}
			}
			report := r.Execute()
			if role.Model != declared {
				t.Fatal("caller role changed")
			}
			var failure *engine.Failure
			if tc.unlisted {
				if report.Outcome != engine.Failed || !errors.As(report.Failure, &failure) || failure.Code != engine.InvalidDefinition || len(report.Cleanup) != 0 {
					t.Fatalf("unlisted outcome: %+v", report)
				}
				if entries, err := os.ReadDir(filepath.Join(r.Dir(), "sessions")); len(entries) != 0 || (err != nil && !errors.Is(err, os.ErrNotExist)) {
					t.Fatalf("unlisted model created session resources: %v %v", entries, err)
				}
			} else if report.Outcome != engine.Succeeded || len(report.CleanupErrors) != 0 || len(report.FinalizationErrors) != 0 {
				t.Fatalf("outcome: %+v", report)
			}
			var persisted engine.Snapshot
			if err := protocol.ReadJSON(filepath.Join(r.Dir(), "run.json"), &persisted); err != nil {
				t.Fatal(err)
			}
			starting := []runtime.ModelSpec{}
			raw, err := os.ReadFile(filepath.Join(r.Dir(), "events.jsonl"))
			if err != nil {
				t.Fatal(err)
			}
			for decoder := json.NewDecoder(strings.NewReader(string(raw))); ; {
				var event struct {
					Kind    string `json:"kind"`
					Details struct {
						Role engine.RoleSpec `json:"role"`
					} `json:"details"`
				}
				if err := decoder.Decode(&event); errors.Is(err, io.EOF) {
					break
				} else if err != nil {
					t.Fatal(err)
				}
				if event.Kind == "SessionStarting" {
					starting = append(starting, event.Details.Role.Model)
				}
			}
			if tc.unlisted {
				if len(starting) != 0 || len(persisted.Sessions) != 0 || len(persisted.Attempts) != 0 {
					t.Fatalf("unlisted model committed a session: %v %+v", starting, persisted.Sessions)
				}
				return
			}
			if len(starting) != 1 || starting[0] != tc.want || len(persisted.Sessions) != 1 {
				t.Fatalf("committed starting models %v, want %+v", starting, tc.want)
			}
			for _, session := range persisted.Sessions {
				if session.Role.Model != tc.want || session.State != "Closed" {
					t.Fatalf("persisted session: %+v", session)
				}
			}
		})
	}
}
