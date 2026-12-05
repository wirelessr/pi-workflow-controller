package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"pi-workflow-controller/internal/engine"
	"pi-workflow-controller/internal/runtime"
	"pi-workflow-controller/internal/runtime/shadow"
	"pi-workflow-controller/internal/testutil/protocol"
	"pi-workflow-controller/internal/workflows"
	"pi-workflow-controller/internal/workflows/triage"
)

func TestCLIMainOptionsStrategy(t *testing.T) {
	model := func(id string) string { return `{"provider":"p","id":"` + id + `","thinking":"high"}` }
	strategyFile := func(roles string) string {
		path := filepath.Join(t.TempDir(), "strategy.json")
		if err := os.WriteFile(path, []byte(`{"pick":"b","reserve":"5m","shadow_wait":"2m","roles":{`+roles+`}}`), 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	for _, tc := range []struct {
		name, path, want string
	}{
		{"unset", "", ""},
		{"valid", strategyFile(`"triage-verify-pro":{"a":` + model("a") + `,"b":` + model("b") + `}`), ""},
		{"missing file", filepath.Join(t.TempDir(), "missing.json"), shadow.StrategyEnv},
		{"invalid file", strategyFile(`"triage-report":{"a":` + model("a") + `}`), "needs a and b"},
		{"unknown role", strategyFile(`"worker":{"a":` + model("a") + `,"b":` + model("b") + `}`), "not a jira-triage role"},
		{"shared field", strategyFile(`"triage-fact-check":{"a":` + model("a") + `,"b":` + model("b") + `}`), "unlisted role triage-audit"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := map[string]string{shadow.StrategyEnv: tc.path, triage.SkillsDirEnv: "/skills"}
			opts, err := mainOptions(func(key string) string { return env[key] })
			if tc.want != "" {
				if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), shadow.StrategyEnv) {
					t.Fatalf("err = %v, want %q", err, tc.want)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var names, want []string
			for _, d := range opts.definitions {
				names = append(names, d.Name)
			}
			for _, d := range workflows.Definitions("/skills", "", "") {
				want = append(want, d.Name)
			}
			if !slices.Equal(names, want) || len(opts.resources) == 0 || len(opts.schemas) == 0 {
				t.Fatalf("definitions = %v, want %v", names, want)
			}
			if (opts.strategy != nil) != (tc.path != "") {
				t.Fatalf("strategy = %+v", opts.strategy)
			}
			if opts.strategy != nil && (opts.strategy.Arm != "b" || opts.strategy.ShadowWait != 2*time.Minute) {
				t.Fatalf("strategy = %+v", opts.strategy)
			}
		})
	}
}

func cliStrategy() *shadow.Strategy {
	return &shadow.Strategy{Pick: "a", Arm: "a", ShadowWait: 10 * time.Second, Roles: map[string]shadow.Pair{"worker": {
		A: runtime.ModelSpec{Provider: "fixture", ID: "model", Thinking: "high"}, B: runtime.ModelSpec{Provider: "fixture", ID: "model-b", Thinking: "low"}}}}
}

// A strategy is for jira-triage only: any other workflow fails before a
// task or Pi starts.
func TestCLIStrategyOtherWorkflow(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("PWC_PI_CWD", "")
	marker := filepath.Join(home, "pi-started")
	opts := cliProtocolOptions(t, "", "", "")
	opts.engine.RuntimeOptions.Env = append(opts.engine.RuntimeOptions.Env, "PWC_CLI_PI_MARKER="+marker)
	opts.strategy = cliStrategy()
	var stdout, stderr bytes.Buffer
	if code := run([]string{"run", "protocol", "hello"}, strings.NewReader(""), &stdout, &stderr, opts); code != 2 || stdout.Len() != 0 || !strings.Contains(stderr.String(), shadow.StrategyEnv+" applies only to jira-triage, not protocol") {
		t.Fatalf("exit=%d stdout=%q stderr=%q", code, &stdout, &stderr)
	}
	for _, path := range []string{filepath.Join(home, "WIP"), marker} {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("side effect at %s: %v", path, err)
		}
	}
}

// With a strategy the CLI builds the two Pi runtimes itself, binds the
// primary's observations to the run and runs a shadow next to the role.
func TestCLIStrategyRun(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("PWC_PI_CWD", "")
	bridge := filepath.Join(home, "bridge")
	if err := os.Mkdir(bridge, 0700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	host, err := protocol.NewHost(ctx, 32)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := host.Close(); err != nil {
			t.Error(err)
		}
	}()
	opts := cliProtocolOptions(t, host.Addr().String(), bridge, "")
	opts.definitions[0].Name = triage.Name
	opts.strategy = cliStrategy()
	var stdout, stderr bytes.Buffer
	code, done := 0, make(chan struct{})
	go func() {
		code = run([]string{"run", triage.Name, "hello"}, strings.NewReader(""), &stdout, &stderr, opts)
		close(done)
	}()
	prompts := 0
loop:
	for {
		select {
		case <-done:
			break loop
		case <-ctx.Done():
			t.Fatal("CLI run exceeded its deadline")
		case e := <-host.Events():
			if e.Err != nil {
				t.Fatal(e.Err)
			}
			if e.Message.Type == "prompt" {
				prompts++
				if err := e.Reply(protocol.Control{Type: "settle"}); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	if code != 0 || stderr.Len() != 0 || prompts != 3 {
		t.Fatalf("exit=%d prompts=%d stderr=%s stdout=%s", code, prompts, &stderr, &stdout)
	}
	runs, err := filepath.Glob(filepath.Join(home, "WIP", "*", "runs", "*"))
	if err != nil || len(runs) != 1 {
		t.Fatalf("runs = %v %v", runs, err)
	}
	dir := runs[0]
	var s engine.Snapshot
	cliReadJSON(t, filepath.Join(dir, "run.json"), &s)
	if s.State != engine.Succeeded || s.PiVersion != "0.84.3" || len(s.Sessions) != 1 {
		t.Fatalf("snapshot = %+v", s)
	}
	var handle string
	for id := range s.Sessions {
		handle = id
	}
	var side struct {
		Arm      string `json:"arm"`
		Executes []struct {
			Status string `json:"status"`
		} `json:"executes"`
		ShadowIdentity *runtime.Identity      `json:"shadow_identity"`
		ShadowCleanup  *runtime.CleanupReport `json:"shadow_cleanup"`
	}
	cliReadJSON(t, filepath.Join(dir, "sessions", handle+"-shadow", "shadow.json"), &side)
	if side.Arm != "a" || len(side.Executes) != 2 || side.Executes[0].Status != "succeeded" || side.Executes[1].Status != "skipped:reused" || side.ShadowCleanup == nil || !side.ShadowCleanup.ConfirmsLocalClose(side.ShadowIdentity.SessionID) {
		t.Fatalf("sidecar = %+v", side)
	}
	// Observations reach the run through the late-bound observer, and only
	// from the primary.
	f, err := os.Open(filepath.Join(dir, "events.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	observed := 0
	for decoder := json.NewDecoder(f); ; {
		var event struct {
			Kind    string                    `json:"kind"`
			Details struct{ HandleID string } `json:"details"`
		}
		if err := decoder.Decode(&event); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		if event.Kind == "SessionObservation" {
			if event.Details.HandleID != handle {
				t.Fatalf("observation from %s", event.Details.HandleID)
			}
			observed++
		}
	}
	if observed == 0 {
		t.Fatal("no primary observation reached the run")
	}
}
