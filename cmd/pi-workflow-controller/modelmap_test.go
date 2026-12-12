package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"pi-workflow-controller/internal/engine"
	"pi-workflow-controller/internal/runtime"
	"pi-workflow-controller/internal/testutil/protocol"
	"pi-workflow-controller/internal/workflows/triage"
)

func cliModelMapFile(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "model-map.json")
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

// mainOptions loads PWC_MODEL_MAP into the engine options; a bad file fails
// before any command, and list still works with a valid one.
func TestCLIMainOptionsModelMap(t *testing.T) {
	valid := `{"provider-a/model-a":{"provider":"provider-b","id":"model-b"}}`
	for _, tc := range []struct {
		name, path, want string
		models           engine.ModelMap
	}{
		{name: "unset"},
		{name: "valid", path: cliModelMapFile(t, valid), models: engine.ModelMap{"provider-a/model-a": {Provider: "provider-b", ID: "model-b"}}},
		{name: "relative", path: "model-map.json", want: "not absolute"},
		{name: "missing file", path: filepath.Join(t.TempDir(), "missing.json"), want: "no such file"},
		{name: "thinking", path: cliModelMapFile(t, `{"provider-a/model-a":{"provider":"provider-b","id":"model-b","thinking":"low"}}`), want: "unknown field"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := map[string]string{modelMapEnv: tc.path, triage.SkillsDirEnv: "/skills"}
			opts, err := mainOptions(func(key string) string { return env[key] })
			if tc.want != "" {
				if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.HasPrefix(err.Error(), modelMapEnv+": ") {
					t.Fatalf("err = %v, want %q", err, tc.want)
				}
				return
			}
			if err != nil || !reflect.DeepEqual(opts.engine.ModelMap, tc.models) {
				t.Fatalf("model map = %v err = %v, want %v", opts.engine.ModelMap, err, tc.models)
			}
			var stdout, stderr bytes.Buffer
			if code := run([]string{"list"}, strings.NewReader(""), &stdout, &stderr, opts); code != 0 || !strings.Contains(stdout.String(), triage.Name+"\t") || stderr.Len() != 0 {
				t.Fatalf("list exit=%d stdout=%q stderr=%q", code, &stdout, &stderr)
			}
		})
	}
}

// The binary exits before any command when PWC_MODEL_MAP is invalid: no
// task directory, no Pi.
func TestCLIMainInvalidModelMapFailsEveryCommand(t *testing.T) {
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	bad := cliModelMapFile(t, `{}`)
	for _, command := range []string{"list", "run"} {
		t.Run(command, func(t *testing.T) {
			home := t.TempDir()
			cmd := exec.Command(executable, "-test.run=^TestCLIMainSubprocess$")
			cmd.Dir = t.TempDir()
			cmd.Env = append(os.Environ(), "PWC_CLI_MAIN=1", "PWC_CLI_MAIN_COMMAND="+command, "HOME="+home, "PWC_PI_CWD="+t.TempDir(), modelMapEnv+"="+bad)
			out, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != 2 || !strings.Contains(string(out), modelMapEnv+": model map file lists no model") {
				t.Fatalf("main: %v\n%s", err, out)
			}
			if _, err := os.Stat(filepath.Join(home, "WIP")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("invalid model map created a task: %v", err)
			}
		})
	}
}

// A run binds the mapped model: the fake Pi starts with it, the Steps pass
// the drift checks and run.json records it. An unlisted model fails before
// any Pi starts.
func TestCLIModelMapRun(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		unlisted   bool
	}{
		{name: "mapped", body: `{"fixture/model":{"provider":"provider-b","id":"model-b"}}`},
		{name: "unlisted", body: `{"provider-a/model-a":{"provider":"provider-b","id":"model-b"}}`, unlisted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			home := t.TempDir()
			t.Setenv("HOME", home)
			t.Setenv("PWC_PI_CWD", "")
			bridge := filepath.Join(home, "bridge")
			if err := os.Mkdir(bridge, 0700); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
			defer cancel()
			host, err := protocol.NewHost(ctx, 16)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := host.Close(); err != nil {
					t.Error(err)
				}
			}()
			env := map[string]string{modelMapEnv: cliModelMapFile(t, tc.body)}
			loaded, err := mainOptions(func(key string) string { return env[key] })
			if err != nil {
				t.Fatal(err)
			}
			opts := cliProtocolOptions(t, host.Addr().String(), bridge, "")
			opts.engine.ModelMap = loaded.engine.ModelMap
			marker := filepath.Join(home, "pi-started")
			if tc.unlisted {
				// A set version skips the CLI's version probe, so only a
				// session start would run the marked fake Pi.
				opts.engine.PiVersion = "0.84.3"
				opts.engine.RuntimeOptions.Env = append(opts.engine.RuntimeOptions.Env, "PWC_CLI_PI_MARKER="+marker)
			}
			var stdout, stderr bytes.Buffer
			code, done := 0, make(chan struct{})
			go func() {
				code = run([]string{"run", "protocol", "hello"}, strings.NewReader(""), &stdout, &stderr, opts)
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
			runs, err := filepath.Glob(filepath.Join(home, "WIP", "*", "runs", "*"))
			if err != nil || len(runs) != 1 {
				t.Fatalf("runs = %v %v", runs, err)
			}
			var s engine.Snapshot
			cliReadJSON(t, filepath.Join(runs[0], "run.json"), &s)
			if tc.unlisted {
				if code != 1 || prompts != 0 || s.State != engine.Failed || len(s.Sessions) != 0 || !strings.Contains(stdout.String(), "model map lists no model fixture/model") {
					t.Fatalf("exit=%d prompts=%d state=%s sessions=%v stdout=%s", code, prompts, s.State, s.Sessions, &stdout)
				}
				if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("unlisted model started Pi: %v", err)
				}
				return
			}
			if code != 0 || stderr.Len() != 0 || prompts != 2 || s.State != engine.Succeeded || len(s.Sessions) != 1 {
				t.Fatalf("exit=%d prompts=%d stderr=%s snapshot=%+v", code, prompts, &stderr, s)
			}
			for _, session := range s.Sessions {
				if want := (runtime.ModelSpec{Provider: "provider-b", ID: "model-b", Thinking: "high"}); session.Role.Model != want {
					t.Fatalf("session runs %+v, want %+v", session.Role.Model, want)
				}
			}
		})
	}
}
