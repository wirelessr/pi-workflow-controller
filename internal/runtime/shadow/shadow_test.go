package shadow_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"pi-workflow-controller/internal/contract"
	"pi-workflow-controller/internal/engine"
	"pi-workflow-controller/internal/runtime"
	"pi-workflow-controller/internal/runtime/shadow"
	"pi-workflow-controller/internal/testutil/protocol"
)

// TestShadowProtocolSubprocess is the fake Pi process: only the external
// Pi RPC boundary is replaced, never the engine, Store or runtime.
func TestShadowProtocolSubprocess(t *testing.T) {
	if os.Getenv("PWC_SHADOW_PROTOCOL") != "1" {
		return
	}
	for _, arg := range os.Args {
		if arg == "--version" {
			fmt.Println("0.84.3")
			os.Exit(0)
		}
	}
	// A broken protocol frame fails readiness while abort goes unanswered,
	// so the startup cleanup is unconfirmed.
	if os.Getenv("PWC_SHADOW_BREAK_START") == "1" {
		fmt.Println("not-json")
		_, _ = io.Copy(io.Discard, os.Stdin)
		os.Exit(0)
	}
	// Discovery goes to a directory the runtime does not read, so Start
	// waits until the gate file opens and a broken frame fails it.
	if gate := os.Getenv("PWC_SHADOW_PRIMARY_GATE"); gate != "" {
		if err := os.Setenv("PI_BRIDGE_DIR", gate); err != nil {
			os.Exit(2)
		}
		go func() {
			for {
				if _, err := os.Stat(filepath.Join(gate, "open")); err == nil {
					fmt.Println("not-json")
					return
				}
				time.Sleep(10 * time.Millisecond)
			}
		}()
	}
	if err := protocol.Serve(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	os.Exit(0)
}

var (
	primaryModel = runtime.ModelSpec{Provider: "fixture", ID: "model-a", Thinking: "high"}
	otherModel   = runtime.ModelSpec{Provider: "fixture", ID: "model-b", Thinking: "low"}
	worker       = engine.RoleSpec{Name: "worker", Model: primaryModel}
)

func strategy(wait, reserve time.Duration) shadow.Strategy {
	return shadow.Strategy{Pick: "a", Arm: "a", ShadowWait: wait, Reserve: reserve, Roles: map[string]shadow.Pair{"worker": {A: primaryModel, B: otherModel}}}
}

// sidecar mirrors the documented shadow.json interface; decoding it with
// unknown fields disallowed locks the key set.
type sidecar struct {
	Version          int                    `json:"version"`
	Role             string                 `json:"role"`
	Pick             string                 `json:"pick"`
	Arm              string                 `json:"arm"`
	PrimaryModel     runtime.ModelSpec      `json:"primary_model"`
	ShadowModel      runtime.ModelSpec      `json:"shadow_model"`
	Invocation       string                 `json:"invocation"`
	Handle           string                 `json:"handle"`
	Executes         []sidecarExecute       `json:"executes"`
	ShadowIdentity   *runtime.Identity      `json:"shadow_identity"`
	ShadowCleanup    *runtime.CleanupReport `json:"shadow_cleanup"`
	ShadowTerminated bool                   `json:"shadow_terminated"`
	ShadowStartError *string                `json:"shadow_start_error"`
}

type sidecarExecute struct {
	Attempt    string     `json:"attempt"`
	Status     string     `json:"status"`
	Started    *time.Time `json:"started"`
	Ended      *time.Time `json:"ended"`
	WaitedMS   int64      `json:"waited_ms"`
	Candidate  *string    `json:"candidate"`
	AttemptDir string     `json:"attempt_dir"`
}

type setup struct {
	strategy shadow.Strategy
	// rewrites gets the run directory and the shadow directory.
	rewrites func(runDir, shadowDir string) []shadow.Rewrite
	// primaryExe and shadowExe replace the fixture executable when set.
	primaryExe, shadowExe string
	// primaryEnv and shadowEnv extend the fixture environment of one side.
	primaryEnv, shadowEnv []string
	// attemptTimeout replaces the policy's attempt timeout when set.
	attemptTimeout time.Duration
	// onHello sees the hellos so far after each one; it must not block.
	onHello func(bridge string, hellos []protocol.Control)
	// answer returns the fixture's prompt ack for a primary or shadow
	// dispatch; "" settles.
	answer   func(isShadow bool) string
	workflow engine.Workflow
}

type outcome struct {
	report  engine.Report
	dir     string
	bridge  string
	hellos  []protocol.Control
	prompts []protocol.Control
}

func isShadowPath(path string) bool {
	return strings.Contains(path, "-shadow"+string(filepath.Separator))
}

// runShadow executes s.workflow over the real engine, Store and runtime,
// with the decorator between the engine and two Pi runtimes.
func runShadow(t *testing.T, s setup) outcome {
	t.Helper()
	dir := t.TempDir()
	bridge := filepath.Join(dir, "bridge")
	if err := os.Mkdir(bridge, 0700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	host, err := protocol.NewHost(ctx, 32)
	if err != nil {
		t.Fatal(err)
	}
	var r *engine.Run
	done := make(chan struct{})
	protocol.RegisterCleanup(t, host, func() <-chan struct{} {
		cancel()
		if r != nil {
			r.Cancel(engine.OriginControllerUser)
			return done
		}
		return nil
	}, 10*time.Second, "fixture host close: ", "fixture run did not join")
	policy := engine.DefaultRunPolicy()
	policy.RunTimeout = 50 * time.Second
	policy.AttemptTimeout = 20 * time.Second
	if s.attemptTimeout > 0 {
		policy.AttemptTimeout = s.attemptTimeout
	}
	policy.Runtime.StartupTimeout = 5 * time.Second
	policy.Runtime.RPCTimeout = 2 * time.Second
	policy.Runtime.PromptAckTimeout = 2 * time.Second
	policy.Runtime.PromptObservationTimeout = 5 * time.Second
	policy.Runtime.AbortGrace = 300 * time.Millisecond
	policy.Runtime.CleanupTimeout = 4 * time.Second
	policy.Runtime.HealthInterval = time.Hour
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	options := func(executable string) runtime.Options {
		if executable == "" {
			executable = exe
		}
		return runtime.Options{Executable: executable, Args: []string{"-test.run=^TestShadowProtocolSubprocess$", "--"},
			Env:       []string{"PWC_SHADOW_PROTOCOL=1", "PWC_ENGINE_CONTROL=" + host.Addr().String(), "GORACE=atexit_sleep_ms=0"},
			BridgeDir: bridge, Policy: policy.Runtime}
	}
	po := options(s.primaryExe)
	po.Env = append(po.Env, s.primaryEnv...)
	po.Observe = func(ctx context.Context, o runtime.Observation) error { return r.Observe(ctx, o) }
	primary, err := runtime.New(po)
	if err != nil {
		t.Fatal(err)
	}
	so := options(s.shadowExe)
	so.Env = append(so.Env, s.shadowEnv...)
	shadowPi, err := runtime.New(so)
	if err != nil {
		t.Fatal(err)
	}
	var runDir string
	o := shadow.Options{Primary: primary, Shadow: shadowPi, Strategy: s.strategy}
	if s.rewrites != nil {
		o.Rewrites = func(shadowDir string) []shadow.Rewrite { return s.rewrites(runDir, shadowDir) }
	}
	decorator, err := shadow.New(o)
	if err != nil {
		t.Fatal(err)
	}
	const uri = "https://fixture.local/data.json"
	schemas, err := contract.NewRegistry([]contract.Resource{{URI: uri, JSON: json.RawMessage(`{"type":"object","required":["value","source"],"additionalProperties":false,"properties":{"value":{"type":"string"},"source":{"type":"string"}}}`)}}, []contract.SchemaDefinition{{ID: "data.v1", URI: uri}})
	if err != nil {
		t.Fatal(err)
	}
	r, err = engine.New(ctx, engine.Definition{Name: "shadow-fixture", Version: "1", Policy: policy, Execute: s.workflow}, engine.Input{Prompt: "anonymous shadow run", LaunchCWD: dir}, engine.Options{BaseDir: dir, Schemas: schemas, Runtime: decorator, PiVersion: "0.84.3"})
	if err != nil {
		t.Fatal(err)
	}
	runDir = r.Dir()
	out := outcome{dir: r.Dir(), bridge: bridge}
	go func() { out.report = r.Execute(); close(done) }()
	for {
		select {
		case <-done:
			return out
		case <-ctx.Done():
			t.Fatal("shadow fixture exceeded its deadline")
		case e, ok := <-host.Events():
			if !ok {
				t.Fatal("fixture host events closed")
			}
			if e.Err != nil {
				t.Fatalf("fixture host event: %v", e.Err)
			}
			switch e.Message.Type {
			case "hello":
				out.hellos = append(out.hellos, e.Message)
				if s.onHello != nil {
					s.onHello(bridge, out.hellos)
				}
			case "prompt":
				out.prompts = append(out.prompts, e.Message)
				ack := ""
				if s.answer != nil {
					ack = s.answer(isShadowPath(e.Message.RequestPath))
				}
				if ack == "" {
					ack = "settle"
				}
				if err := e.Reply(protocol.Control{Type: ack}); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
}

func readSidecar(t *testing.T, path string) sidecar {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var s sidecar
	if err := decoder.Decode(&s); err != nil {
		t.Fatalf("sidecar %s: %v", path, err)
	}
	return s
}

// shadowDir returns the run's only session handle and its shadow directory.
func shadowDir(t *testing.T, o outcome) (string, string) {
	t.Helper()
	if len(o.report.Snapshot.Sessions) != 1 {
		t.Fatalf("engine sessions = %+v, want only the primary", o.report.Snapshot.Sessions)
	}
	for id := range o.report.Snapshot.Sessions {
		return id, filepath.Join(o.dir, "sessions", id+"-shadow")
	}
	panic("unreachable")
}

// twoSteps runs a first and a second Step on one worker session and closes
// it strictly; first's prompt names the run's scratch directory.
func twoSteps(firstFeedback bool, closed *runtime.CleanupReport, steps *[2]engine.StepResult) engine.Workflow {
	return func(ctx context.Context, r *engine.Run, _ engine.Input) (engine.Result, error) {
		h, err := r.OpenSession(ctx, worker)
		if err != nil {
			return engine.Result{}, err
		}
		spec := engine.StepSpec{Key: "first", Session: h, Prompt: `{"workspace":"` + filepath.Join(r.Dir(), "scratch") + `"}`, Output: contract.Spec{SchemaID: "data.v1"}}
		if firstFeedback {
			spec.Feedback = &engine.Feedback{Message: "rerun after a timeout"}
		}
		if steps[0], err = r.Root().Step(ctx, spec); err != nil {
			return engine.Result{}, err
		}
		if steps[1], err = r.Root().Step(ctx, engine.StepSpec{Key: "second", Session: h, Prompt: "again", Output: contract.Spec{SchemaID: "data.v1"}}); err != nil {
			return engine.Result{}, err
		}
		report, err := r.CloseSessionReport(ctx, h)
		*closed = report
		if err != nil {
			return engine.Result{}, err
		}
		if !report.ConfirmsLocalClose(steps[1].Execution.SessionID) {
			return engine.Result{}, fmt.Errorf("close not confirmed: %+v", report)
		}
		return engine.Result{Outputs: map[string]contract.Ref{"out": steps[1].Output}}, nil
	}
}

func scratchRewrite(runDir, shadowDir string) []shadow.Rewrite {
	return []shadow.Rewrite{{From: filepath.Join(runDir, "scratch"), To: filepath.Join(shadowDir, shadow.WorkDir)}}
}

// A shadow starts and closes next to its primary, receives the first
// dispatch with its attempt paths and workspace rewritten, and leaves the
// run Succeeded with only the primary in the Store.
func TestShadowRunSucceeds(t *testing.T) {
	var closed runtime.CleanupReport
	var steps [2]engine.StepResult
	o := runShadow(t, setup{strategy: strategy(10*time.Second, 0), rewrites: scratchRewrite, workflow: twoSteps(false, &closed, &steps)})
	if o.report.Outcome != engine.Succeeded || o.report.ExitCode != 0 || len(o.report.CleanupErrors) != 0 {
		t.Fatalf("report = %+v", o.report)
	}
	handle, dir := shadowDir(t, o)
	s := readSidecar(t, filepath.Join(dir, "shadow.json"))

	// Both sessions started and closed with local confirmation.
	if len(o.hellos) != 2 || o.hellos[0].SessionID == o.hellos[1].SessionID {
		t.Fatalf("hellos = %+v", o.hellos)
	}
	if s.ShadowIdentity == nil || s.ShadowIdentity.HandleID != handle+"-shadow" || s.ShadowCleanup == nil || !s.ShadowCleanup.ConfirmsLocalClose(s.ShadowIdentity.SessionID) || s.ShadowStartError != nil {
		t.Fatalf("shadow identity/cleanup = %+v %+v", s.ShadowIdentity, s.ShadowCleanup)
	}
	if len(closed.Unconfirmed) != 0 || closed.Identity.HandleID != handle {
		t.Fatalf("primary close report = %+v", closed)
	}
	entries, err := os.ReadDir(o.bridge)
	if err != nil || len(entries) != 0 {
		t.Fatalf("discovery left behind: %v %v", entries, err)
	}

	// Three dispatches: both Steps on the primary, only the first on the shadow.
	var shadowPrompts, primaryPrompts []protocol.Control
	for _, p := range o.prompts {
		if isShadowPath(p.RequestPath) {
			shadowPrompts = append(shadowPrompts, p)
		} else {
			primaryPrompts = append(primaryPrompts, p)
		}
	}
	if len(primaryPrompts) != 2 || len(shadowPrompts) != 1 {
		t.Fatalf("prompts = %+v", o.prompts)
	}
	first := steps[0]
	primaryAttempt := filepath.Dir(primaryPrompts[0].RequestPath)
	shadowAttempt := filepath.Join(dir, "attempts", first.AttemptID)
	sp := shadowPrompts[0]
	if sp.RequestPath != filepath.Join(shadowAttempt, "request.json") || sp.CandidatePath != filepath.Join(shadowAttempt, "candidate.json") {
		t.Fatalf("shadow paths = %s %s", sp.RequestPath, sp.CandidatePath)
	}
	if strings.Contains(sp.Message, primaryAttempt) || !strings.Contains(sp.Message, filepath.Join(shadowAttempt, "evidence")) || sp.Message != strings.ReplaceAll(primaryPrompts[0].Message, primaryAttempt, shadowAttempt) {
		t.Fatalf("shadow message is not the engine message with the attempt directory rewritten:\n%s\n%s", sp.Message, primaryPrompts[0].Message)
	}
	var primaryRequest, shadowRequest contract.Request
	if err := protocol.ReadJSON(primaryPrompts[0].RequestPath, &primaryRequest); err != nil {
		t.Fatal(err)
	}
	if err := protocol.ReadJSON(sp.RequestPath, &shadowRequest); err != nil {
		t.Fatal(err)
	}
	wantPrompt := strings.ReplaceAll(primaryRequest.Prompt, filepath.Join(o.dir, "scratch"), filepath.Join(dir, shadow.WorkDir))
	if shadowRequest.Prompt != wantPrompt || shadowRequest.Prompt == primaryRequest.Prompt || shadowRequest.Identity != primaryRequest.Identity {
		t.Fatalf("shadow request prompt = %s, want %s", shadowRequest.Prompt, wantPrompt)
	}
	if info, err := os.Stat(filepath.Join(dir, shadow.WorkDir)); err != nil || !info.IsDir() {
		t.Fatalf("shadow workspace: %v", err)
	}

	// The shadow candidate exists but is never a Ref.
	for _, a := range o.report.Snapshot.Attempts {
		if a.Output != nil && isShadowPath(a.Output.Path) {
			t.Fatalf("shadow output reached the Store: %+v", a.Output)
		}
	}
	if o.report.Result.Outputs["out"] != steps[1].Output {
		t.Fatal("result does not hold the primary output")
	}

	if s.Version != 1 || s.Role != "worker" || s.Pick != "a" || s.Arm != "a" || s.PrimaryModel != primaryModel || s.ShadowModel != otherModel || s.Invocation != o.report.Snapshot.Attempts[first.AttemptID].Identity.InvocationID || s.Handle != handle || s.ShadowTerminated {
		t.Fatalf("sidecar = %+v", s)
	}
	if len(s.Executes) != 2 {
		t.Fatalf("executes = %+v", s.Executes)
	}
	e0, e1 := s.Executes[0], s.Executes[1]
	if e0.Attempt != first.AttemptID || e0.Status != "succeeded" || e0.Candidate == nil || *e0.Candidate != sp.CandidatePath || e0.AttemptDir != primaryAttempt || e0.Started == nil || e0.Ended == nil || e0.Ended.Before(*e0.Started) {
		t.Fatalf("first execute = %+v", e0)
	}
	if e1.Attempt != steps[1].AttemptID || e1.Status != "skipped:reused" || e1.Candidate != nil || e1.Started != nil || e1.WaitedMS != 0 {
		t.Fatalf("second execute = %+v", e1)
	}
	// The single writer leaves no temporary file behind.
	names, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range names {
		if strings.HasPrefix(n.Name(), ".shadow-") {
			t.Fatalf("sidecar temporary left: %s", n.Name())
		}
	}
}

// The primary's success never waits longer than the cap, and a shadow still
// running at the cap is cancelled while the run succeeds.
func TestShadowWaitCap(t *testing.T) {
	for _, tc := range []struct {
		name          string
		wait, reserve time.Duration
		attempt       time.Duration
		minMS, maxMS  int64
	}{
		{"shadow wait", 400 * time.Millisecond, 0, 0, 400, 3000},
		// The attempt deadline minus the reserve leaves no time to wait.
		{"reserve", time.Minute, time.Hour, 0, 0, 300},
		// A shadow slower than the attempt stops a reserve before its
		// deadline, so the primary's Stage and Confirm still succeed.
		{"attempt deadline", time.Minute, time.Second, 4 * time.Second, 1500, 3100},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var closed runtime.CleanupReport
			var steps [2]engine.StepResult
			o := runShadow(t, setup{strategy: strategy(tc.wait, tc.reserve), attemptTimeout: tc.attempt, workflow: twoSteps(false, &closed, &steps), answer: func(isShadow bool) string {
				if isShadow {
					return "hold"
				}
				return ""
			}})
			if o.report.Outcome != engine.Succeeded || len(o.report.CleanupErrors) != 0 {
				t.Fatalf("report = %+v", o.report)
			}
			_, dir := shadowDir(t, o)
			s := readSidecar(t, filepath.Join(dir, "shadow.json"))
			e := s.Executes[0]
			if e.Status != "timed_out" || e.WaitedMS < tc.minMS || e.WaitedMS > tc.maxMS || !s.ShadowTerminated || s.Executes[1].Status != "skipped:reused" {
				t.Fatalf("sidecar = %+v", s)
			}
			if s.ShadowCleanup == nil || !s.ShadowCleanup.ConfirmsLocalClose(s.ShadowIdentity.SessionID) {
				t.Fatalf("shadow cleanup = %+v", s.ShadowCleanup)
			}
		})
	}
}

// A Pi extension may append an entry to the primary after it settled; the
// shadow wait comes after the primary's Confirm, so that entry does not make
// the primary's result ambiguous.
func TestShadowWaitAfterPrimaryConfirm(t *testing.T) {
	var closed runtime.CleanupReport
	var steps [2]engine.StepResult
	o := runShadow(t, setup{strategy: strategy(1500*time.Millisecond, 0), workflow: twoSteps(false, &closed, &steps), answer: func(isShadow bool) string {
		if isShadow {
			return "hold"
		}
		return "settle-late-entry"
	}})
	if o.report.Outcome != engine.Succeeded || len(o.report.CleanupErrors) != 0 {
		t.Fatalf("report = %+v", o.report)
	}
	_, dir := shadowDir(t, o)
	s := readSidecar(t, filepath.Join(dir, "shadow.json"))
	if len(s.Executes) != 2 || s.Executes[0].Status != "timed_out" || s.Executes[0].WaitedMS < 1500 || !s.ShadowTerminated || s.Executes[1].Status != "skipped:reused" {
		t.Fatalf("sidecar = %+v", s)
	}
	// The late entry landed in the primary session, and the run still succeeded.
	handle, _ := shadowDir(t, o)
	history, err := os.ReadFile(filepath.Join(o.dir, "sessions", handle, "pi", "history.jsonl"))
	if err != nil || !bytes.Contains(history, []byte(`"customType":"fixture-status"`)) {
		t.Fatalf("primary history has no late custom entry: %v\n%s", err, history)
	}
}

// A shadow's own failure during the wait is recorded as a failure, not as
// a cancel, and does not fail the run.
func TestShadowFailureRecorded(t *testing.T) {
	var closed runtime.CleanupReport
	var steps [2]engine.StepResult
	o := runShadow(t, setup{strategy: strategy(10*time.Second, 0), workflow: twoSteps(false, &closed, &steps), answer: func(isShadow bool) string {
		if isShadow {
			return "provider-error"
		}
		return ""
	}})
	if o.report.Outcome != engine.Succeeded || len(o.report.CleanupErrors) != 0 {
		t.Fatalf("report = %+v", o.report)
	}
	_, dir := shadowDir(t, o)
	s := readSidecar(t, filepath.Join(dir, "shadow.json"))
	if len(s.Executes) != 2 || !strings.HasPrefix(s.Executes[0].Status, "failed:") || s.Executes[1].Status != "skipped:reused" {
		t.Fatalf("sidecar = %+v", s)
	}
}

// A primary that settles but is never confirmed (its candidate cannot be
// staged) leaves its shadow cancelled, not waited for.
func TestShadowUnconfirmedPrimaryCancels(t *testing.T) {
	var elapsed time.Duration
	o := runShadow(t, setup{strategy: strategy(time.Minute, 0), primaryEnv: []string{"PWC_ENGINE_MANUAL_CANDIDATE=1"}, answer: func(isShadow bool) string {
		if isShadow {
			return "hold"
		}
		return ""
	}, workflow: func(ctx context.Context, r *engine.Run, _ engine.Input) (engine.Result, error) {
		h, err := r.OpenSession(ctx, worker)
		if err != nil {
			return engine.Result{}, err
		}
		start := time.Now()
		_, err = r.Root().Step(ctx, engine.StepSpec{Key: "first", Session: h, Prompt: "no candidate", Output: contract.Spec{SchemaID: "data.v1"}})
		elapsed = time.Since(start)
		return engine.Result{}, err
	}})
	if o.report.Outcome != engine.Failed || len(o.report.CleanupErrors) != 0 || elapsed > 15*time.Second {
		t.Fatalf("report = %+v after %s", o.report, elapsed)
	}
	_, dir := shadowDir(t, o)
	s := readSidecar(t, filepath.Join(dir, "shadow.json"))
	if len(s.Executes) != 1 || s.Executes[0].Status != "cancelled" || s.Executes[0].WaitedMS != 0 || !s.ShadowTerminated {
		t.Fatalf("sidecar = %+v", s)
	}
}

// A failed primary cancels its shadow at once instead of waiting.
func TestShadowPrimaryFailureCancels(t *testing.T) {
	var elapsed time.Duration
	o := runShadow(t, setup{strategy: strategy(time.Minute, 0), answer: func(isShadow bool) string {
		if isShadow {
			return "hold"
		}
		return "provider-error"
	}, workflow: func(ctx context.Context, r *engine.Run, _ engine.Input) (engine.Result, error) {
		h, err := r.OpenSession(ctx, worker)
		if err != nil {
			return engine.Result{}, err
		}
		start := time.Now()
		_, err = r.Root().Step(ctx, engine.StepSpec{Key: "first", Session: h, Prompt: "fails", Output: contract.Spec{SchemaID: "data.v1"}})
		elapsed = time.Since(start)
		return engine.Result{}, err
	}})
	var f *engine.Failure
	if o.report.Outcome != engine.Failed || !errors.As(o.report.Failure, &f) || f.Code != engine.ProviderFailed || len(o.report.CleanupErrors) != 0 {
		t.Fatalf("report = %+v", o.report)
	}
	if elapsed > 15*time.Second {
		t.Fatalf("primary failure waited %s for the shadow", elapsed)
	}
	_, dir := shadowDir(t, o)
	s := readSidecar(t, filepath.Join(dir, "shadow.json"))
	if len(s.Executes) != 1 || s.Executes[0].Status != "cancelled" || s.Executes[0].WaitedMS != 0 || !s.ShadowTerminated {
		t.Fatalf("sidecar = %+v", s)
	}
}

// A shadow whose cleanup is unconfirmed fails the run through the primary's
// Close report, even when the workflow ignores the close error.
func TestShadowCleanupFailureFailsRun(t *testing.T) {
	var closed runtime.CleanupReport
	var closeErr error
	o := runShadow(t, setup{strategy: strategy(200*time.Millisecond, 0), answer: func(isShadow bool) string {
		if isShadow {
			return "hold-abort"
		}
		return ""
	}, workflow: func(ctx context.Context, r *engine.Run, _ engine.Input) (engine.Result, error) {
		h, err := r.OpenSession(ctx, worker)
		if err != nil {
			return engine.Result{}, err
		}
		step, err := r.Root().Step(ctx, engine.StepSpec{Key: "first", Session: h, Prompt: "ok", Output: contract.Spec{SchemaID: "data.v1"}})
		if err != nil {
			return engine.Result{}, err
		}
		closed, closeErr = r.CloseSessionReport(ctx, h)
		return engine.Result{Outputs: map[string]contract.Ref{"out": step.Output}}, nil
	}})
	var f *engine.Failure
	if !errors.As(closeErr, &f) || f.Code != engine.CleanupFailed || !slices.Contains(closed.Unconfirmed, "shadow: abort not acknowledged") || !closed.ProcessExited {
		t.Fatalf("close = %+v %v", closed, closeErr)
	}
	if o.report.ExitCode == 0 || len(o.report.CleanupErrors) == 0 {
		t.Fatalf("shadow cleanup failure did not fail the run: %+v", o.report)
	}
	found := false
	for _, c := range o.report.Cleanup {
		found = found || slices.Contains(c.Unconfirmed, "shadow: abort not acknowledged")
	}
	if !found {
		t.Fatalf("run cleanup = %+v", o.report.Cleanup)
	}
	_, dir := shadowDir(t, o)
	s := readSidecar(t, filepath.Join(dir, "shadow.json"))
	if s.Executes[0].Status != "timed_out" || s.ShadowCleanup == nil || !slices.Contains(s.ShadowCleanup.Unconfirmed, "abort not acknowledged") {
		t.Fatalf("sidecar = %+v", s)
	}
}

// A dispatch the shadow cannot share is skipped with its reason and the
// primary runs as usual.
func TestShadowSkips(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing-pi")
	for _, tc := range []struct {
		name      string
		feedback  bool
		rewrites  func(runDir, shadowDir string) []shadow.Rewrite
		shadowExe string
		want      [2]string
	}{
		{name: "feedback", feedback: true, want: [2]string{"skipped:feedback", "skipped:reused"}},
		{name: "rewrite", rewrites: func(runDir, shadowDir string) []shadow.Rewrite {
			return []shadow.Rewrite{{From: filepath.Join(runDir, "a&b"), To: shadowDir}}
		}, want: [2]string{"skipped:rewrite", "skipped:reused"}},
		{name: "start", shadowExe: missing, want: [2]string{"skipped:start", "skipped:start"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var closed runtime.CleanupReport
			var steps [2]engine.StepResult
			o := runShadow(t, setup{strategy: strategy(10*time.Second, 0), rewrites: tc.rewrites, shadowExe: tc.shadowExe, workflow: twoSteps(tc.feedback, &closed, &steps)})
			if o.report.Outcome != engine.Succeeded || len(o.report.CleanupErrors) != 0 {
				t.Fatalf("report = %+v", o.report)
			}
			for _, p := range o.prompts {
				if isShadowPath(p.RequestPath) {
					t.Fatalf("skipped shadow was dispatched: %+v", p)
				}
			}
			_, dir := shadowDir(t, o)
			s := readSidecar(t, filepath.Join(dir, "shadow.json"))
			if len(s.Executes) != 2 || s.Executes[0].Status != tc.want[0] || s.Executes[1].Status != tc.want[1] || s.Executes[0].Attempt != steps[0].AttemptID || s.Invocation != o.report.Snapshot.Attempts[steps[0].AttemptID].Identity.InvocationID {
				t.Fatalf("sidecar = %+v", s)
			}
			if _, err := os.Stat(filepath.Join(dir, "attempts")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("skipped shadow wrote an attempt: %v", err)
			}
			if tc.name == "start" && (s.ShadowIdentity != nil || s.ShadowCleanup != nil || len(o.hellos) != 1 || s.ShadowStartError == nil || !strings.Contains(*s.ShadowStartError, missing)) {
				t.Fatalf("failed shadow start = %+v %+v %d %v", s.ShadowIdentity, s.ShadowCleanup, len(o.hellos), s.ShadowStartError)
			}
			if tc.name != "start" && s.ShadowStartError != nil {
				t.Fatalf("shadow start error = %s", *s.ShadowStartError)
			}
		})
	}
}

// A role must start on its arm's model, and a primary that fails to start
// takes its started shadow down with it.
func TestShadowStartFailures(t *testing.T) {
	t.Run("model mismatch", func(t *testing.T) {
		s := strategy(time.Second, 0)
		s.Arm = "b"
		o := runShadow(t, setup{strategy: s, workflow: func(ctx context.Context, r *engine.Run, _ engine.Input) (engine.Result, error) {
			_, err := r.OpenSession(ctx, worker)
			return engine.Result{}, err
		}})
		var f *runtime.Failure
		if o.report.Outcome != engine.Failed || !errors.As(o.report.Failure, &f) || f.Code != runtime.InvalidDefinition || !strings.Contains(f.Message, "strategy arm b") || len(o.hellos) != 0 {
			t.Fatalf("report = %+v hellos = %d", o.report, len(o.hellos))
		}
		_, dir := shadowDir(t, o)
		side := readSidecar(t, filepath.Join(dir, "shadow.json"))
		if side.ShadowStartError == nil || !strings.Contains(*side.ShadowStartError, "strategy arm b") || side.ShadowIdentity != nil || len(side.Executes) != 0 {
			t.Fatalf("sidecar = %+v", side)
		}
	})
	t.Run("primary", func(t *testing.T) {
		o := runShadow(t, setup{strategy: strategy(time.Second, 0), primaryExe: filepath.Join(t.TempDir(), "missing-pi"), workflow: func(ctx context.Context, r *engine.Run, _ engine.Input) (engine.Result, error) {
			_, err := r.OpenSession(ctx, worker)
			return engine.Result{}, err
		}})
		var f *runtime.Failure
		if o.report.Outcome != engine.Failed || !errors.As(o.report.Failure, &f) || f.Code != runtime.StartFailed || len(o.report.CleanupErrors) != 0 {
			t.Fatalf("report = %+v", o.report)
		}
		entries, err := os.ReadDir(o.bridge)
		if err != nil || len(entries) != 0 {
			t.Fatalf("shadow discovery left behind: %v %v", entries, err)
		}
	})
}

// A shadow's startup cleanup problems reach the engine's cleanup
// accounting whichever side's Start fails.
func TestShadowStartCleanupMerges(t *testing.T) {
	t.Run("primary fails after shadow started", func(t *testing.T) {
		gate := t.TempDir()
		var once sync.Once
		opened := make(chan struct{})
		// Once both processes passed discovery preflight, a recovery claim on
		// the shadow's discovery makes its close unconfirmed; the gate then
		// fails the primary's Start.
		onHello := func(bridge string, hellos []protocol.Control) {
			if len(hellos) != 2 {
				return
			}
			once.Do(func() {
				go func() {
					defer close(opened)
					var sh protocol.Control
					for _, h := range hellos {
						if strings.HasSuffix(h.SessionID, "-shadow") {
							sh = h
						}
					}
					owner := filepath.Join(filepath.Dir(filepath.Dir(sh.History)), "owner.json")
					for deadline := time.Now().Add(4 * time.Second); ; time.Sleep(10 * time.Millisecond) {
						if _, err := os.Stat(owner); err == nil {
							break
						}
						if time.Now().After(deadline) {
							t.Errorf("shadow owner %s never written", owner)
							break
						}
					}
					// Owner is written just before the shadow's last discovery check.
					time.Sleep(200 * time.Millisecond)
					if err := os.WriteFile(filepath.Join(bridge, sh.SessionID+".json.recovering"), nil, 0600); err != nil {
						t.Error(err)
					}
					if err := os.WriteFile(filepath.Join(gate, "open"), nil, 0600); err != nil {
						t.Error(err)
					}
				}()
			})
		}
		o := runShadow(t, setup{strategy: strategy(time.Second, time.Second), primaryEnv: []string{"PWC_SHADOW_PRIMARY_GATE=" + gate}, onHello: onHello, workflow: func(ctx context.Context, r *engine.Run, _ engine.Input) (engine.Result, error) {
			_, err := r.OpenSession(ctx, worker)
			return engine.Result{}, err
		}})
		select {
		case <-opened:
		case <-time.After(10 * time.Second):
			t.Fatalf("gate never opened: report = %+v hellos = %+v", o.report, o.hellos)
		}
		handle, dir := shadowDir(t, o)
		if len(o.hellos) != 2 {
			t.Fatalf("hellos = %+v", o.hellos)
		}
		var f *runtime.Failure
		if o.report.Outcome != engine.Failed || !errors.As(o.report.Failure, &f) || f.Cleanup == nil || len(o.report.CleanupErrors) == 0 {
			t.Fatalf("report = %+v", o.report)
		}
		// The primary's own startup cleanup keeps its identity, with the shadow's part added.
		if c := f.Cleanup; c.Identity.HandleID != handle || c.Identity.PID == 0 || !c.ProcessExited || c.DiscoveryError != "shadow: owned discovery has a recovery claim" {
			t.Fatalf("start failure cleanup = %+v", c)
		}
		s := readSidecar(t, filepath.Join(dir, "shadow.json"))
		if s.ShadowIdentity == nil || s.ShadowIdentity.HandleID != handle+"-shadow" || s.ShadowCleanup == nil || s.ShadowCleanup.DiscoveryError != "owned discovery has a recovery claim" || !s.ShadowCleanup.ProcessExited || s.ShadowStartError != nil || len(s.Executes) != 0 {
			t.Fatalf("sidecar = %+v", s)
		}
	})
	t.Run("shadow start fails unconfirmed", func(t *testing.T) {
		var closed runtime.CleanupReport
		var closeErr error
		o := runShadow(t, setup{strategy: strategy(time.Second, time.Second), shadowEnv: []string{"PWC_SHADOW_BREAK_START=1"}, workflow: func(ctx context.Context, r *engine.Run, _ engine.Input) (engine.Result, error) {
			h, err := r.OpenSession(ctx, worker)
			if err != nil {
				return engine.Result{}, err
			}
			step, err := r.Root().Step(ctx, engine.StepSpec{Key: "first", Session: h, Prompt: "ok", Output: contract.Spec{SchemaID: "data.v1"}})
			if err != nil {
				return engine.Result{}, err
			}
			closed, closeErr = r.CloseSessionReport(ctx, h)
			return engine.Result{Outputs: map[string]contract.Ref{"out": step.Output}}, nil
		}})
		var f *engine.Failure
		if !errors.As(closeErr, &f) || f.Code != engine.CleanupFailed || !slices.Contains(closed.Unconfirmed, "shadow: abort not acknowledged") || !closed.ProcessExited {
			t.Fatalf("close = %+v %v", closed, closeErr)
		}
		if o.report.ExitCode == 0 || len(o.report.CleanupErrors) == 0 || len(o.hellos) != 1 {
			t.Fatalf("shadow start cleanup did not fail the run: %+v hellos=%d", o.report, len(o.hellos))
		}
		_, dir := shadowDir(t, o)
		s := readSidecar(t, filepath.Join(dir, "shadow.json"))
		if s.ShadowIdentity != nil || s.ShadowCleanup == nil || !slices.Contains(s.ShadowCleanup.Unconfirmed, "abort not acknowledged") || s.ShadowStartError == nil || *s.ShadowStartError == "" || len(s.Executes) != 1 || s.Executes[0].Status != "skipped:start" {
			t.Fatalf("sidecar = %+v", s)
		}
	})
}
