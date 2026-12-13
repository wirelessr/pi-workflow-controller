package shadow

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"pi-workflow-controller/internal/runtime"
)

// WorkDir is the scratch directory in a shadow directory; Start creates it
// before the shadow session starts.
const WorkDir = "work"

// Rewrite replaces the prefix From with To in a shadow's request copy.
type Rewrite struct{ From, To string }

// Options wires the decorator. Primary starts every session and observes
// into the run; Shadow starts only shadow sessions and must not observe.
type Options struct {
	Primary, Shadow runtime.Runtime
	Strategy        Strategy
	// Rewrites returns the request-copy rewrites for the shadow directory
	// of one handle; nil rewrites nothing.
	Rewrites func(shadowDir string) []Rewrite
}

// Runtime starts a shadow session next to each session whose role the
// strategy names and passes every other start to Primary unchanged.
type Runtime struct{ o Options }

func New(o Options) (*Runtime, error) {
	if o.Primary == nil || o.Shadow == nil || (o.Strategy.Arm != "a" && o.Strategy.Arm != "b") {
		return nil, errors.New("shadow runtime needs primary and shadow runtimes and a picked arm")
	}
	return &Runtime{o: o}, nil
}

// Start starts the primary session as spec says and, for a strategy role,
// the shadow in parallel, and returns when both have finished starting. A
// shadow that fails to start only skips its dispatches; its startup cleanup
// still joins the primary's Close report.
func (d *Runtime) Start(ctx context.Context, spec runtime.SessionSpec) (runtime.Session, error) {
	pair, ok := d.o.Strategy.Roles[spec.Name]
	if !ok {
		return d.o.Primary.Start(ctx, spec)
	}
	// The engine places a session at <run>/sessions/<handle>/pi.
	if filepath.Base(spec.SessionDir) != "pi" || filepath.Base(filepath.Dir(spec.SessionDir)) != spec.HandleID {
		return nil, &runtime.Failure{Code: runtime.InvalidDefinition, Phase: "shadow", Message: "session directory is not <sessions>/<handle>/pi", Origin: runtime.Definition, HandleID: spec.HandleID, DispatchAccepted: runtime.AcceptedNo}
	}
	primaryModel, shadowModel := d.o.Strategy.models(pair)
	dir := filepath.Join(filepath.Dir(filepath.Dir(spec.SessionDir)), spec.HandleID+"-shadow")
	s := &session{dir: dir, wait: d.o.Strategy.ShadowWait, reserve: d.o.Strategy.Reserve,
		doc: document{Version: 1, Role: spec.Name, Pick: d.o.Strategy.Pick, Arm: d.o.Strategy.Arm, PrimaryModel: primaryModel, ShadowModel: shadowModel, Handle: spec.HandleID, Executes: []execute{}}}
	if spec.Model != primaryModel {
		f := &runtime.Failure{Code: runtime.InvalidDefinition, Phase: "shadow", Message: fmt.Sprintf("role %s starts model %+v, not the model %+v of strategy arm %s", spec.Name, spec.Model, primaryModel, d.o.Strategy.Arm), Origin: runtime.Definition, HandleID: spec.HandleID, DispatchAccepted: runtime.AcceptedNo}
		s.doc.ShadowStartError = ptr(startError(f))
		if os.MkdirAll(dir, 0700) == nil {
			s.mu.Lock()
			s.writeLocked()
			s.mu.Unlock()
		}
		return nil, f
	}
	if d.o.Rewrites != nil {
		s.rewrites = d.o.Rewrites(dir)
	}
	shadowSpec := spec
	shadowSpec.HandleID, shadowSpec.Name, shadowSpec.Model, shadowSpec.SessionDir = spec.HandleID+"-shadow", spec.Name+"-shadow", shadowModel, filepath.Join(dir, "pi")
	type started struct {
		session runtime.Session
		err     error
	}
	shadowCtx, cancelShadow := context.WithCancel(ctx)
	defer cancelShadow()
	ch := make(chan started, 1)
	go func() {
		if err := os.MkdirAll(filepath.Join(dir, WorkDir), 0700); err != nil {
			ch <- started{err: err}
			return
		}
		sess, err := d.o.Shadow.Start(shadowCtx, shadowSpec)
		ch <- started{sess, err}
	}()
	primary, err := d.o.Primary.Start(ctx, spec)
	if err != nil {
		cancelShadow()
	}
	sh := <-ch
	if sh.err != nil {
		s.doc.ShadowStartError = ptr(startError(sh.err))
	}
	var startCleanup *runtime.CleanupReport
	var f *runtime.Failure
	if sh.err != nil && errors.As(sh.err, &f) && f.Cleanup != nil {
		copy := *f.Cleanup
		startCleanup = &copy
	}
	if err != nil {
		var shadowReport runtime.CleanupReport
		var closeErr error
		if sh.session != nil {
			shadowReport, closeErr = sh.session.Close(context.Background())
			s.doc.ShadowIdentity, s.doc.ShadowCleanup = ptr(sh.session.Identity()), &shadowReport
		} else if startCleanup != nil {
			shadowReport, s.doc.ShadowCleanup = *startCleanup, startCleanup
		}
		s.mu.Lock()
		s.writeLocked()
		s.mu.Unlock()
		return nil, withCleanup(err, shadowReport, closeErr, sh.session != nil, spec.HandleID)
	}
	s.primary, s.shadow, s.startCleanup = primary, sh.session, startCleanup
	if sh.session != nil {
		s.doc.ShadowIdentity = ptr(sh.session.Identity())
	} else {
		s.doc.ShadowCleanup = startCleanup
	}
	s.mu.Lock()
	s.writeLocked()
	s.mu.Unlock()
	return s, nil
}

// withCleanup adds a shadow's cleanup problems to a primary start failure,
// so the engine's startup cleanup accounting covers the shadow.
func withCleanup(err error, shadow runtime.CleanupReport, closeErr error, started bool, handle string) error {
	var extra runtime.CleanupReport
	merge(&extra, shadow, closeErr, started)
	if len(extra.Unconfirmed) == 0 && extra.KillError == "" && extra.DiscoveryError == "" {
		return err
	}
	var f *runtime.Failure
	if !errors.As(err, &f) {
		f = &runtime.Failure{Code: runtime.StartFailed, Phase: "shadow", Message: err.Error(), Cause: err, Origin: runtime.Protocol, HandleID: handle, DispatchAccepted: runtime.AcceptedNo}
	}
	copy := *f
	report := runtime.CleanupReport{Identity: runtime.Identity{HandleID: handle}}
	if copy.Cleanup != nil {
		report = *copy.Cleanup
		report.Unconfirmed = append([]string(nil), report.Unconfirmed...)
	}
	merge(&report, shadow, closeErr, started)
	copy.Cleanup = &report
	return &copy
}

// merge adds the shadow report's failing parts to dst, prefixed "shadow: ".
// started says a shadow process ran, so its exit must be confirmed.
func merge(dst *runtime.CleanupReport, src runtime.CleanupReport, closeErr error, started bool) {
	before := len(dst.Unconfirmed)
	for _, u := range src.Unconfirmed {
		dst.Unconfirmed = append(dst.Unconfirmed, "shadow: "+u)
	}
	join := func(a, b string) string {
		if a == "" {
			return "shadow: " + b
		}
		return a + "; shadow: " + b
	}
	if src.KillError != "" {
		dst.KillError = join(dst.KillError, src.KillError)
	}
	if src.DiscoveryError != "" {
		dst.DiscoveryError = join(dst.DiscoveryError, src.DiscoveryError)
	}
	if started && !src.ProcessExited && len(dst.Unconfirmed) == before {
		dst.Unconfirmed = append(dst.Unconfirmed, "shadow: process exit not confirmed")
	}
	if closeErr != nil && len(dst.Unconfirmed) == before && src.KillError == "" && src.DiscoveryError == "" {
		dst.Unconfirmed = append(dst.Unconfirmed, "shadow: close failed: "+closeErr.Error())
	}
}

func ptr[T any](v T) *T { return &v }

// startError is the text of a shadow start failure; a runtime Failure's
// message omits its cause, which is often the only diagnosis.
func startError(err error) string {
	var f *runtime.Failure
	if errors.As(err, &f) && f.Cause != nil {
		return err.Error() + ": " + f.Cause.Error()
	}
	return err.Error()
}

type session struct {
	primary, shadow runtime.Session
	startCleanup    *runtime.CleanupReport
	dir             string
	rewrites        []Rewrite
	wait, reserve   time.Duration
	// mu guards everything below and is the sidecar's only writer.
	mu        sync.Mutex
	executes  int
	pending   *pending
	doc       document
	bg        chan struct{}
	closeOnce sync.Once
	report    runtime.CleanupReport
	closeErr  error
}

func (s *session) Identity() runtime.Identity { return s.primary.Identity() }
func (s *session) Snapshot(ctx context.Context) (runtime.SessionState, error) {
	return s.primary.Snapshot(ctx)
}
func (s *session) ContextUsage(ctx context.Context) (runtime.ContextUsage, error) {
	return s.primary.ContextUsage(ctx)
}

// Confirm confirms the primary first and only then waits for a shadow its
// Execute left running: Pi extensions may append entries to the primary
// session after it settled, which makes a later Confirm fail, so the wait
// must not sit between the primary's settle and its Confirm. After the
// primary confirms, the shadow gets at most min(shadow_wait, time left in
// ctx - reserve) more and is then cancelled without waiting for it. A
// primary failure cancels the shadow at once.
func (s *session) Confirm(ctx context.Context, e runtime.Execution) (runtime.Confirmation, error) {
	confirmation, err := s.primary.Confirm(ctx, e)
	s.mu.Lock()
	p := s.pending
	s.pending = nil
	s.mu.Unlock()
	if p == nil {
		return confirmation, err
	}
	if err != nil {
		s.abandon(p)
		return confirmation, err
	}
	wait := s.wait
	if deadline, ok := ctx.Deadline(); ok {
		wait = min(wait, time.Until(deadline)-s.reserve)
	}
	waitStart := time.Now()
	timer := time.NewTimer(max(wait, 0))
	terminated := false
	select {
	case r := <-p.done:
		terminated = p.finish(r)
	case <-timer.C:
		select {
		case r := <-p.done:
			terminated = p.finish(r)
		default:
			p.rec.Status, p.rec.Ended, terminated = "timed_out", ptr(time.Now().UTC()), true
		}
	case <-ctx.Done():
		p.rec.Status, p.rec.Ended, terminated = "cancelled", ptr(time.Now().UTC()), true
	}
	timer.Stop()
	p.rec.WaitedMS = time.Since(waitStart).Milliseconds()
	p.cancel()
	s.record(p.rec, terminated)
	return confirmation, nil
}

// pending is a shadow dispatch whose primary settled but is not confirmed.
type pending struct {
	rec    execute
	done   chan returned
	cancel context.CancelFunc
}

// returned is a shadow dispatch's result, when it came back and whether
// its context had ended by then.
type returned struct {
	err      error
	at       time.Time
	ctxEnded bool
}

// finish records a returned shadow dispatch and reports whether the
// runtime closed the shadow session. A dispatch that failed after its
// context ended was cancelled from outside, not a shadow failure.
func (p *pending) finish(r returned) bool {
	p.rec.Status, p.rec.Ended = "succeeded", ptr(r.at.UTC())
	if r.err == nil {
		return false
	}
	// The runtime attaches a cleanup report exactly when it closed the session.
	var f *runtime.Failure
	p.rec.Status = "failed:" + r.err.Error()
	if r.ctxEnded {
		p.rec.Status = "cancelled"
	}
	return !errors.As(r.err, &f) || f.Cleanup != nil
}

// abandon cancels a shadow dispatch without waiting: its primary failed or
// was never confirmed.
func (s *session) abandon(p *pending) {
	terminated := false
	select {
	case r := <-p.done:
		terminated = p.finish(r)
	default:
		p.rec.Status, p.rec.Ended, terminated = "cancelled", ptr(time.Now().UTC()), true
	}
	p.cancel()
	s.record(p.rec, terminated)
}

// takePending abandons a shadow dispatch left by an unconfirmed attempt.
func (s *session) takePending() {
	s.mu.Lock()
	p := s.pending
	s.pending = nil
	s.mu.Unlock()
	if p != nil {
		s.abandon(p)
	}
}

// Execute runs d on the primary and returns its result unchanged. Only the
// session's first dispatch without feedback also runs, in the background,
// on the shadow; Confirm decides how long it may still run.
func (s *session) Execute(ctx context.Context, d runtime.Dispatch) (runtime.Execution, error) {
	s.takePending()
	s.mu.Lock()
	n := s.executes
	s.executes++
	s.mu.Unlock()
	message, rec, ok := s.prepare(n, d)
	if !ok {
		s.record(rec, false)
		return s.primary.Execute(ctx, d)
	}
	shadowCtx, cancel := context.WithCancel(ctx)
	done, bg := make(chan returned, 1), make(chan struct{})
	s.mu.Lock()
	s.bg = bg
	s.mu.Unlock()
	rec.Started = ptr(time.Now().UTC())
	go func() {
		defer close(bg)
		// Entries stay nil: a shadow's entries must not reach the primary's audit sink.
		_, err := s.shadow.Execute(shadowCtx, runtime.Dispatch{Token: d.Token, Message: message})
		done <- returned{err, time.Now(), shadowCtx.Err() != nil}
	}()
	receipt, err := s.primary.Execute(ctx, d)
	p := &pending{rec: rec, done: done, cancel: cancel}
	if err != nil {
		s.abandon(p)
		return receipt, err
	}
	s.mu.Lock()
	s.pending = p
	s.mu.Unlock()
	return receipt, nil
}

// prepare decides whether the n-th dispatch runs on the shadow and, if so,
// writes the shadow's request copy and returns its dispatch message.
func (s *session) prepare(n int, d runtime.Dispatch) (string, execute, bool) {
	var requestPath string
	for line := range strings.SplitSeq(d.Message, "\n") {
		if path, ok := strings.CutPrefix(line, "Read request JSON: "); ok {
			requestPath = path
		}
	}
	var request struct {
		Identity struct {
			InvocationID string `json:"invocation_id"`
			AttemptID    string `json:"attempt_id"`
		} `json:"identity"`
		Feedback json.RawMessage `json:"feedback"`
	}
	var raw []byte
	var readErr error
	if !filepath.IsAbs(requestPath) || filepath.Base(requestPath) != "request.json" {
		readErr = errors.New("dispatch names no absolute request path")
	} else if raw, readErr = os.ReadFile(requestPath); readErr == nil {
		readErr = json.Unmarshal(raw, &request)
	}
	attemptDir := filepath.Dir(requestPath)
	rec := execute{Attempt: request.Identity.AttemptID, AttemptDir: attemptDir}
	if readErr != nil {
		rec.AttemptDir = ""
	}
	if n == 0 {
		s.mu.Lock()
		s.doc.Invocation = request.Identity.InvocationID
		s.mu.Unlock()
	}
	switch {
	case s.shadow == nil:
		rec.Status = "skipped:start"
	case n > 0:
		rec.Status = "skipped:reused"
	case readErr != nil || request.Identity.AttemptID == "" || strings.ContainsAny(request.Identity.AttemptID, `/\`):
		rec.Status = "skipped:rewrite"
	case len(request.Feedback) > 0 && string(request.Feedback) != "null":
		rec.Status = "skipped:feedback"
	}
	if rec.Status != "" {
		return "", rec, false
	}
	target := filepath.Join(s.dir, "attempts", request.Identity.AttemptID)
	message := strings.ReplaceAll(d.Message, attemptDir+string(filepath.Separator), target+string(filepath.Separator))
	copied, err := rewrite(raw, s.rewrites)
	if err == nil && (strings.Contains(message, attemptDir) || !strings.Contains(message, d.Token)) {
		err = errors.New("dispatch message keeps the primary attempt directory")
	}
	if err == nil {
		err = os.MkdirAll(filepath.Dir(target), 0700)
	}
	if err == nil {
		err = os.Mkdir(target, 0700)
	}
	if err == nil {
		err = os.WriteFile(filepath.Join(target, "request.json"), copied, 0600)
	}
	if err != nil {
		rec.Status = "skipped:rewrite"
		return "", rec, false
	}
	return message, rec, true
}

// rewrite replaces raw bytes, which is exact only for paths JSON writes
// unescaped; any other path fails rather than being missed.
func rewrite(raw []byte, rewrites []Rewrite) ([]byte, error) {
	verbatim := func(path string) bool {
		encoded, err := json.Marshal(path)
		return err == nil && string(encoded) == `"`+path+`"`
	}
	for _, r := range rewrites {
		if r.From == "" || !verbatim(r.From) || !verbatim(r.To) {
			return nil, fmt.Errorf("rewrite %q to %q is not verbatim in JSON", r.From, r.To)
		}
		raw = bytes.ReplaceAll(raw, []byte(r.From), []byte(r.To))
	}
	if !json.Valid(raw) {
		return nil, errors.New("rewritten request is not valid JSON")
	}
	return raw, nil
}

func (s *session) record(rec execute, terminated bool) {
	if rec.Attempt != "" && rec.Status != "" && !strings.HasPrefix(rec.Status, "skipped:") {
		path := filepath.Join(s.dir, "attempts", rec.Attempt, "candidate.json")
		if info, err := os.Lstat(path); err == nil && info.Mode().IsRegular() {
			rec.Candidate = &path
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.doc.Executes = append(s.doc.Executes, rec)
	s.doc.ShadowTerminated = s.doc.ShadowTerminated || terminated
	s.writeLocked()
}

// Close closes the primary and the shadow in parallel under the same ctx,
// then waits, bounded by ctx, for a background shadow dispatch to return.
// It returns the primary's report with the shadow's failing parts merged.
func (s *session) Close(ctx context.Context) (runtime.CleanupReport, error) {
	s.closeOnce.Do(func() {
		s.takePending()
		var shadowReport runtime.CleanupReport
		var shadowErr error
		var wg sync.WaitGroup
		if s.shadow != nil {
			wg.Go(func() { shadowReport, shadowErr = s.shadow.Close(ctx) })
		}
		report, err := s.primary.Close(ctx)
		wg.Wait()
		s.mu.Lock()
		bg := s.bg
		s.mu.Unlock()
		if s.shadow != nil {
			merge(&report, shadowReport, shadowErr, true)
		} else if s.startCleanup != nil {
			merge(&report, *s.startCleanup, nil, false)
		}
		if bg != nil {
			// A returned dispatch is confirmed even when ctx has also ended.
			select {
			case <-bg:
			default:
				select {
				case <-bg:
				case <-ctx.Done():
					report.Unconfirmed = append(report.Unconfirmed, "shadow: dispatch did not return before the cleanup deadline")
				}
			}
		}
		s.mu.Lock()
		s.report, s.closeErr = report, err
		if s.shadow != nil {
			s.doc.ShadowCleanup = &shadowReport
		}
		s.writeLocked()
		s.mu.Unlock()
	})
	s.mu.Lock()
	defer s.mu.Unlock()
	report := s.report
	report.Unconfirmed = append([]string(nil), report.Unconfirmed...)
	report.DiscoveryRemoved = append([]string(nil), report.DiscoveryRemoved...)
	return report, s.closeErr
}

// document is the sidecar <shadow dir>/shadow.json.
type document struct {
	Version          int                    `json:"version"`
	Role             string                 `json:"role"`
	Pick             string                 `json:"pick"`
	Arm              string                 `json:"arm"`
	PrimaryModel     runtime.ModelSpec      `json:"primary_model"`
	ShadowModel      runtime.ModelSpec      `json:"shadow_model"`
	Invocation       string                 `json:"invocation"`
	Handle           string                 `json:"handle"`
	Executes         []execute              `json:"executes"`
	ShadowIdentity   *runtime.Identity      `json:"shadow_identity"`
	ShadowCleanup    *runtime.CleanupReport `json:"shadow_cleanup"`
	ShadowTerminated bool                   `json:"shadow_terminated"`
	ShadowStartError *string                `json:"shadow_start_error"`
}

type execute struct {
	Attempt    string     `json:"attempt"`
	Status     string     `json:"status"`
	Started    *time.Time `json:"started"`
	Ended      *time.Time `json:"ended"`
	WaitedMS   int64      `json:"waited_ms"`
	Candidate  *string    `json:"candidate"`
	AttemptDir string     `json:"attempt_dir"`
}

// writeLocked replaces the sidecar through a temporary file and a rename.
// The sidecar is not in the Store: a failed write never fails the run, and
// the next state change writes the whole document again.
func (s *session) writeLocked() {
	raw, err := json.MarshalIndent(s.doc, "", "  ")
	if err != nil {
		return
	}
	f, err := os.CreateTemp(s.dir, ".shadow-*.tmp")
	if err != nil {
		return
	}
	_, err = f.Write(raw)
	if e := f.Close(); err == nil {
		err = e
	}
	if err == nil {
		err = os.Rename(f.Name(), filepath.Join(s.dir, "shadow.json"))
	}
	if err != nil {
		_ = os.Remove(f.Name())
	}
}
