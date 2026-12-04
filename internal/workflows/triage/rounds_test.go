package triage

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"pi-workflow-controller/internal/contract"
	"pi-workflow-controller/internal/engine"
	"pi-workflow-controller/internal/runtime"
)

// investigatorCall is one investigator dispatch: the round it serves and
// whether it repairs a rejected contract.
type investigatorCall struct {
	agentCall
	round  int
	repair bool
}

func (c investigatorCall) round0(t *testing.T, change func(*Round)) {
	t.Helper()
	v := baseRound(c.citable("intake"))
	if change != nil {
		change(&v)
	}
	c.reply(t, v, roundFiles())
}

// ends makes a round end the investigation: blocked, with what would
// unblock it.
func ends(v *Round) { v.Status, v.Unblock = "blocked", ptr("a kubeconfig for pop-c") }

func TestRounds(t *testing.T) {
	model := runtime.ModelSpec{Provider: "fixture", ID: "model", Thinking: "high"}
	policy := RoundPolicy{MaxRounds: 3, MaxRejections: 2, MaxChallenges: 2, TimeoutRetries: 1, RoundTimeout: 30 * time.Second, CheckTimeout: 30 * time.Second, AuditTimeout: 30 * time.Second, StewardTimeout: 30 * time.Second, HandoffPercent: 80,
		Verification: VerificationPolicy{Pro: model, Con: model, Cross: model, Timeout: 30 * time.Second, MaxRuns: 2},
		Report:       ReportPolicy{Model: model, Timeout: 30 * time.Second},
		Vision:       VisionPolicy{Model: model, MaxSteps: 2, Parallel: 2, Timeout: 30 * time.Second}}
	allSupported := func(string) string { return "supported" }
	for _, tc := range []struct {
		name     string
		policy   func(*RoundPolicy)
		percent  *float64
		unknown  bool
		verdict  func(id string) string
		agent    func(t *testing.T, c investigatorCall) string
		checker  func(t *testing.T, call agentCall, n int) string
		auditor  func(t *testing.T, call agentCall) string
		verifier func(t *testing.T, call agentCall) string
		steward  func(t *testing.T, call agentCall) string
		facts    func(*Facts, agentCall)
		vision   func(t *testing.T, call agentCall) string
		run      func(*engine.RunPolicy)
		within   time.Duration
		fails    string
		roles    string
		// stewards lists the steward triggers in order; empty means T1.
		stewards string
		check    func(t *testing.T, out Rounds, calls []investigatorCall, handles []string)
	}{
		{name: "a confirmed home stack opens runtime and a verified candidate the steward passes ends the rounds", verdict: allSupported, stewards: "T1 T2a T2b",
			roles: "intake facts fact-check investigator fact-check investigator",
			agent: func(t *testing.T, c investigatorCall) string {
				if c.round == 1 {
					c.round0(t, nil)
					return ""
				}
				c.round0(t, func(v *Round) {
					v.Status, v.FactsUpdate, v.Identity, v.Receipts = "candidate", []Fact{}, nil, []Receipt{}
					v.DeployedBuilds, v.Candidate = deployedBuild(), codeClaim("b1", nil)
				})
				return ""
			},
			check: func(t *testing.T, out Rounds, calls []investigatorCall, handles []string) {
				first, second := calls[0].Task, calls[1].Task
				if !strings.Contains(first.Requirements, identityOnlyRequirements) || len(first.Skills) != 2 || !strings.HasSuffix(first.Skills[0], "identity/SKILL.md") || first.Round != 1 {
					t.Errorf("identity round task = skills %v round %d", first.Skills, first.Round)
				}
				if strings.Contains(second.Requirements, identityOnlyRequirements) || !strings.Contains(second.Requirements, `home stack "stack-a"`) || !strings.HasSuffix(second.Skills[0], "investigator/SKILL.md") || second.Round != 2 {
					t.Errorf("second round task = skills %v round %d", second.Skills, second.Round)
				}
				var labels []string
				for _, in := range second.Citable {
					labels = append(labels, in.Label)
				}
				if strings.Join(labels, ",") != "caller prompt,intake,facts,fact check,fact status,round 1,round 1 fact check,round 1 fact status,round 1 audit,steward T1 after round 1" {
					t.Errorf("second round inputs = %v", labels)
				}
				if calls[1].Request.Feedback != nil {
					t.Errorf("second round feedback = %+v, want none", calls[1].Request.Feedback)
				}
				if out.HomeStack != "stack-a" || len(out.Records) != 2 || out.Records[1].Check != (contract.Ref{}) || out.Last.Status != "candidate" || out.Limit != "" {
					t.Errorf("rounds = %+v", out)
				}
				if len(handles) != 2 || handles[0] != handles[1] {
					t.Errorf("round sessions = %v, want one reused session below the threshold", handles)
				}
				if len(out.Claims) != 1 || !out.Claims[0].Passed || out.Claims[0].T2a != out.Stewards[1].Ref {
					t.Fatalf("claims = %+v", out.Claims)
				}
				claim := decodeRef[Claim](t, nil, out.Claims[0].Claim)
				round := out.Records[1].Round
				if claim.Round != round || *claim.Candidate.AllowedEvidence[0].Ref != round || *claim.Candidate.CodeRefs[0].Basis.Ref != round {
					t.Errorf("claim does not cite the round's own evidence through its Ref: %+v", claim)
				}
				delivery := decodeRef[Delivery](t, nil, out.Claims[0].Delivery)
				for i, role := range delivery.Roles {
					if role.Role != verifierRoles[i] || role.Result == nil || role.Unavailable {
						t.Errorf("delivery role %d = %+v", i, role)
					}
				}
			}},
		{name: "a rejected home stack keeps runtime closed until it is recorded absent", verdict: func(id string) string {
			if id == "d-stack" {
				return "unsupported"
			}
			return "supported"
		}, roles: "intake facts fact-check investigator fact-check investigator fact-check investigator investigator fact-check",
			steward: func(t *testing.T, call agentCall) string {
				if !strings.Contains(call.Task.Requirements, stewardUnconfirmed) {
					t.Errorf("T1 requirements do not flag the unconfirmed home stack")
				}
				call.reply(t, stewardVerdict(call, "pass"), nil)
				return ""
			},
			agent: func(t *testing.T, c investigatorCall) string {
				switch {
				case c.round == 3 && c.repair:
					if !strings.Contains(c.Request.Feedback.Message, `confirming home_stack "stack-a" was not accepted too often`) {
						t.Errorf("repair feedback = %q", c.Request.Feedback.Message)
					}
					c.round0(t, func(v *Round) {
						ends(v)
						v.Identity.Decisions = v.Identity.Decisions[1:]
						v.FactsUpdate = []Fact{}
					})
				default:
					c.round0(t, nil)
				}
				return ""
			},
			check: func(t *testing.T, out Rounds, calls []investigatorCall, handles []string) {
				for _, c := range calls[1:] {
					if !strings.Contains(c.Task.Requirements, identityOnlyRequirements) {
						t.Errorf("round %d is not identity-only", c.round)
					}
				}
				if fb := calls[1].Request.Feedback; fb == nil || !strings.Contains(fb.Message, "d-stack (unsupported)") || len(fb.Refs) != 3 || fb.Refs[0] != out.Records[0].Round || fb.Refs[1] != out.Records[0].Check {
					t.Errorf("round 2 feedback = %+v", fb)
				}
				if fb := calls[2].Request.Feedback; fb == nil || !strings.Contains(fb.Message, "recorded absent in the round 2 fact status") {
					t.Errorf("round 3 feedback = %+v", fb)
				}
				if first, repair := calls[2].Request.Feedback, calls[3].Request.Feedback; !calls[3].repair || first == nil || len(first.Refs) == 0 || !slices.Equal(repair.Refs, first.Refs) {
					t.Errorf("round 3 repair feedback = %+v, want the refs of %+v", repair, first)
				}
				status := decodeRef[FactStatus](t, nil, out.Records[1].Status)
				if len(status.Gaps) != 1 || status.Gaps[0].ID != "not-accepted-r2-d-stack" || !strings.Contains(status.Gaps[0].Text, "2 times") {
					t.Errorf("round 2 status gaps = %+v", status.Gaps)
				}
				if first := decodeRef[FactStatus](t, nil, out.Records[0].Status); len(first.Gaps) != 0 || first.Facts != out.Records[0].Round {
					t.Errorf("round 1 status = %+v", first)
				}
				if out.HomeStack != "" || len(out.Records) != 3 || out.Last.Status != "blocked" {
					t.Errorf("rounds = %+v", out)
				}
			}},
		{name: "a conflict note beside the confirmation does not close runtime, in either order", verdict: func(id string) string {
			if id == "d-note" {
				return "unsupported"
			}
			return "supported"
		},
			roles: "intake facts fact-check investigator fact-check investigator fact-check investigator",
			agent: func(t *testing.T, c investigatorCall) string {
				conflict := Decision{ID: "d-note", Fact: "home_stack", Value: ptr("stack-b"), Status: "conflict", Identifiers: []string{}, Reason: "the ticket says stack-b; the DB wins"}
				c.round0(t, func(v *Round) {
					switch c.round {
					case 1:
						v.Identity.Decisions = append(v.Identity.Decisions, conflict)
					case 2:
						v.Identity.Decisions = append([]Decision{conflict}, v.Identity.Decisions...)
					default:
						ends(v)
						v.Identity, v.FactsUpdate = nil, []Fact{}
					}
				})
				return ""
			},
			check: func(t *testing.T, out Rounds, calls []investigatorCall, _ []string) {
				for _, c := range calls[1:] {
					if !strings.Contains(c.Task.Requirements, `home stack "stack-a"`) {
						t.Errorf("round %d runtime is not open for stack-a", c.round)
					}
					if c.Request.Feedback != nil {
						t.Errorf("round %d feedback = %q; the unconfirmed note must not be judged", c.round, c.Request.Feedback.Message)
					}
				}
			}},
		{name: "a timed-out fact check reruns within its own timeout", verdict: allSupported, policy: func(p *RoundPolicy) { p.CheckTimeout = time.Second }, within: 20 * time.Second,
			roles: "intake facts fact-check investigator fact-check fact-check",
			agent: func(t *testing.T, c investigatorCall) string { c.round0(t, ends); return "" },
			checker: func(t *testing.T, call agentCall, n int) string {
				if n == 1 {
					return "hold"
				}
				if call.Request.Feedback == nil || call.Request.Feedback.SourceCode != string(engine.TimedOut) {
					t.Errorf("fact check rerun feedback = %+v", call.Request.Feedback)
				}
				call.reply(t, checkFor(t, call, func(string) string { return "supported" }), nil)
				return ""
			},
			check: func(t *testing.T, out Rounds, _ []investigatorCall, _ []string) {
				if len(out.Recoveries) != 1 || out.Recoveries[0].Stage != "fact-check" || out.Recoveries[0].Code != engine.TimedOut || out.Records[0].Check == (contract.Ref{}) {
					t.Errorf("recoveries = %+v", out.Recoveries)
				}
			}},
		{name: "a run budget that cannot cover the first round runs none", verdict: allSupported, run: func(p *engine.RunPolicy) { p.MaxTotalAttempts = 31 },
			roles: "intake facts fact-check",
			agent: func(t *testing.T, c investigatorCall) string {
				t.Error("dispatched a round past the budget")
				return ""
			},
			check: func(t *testing.T, out Rounds, _ []investigatorCall, _ []string) {
				if out.Limit != LimitRun || len(out.Records) != 0 {
					t.Errorf("rounds = %+v", out)
				}
			}},
		{name: "two rejected items with one key count one rejection", verdict: func(id string) string {
			if strings.HasPrefix(id, "host") {
				return "unsupported"
			}
			return "supported"
		}, policy: func(p *RoundPolicy) { p.MaxRounds = 1 }, roles: "intake facts fact-check investigator fact-check",
			agent: func(t *testing.T, c investigatorCall) string {
				c.round0(t, func(v *Round) {
					twin := v.FactsUpdate[0]
					twin.ID = "host-2"
					v.FactsUpdate = append(v.FactsUpdate, twin)
				})
				return ""
			},
			check: func(t *testing.T, out Rounds, _ []investigatorCall, _ []string) {
				if status := decodeRef[FactStatus](t, nil, out.Records[0].Status); len(status.Gaps) != 0 {
					t.Errorf("one round reached the limit of 2 with a repeated key: %+v", status.Gaps)
				}
			}},
		{name: "a run budget that cannot cover another round ends the rounds", verdict: allSupported, run: func(p *engine.RunPolicy) { p.MaxTotalAttempts = 44 },
			roles: "intake facts fact-check investigator fact-check",
			agent: func(t *testing.T, c investigatorCall) string { c.round0(t, nil); return "" },
			check: func(t *testing.T, out Rounds, _ []investigatorCall, _ []string) {
				if out.Limit != LimitRun || len(out.Records) != 1 || out.Last.Status != "continue" {
					t.Errorf("rounds = %+v", out)
				}
			}},
		{name: "a later unconfirmed home stack closes runtime again", verdict: allSupported,
			roles: "intake facts fact-check investigator fact-check investigator fact-check investigator",
			agent: func(t *testing.T, c investigatorCall) string {
				c.round0(t, func(v *Round) {
					switch c.round {
					case 2:
						v.Identity.Decisions[0] = Decision{ID: "d-stack", Fact: "home_stack", Status: "unconfirmed", Identifiers: []string{}, Reason: "a second stack now has the same row"}
					case 3:
						ends(v)
						v.Identity, v.FactsUpdate = nil, []Fact{}
					}
				})
				return ""
			},
			check: func(t *testing.T, out Rounds, calls []investigatorCall, _ []string) {
				if !strings.Contains(calls[1].Task.Requirements, `home stack "stack-a"`) || !strings.Contains(calls[2].Task.Requirements, identityOnlyRequirements) || out.HomeStack != "" {
					t.Errorf("runtime did not close after the unconfirmed decision: home %q", out.HomeStack)
				}
			}},
		{name: "a rejected confirmation keeps the earlier home stack", verdict: func(id string) string {
			if id == "d-stack-b" {
				return "unsupported"
			}
			return "supported"
		}, roles: "intake facts fact-check investigator fact-check investigator fact-check investigator",
			agent: func(t *testing.T, c investigatorCall) string {
				c.round0(t, func(v *Round) {
					switch c.round {
					case 2:
						v.Identity.Lookups[1].Rows = []Row{{TenantID: ptr("17"), TenantKey: ptr("org-17")}}
						v.Identity.Decisions[0] = Decision{ID: "d-stack-b", Fact: "home_stack", Value: ptr("stack-b"), Status: "confirmed", Lookup: ptr("l-b"), Row: ptr(0), Identifiers: []string{"tenant_key"}, Reason: "row on stack-b"}
					case 3:
						ends(v)
						v.Identity, v.FactsUpdate = nil, []Fact{}
					}
				})
				return ""
			},
			check: func(t *testing.T, out Rounds, calls []investigatorCall, _ []string) {
				if !strings.Contains(calls[2].Task.Requirements, `home stack "stack-a"`) || out.HomeStack != "stack-a" {
					t.Errorf("home = %q after a rejected confirmation of another stack", out.HomeStack)
				}
			}},
		{name: "a blocked round ends the rounds", verdict: allSupported, roles: "intake facts fact-check investigator fact-check",
			agent: func(t *testing.T, c investigatorCall) string {
				c.round0(t, func(v *Round) { v.Status, v.Unblock = "blocked", ptr("a kubeconfig for pop-c") })
				return ""
			},
			check: func(t *testing.T, out Rounds, _ []investigatorCall, _ []string) {
				if out.Last.Status != "blocked" || out.Limit != "" || len(out.Records) != 1 {
					t.Errorf("rounds = %+v", out)
				}
			}},
		{name: "an image the facts ask about is read before the identity round and its transcript is judged", verdict: allSupported,
			roles: "intake facts fact-check vision investigator fact-check",
			facts: func(f *Facts, call agentCall) {
				f.VisionRequests = []VisionRequest{{ID: "shot", Attachment: Evidence{Ref: ptr(call.citable("intake")), FileID: "bundle"}, Question: "which host does the screenshot show"}}
			},
			vision: func(t *testing.T, call agentCall) string {
				v := call.Task
				if v.Vision == nil || v.Vision.Question != "which host does the screenshot show" || v.Vision.Image.FileID != "bundle" || *v.Vision.Image.Ref != call.citable("image owner") || len(v.Skills) != 0 || !strings.Contains(v.Requirements, visionRequirements) || !strings.HasPrefix(v.Requirements, baselineRequirements) {
					t.Errorf("vision task = %+v", v)
				}
				transcribe(t, call, nil)
				return ""
			},
			agent: func(t *testing.T, c investigatorCall) string {
				shot := c.citable("vision shot of facts")
				c.round0(t, func(v *Round) {
					ends(v)
					v.FactsUpdate[0].Evidence = []Evidence{citeRange(shot, "transcript", 5, 20)}
				})
				return ""
			},
			checker: func(t *testing.T, call agentCall, _ int) string {
				if labels := labelsOf(call.Task); !strings.Contains(labels, "cited by the facts under review") || !strings.Contains(labels, "S0 candidate facts,S0 fact check,facts under review") {
					t.Errorf("fact check inputs = %s; want the S0 facts and check and the cited transcript", labels)
				}
				call.reply(t, checkFor(t, call, func(string) string { return "supported" }), nil)
				return ""
			},
			check: func(t *testing.T, out Rounds, calls []investigatorCall, _ []string) {
				if labels := labelsOf(calls[0].Task); !strings.Contains(labels, "vision status of facts,vision shot of facts") || len(out.Vision) != 1 {
					t.Errorf("identity round inputs = %s, batches %v", labels, out.Vision)
				}
			}},
		{name: "vision requests beyond the budget become gaps", verdict: allSupported,
			roles: "intake facts fact-check investigator fact-check vision vision investigator fact-check",
			agent: func(t *testing.T, c investigatorCall) string {
				c.round0(t, func(v *Round) {
					if c.round == 1 {
						for _, id := range []string{"a", "b", "c"} {
							v.VisionRequests = append(v.VisionRequests, VisionRequest{ID: "shot-" + id, Attachment: Evidence{Ref: ptr(c.citable("intake")), FileID: "bundle"}, Question: "what is shot " + id})
						}
						return
					}
					ends(v)
				})
				return ""
			},
			vision: func(t *testing.T, call agentCall) string {
				transcribe(t, call, func(v *Vision) { v.Answer = call.Task.Vision.Question })
				return ""
			},
			check: func(t *testing.T, out Rounds, calls []investigatorCall, _ []string) {
				batch := decodeRef[VisionBatch](t, nil, calls[1].citable("vision status of round 1"))
				if len(batch.Results) != 2 || len(batch.Gaps) != 1 || batch.Gaps[0].ID != "vision-not-run-shot-c" || batch.Owner != out.Records[0].Round {
					t.Fatalf("vision batch = %+v", batch)
				}
				for _, res := range batch.Results {
					if v := decodeRef[Vision](t, nil, res.Vision); v.Request.ID != res.ID || v.Answer != "what is shot "+strings.TrimPrefix(res.ID, "shot-") {
						t.Errorf("result %s binds vision for %s", res.ID, v.Request.ID)
					}
				}
			}},
		{name: "vision requests of the last round become gaps", verdict: allSupported, policy: func(p *RoundPolicy) { p.MaxRounds = 1 },
			roles: "intake facts fact-check investigator fact-check",
			agent: func(t *testing.T, c investigatorCall) string {
				c.round0(t, func(v *Round) {
					v.VisionRequests = []VisionRequest{{ID: "late", Attachment: Evidence{Ref: ptr(c.citable("intake")), FileID: "bundle"}, Question: "what does it show"}}
				})
				return ""
			},
			check: func(t *testing.T, out Rounds, _ []investigatorCall, _ []string) {
				if len(out.Vision) != 1 {
					t.Fatalf("batches = %v", out.Vision)
				}
				if batch := decodeRef[VisionBatch](t, nil, out.Vision[0]); len(batch.Results) != 0 || len(batch.Gaps) != 1 || out.Limit != LimitRounds {
					t.Errorf("vision batch = %+v", batch)
				}
			}},
		{name: "a vision Step that copies the image wrongly or not as its own transcript is repaired", verdict: allSupported,
			roles: "intake facts fact-check vision vision investigator fact-check",
			facts: func(f *Facts, call agentCall) {
				f.VisionRequests = []VisionRequest{{ID: "shot", Attachment: Evidence{Ref: ptr(call.citable("intake")), FileID: "bundle"}, Question: "which host does the screenshot show"}}
			},
			vision: func(t *testing.T, call agentCall) string {
				if call.Request.Feedback == nil {
					transcribe(t, call, func(v *Vision) { v.Image.Ref = nil })
					return ""
				}
				if !strings.Contains(call.Request.Feedback.Message, "image.ref: got null") {
					t.Errorf("repair feedback = %q", call.Request.Feedback.Message)
				}
				transcribe(t, call, nil)
				return ""
			},
			agent: func(t *testing.T, c investigatorCall) string { c.round0(t, ends); return "" }},
		{name: "a vision Step that answers another request is repaired", verdict: allSupported,
			roles: "intake facts fact-check vision vision investigator fact-check",
			facts: func(f *Facts, call agentCall) {
				f.VisionRequests = []VisionRequest{{ID: "shot", Attachment: Evidence{Ref: ptr(call.citable("intake")), FileID: "bundle"}, Question: "what does it show"}}
			},
			vision: func(t *testing.T, call agentCall) string {
				if call.Request.Feedback == nil {
					transcribe(t, call, func(v *Vision) { v.Request.ID = "other" })
					return ""
				}
				if !strings.Contains(call.Request.Feedback.Message, `request.id: got "other"; want "shot"`) {
					t.Errorf("repair feedback = %q", call.Request.Feedback.Message)
				}
				transcribe(t, call, nil)
				return ""
			},
			agent: func(t *testing.T, c investigatorCall) string { c.round0(t, ends); return "" }},
		{name: "a timed-out vision Step reruns", verdict: allSupported, roles: "intake facts fact-check vision vision investigator fact-check",
			facts: func(f *Facts, call agentCall) {
				f.VisionRequests = []VisionRequest{{ID: "shot", Attachment: Evidence{Ref: ptr(call.citable("intake")), FileID: "bundle"}, Question: "which host does the screenshot show"}}
			},
			policy: func(p *RoundPolicy) { p.Vision.Timeout = time.Second },
			vision: func(t *testing.T, call agentCall) string {
				if call.Request.Feedback == nil {
					return "hold"
				}
				transcribe(t, call, nil)
				return ""
			},
			agent: func(t *testing.T, c investigatorCall) string { c.round0(t, ends); return "" },
			check: func(t *testing.T, out Rounds, _ []investigatorCall, _ []string) {
				if len(out.Recoveries) != 1 || out.Recoveries[0].Stage != "vision" || out.Recoveries[0].Code != engine.TimedOut {
					t.Errorf("recoveries = %+v", out.Recoveries)
				}
			}},
		{name: "vision requests beside an exactly covered round become gaps", verdict: allSupported, run: func(p *engine.RunPolicy) { p.MaxTotalAttempts = 44 },
			roles: "intake facts fact-check",
			facts: func(f *Facts, call agentCall) {
				f.VisionRequests = []VisionRequest{{ID: "shot", Attachment: Evidence{Ref: ptr(call.citable("intake")), FileID: "bundle"}, Question: "what does it show"}}
			},
			agent: func(t *testing.T, c investigatorCall) string {
				t.Error("dispatched a round past the budget")
				return ""
			},
			check: func(t *testing.T, out Rounds, _ []investigatorCall, _ []string) {
				if len(out.Vision) != 1 || out.Limit != LimitRun {
					t.Fatalf("rounds = %+v", out)
				}
				if batch := decodeRef[VisionBatch](t, nil, out.Vision[0]); len(batch.Results) != 0 || len(batch.Gaps) != 1 {
					t.Errorf("vision batch = %+v", batch)
				}
			}},
		{name: "vision requests of a last round with little budget left become gaps", verdict: allSupported, policy: func(p *RoundPolicy) { p.MaxRounds = 1 }, run: func(p *engine.RunPolicy) { p.MaxTotalAttempts = 44 },
			roles: "intake facts fact-check investigator fact-check",
			agent: func(t *testing.T, c investigatorCall) string {
				c.round0(t, func(v *Round) {
					v.VisionRequests = []VisionRequest{{ID: "late", Attachment: Evidence{Ref: ptr(c.citable("intake")), FileID: "bundle"}, Question: "what does it show"}}
				})
				return ""
			},
			check: func(t *testing.T, out Rounds, _ []investigatorCall, _ []string) {
				if len(out.Vision) != 1 || out.Limit != LimitRounds {
					t.Errorf("rounds = %+v", out)
				}
			}},
		{name: "vision requests the run budget cannot cover leave the rounds to the budget check", verdict: allSupported, run: func(p *engine.RunPolicy) { p.MaxTotalAttempts = 6 },
			roles: "intake facts fact-check",
			facts: func(f *Facts, call agentCall) {
				f.VisionRequests = []VisionRequest{{ID: "shot", Attachment: Evidence{Ref: ptr(call.citable("intake")), FileID: "bundle"}, Question: "which host does the screenshot show"}}
			},
			agent: func(t *testing.T, c investigatorCall) string {
				t.Error("dispatched a round past the budget")
				return ""
			},
			check: func(t *testing.T, out Rounds, _ []investigatorCall, _ []string) {
				if out.Limit != LimitRun || len(out.Records) != 0 || len(out.Vision) != 0 {
					t.Errorf("rounds = %+v", out)
				}
			}},
		{name: "verification needs three live sessions beside the investigator", verdict: allSupported, run: func(p *engine.RunPolicy) { p.MaxLiveSessions = 3 },
			roles: "intake facts fact-check", fails: "verification needs 3 live sessions",
			agent: func(t *testing.T, c investigatorCall) string { return "" }},
		{name: "vision parallelism must leave a live session for the investigator", verdict: allSupported, run: func(p *engine.RunPolicy) { p.MaxLiveSessions = 4 }, policy: func(p *RoundPolicy) { p.Vision.Parallel = 4 },
			roles: "intake facts fact-check", fails: "leaves no live session for the investigator",
			agent: func(t *testing.T, c investigatorCall) string { return "" }},
		{name: "a T1 challenge on a receipt reaches the next round", verdict: allSupported,
			roles: "intake facts fact-check investigator fact-check investigator fact-check",
			agent: func(t *testing.T, c investigatorCall) string {
				c.round0(t, func(v *Round) {
					if c.round == 2 {
						ends(v)
					}
				})
				return ""
			},
			steward: func(t *testing.T, call agentCall) string {
				v := stewardVerdict(call, "challenge")
				switch {
				case call.Request.Feedback == nil:
					v.Items[0].Target.ID = ptr("query-1")
				case !strings.Contains(call.Request.Feedback.Message, `has no item with id "query-1"; it is a files[] id there, not an item id`) || !itemIDsListQ1.MatchString(call.Request.Feedback.Message):
					t.Errorf("repair feedback = %q", call.Request.Feedback.Message)
				default:
					v.Items[0].Target.ID = ptr("q1")
				}
				call.reply(t, v, nil)
				return ""
			},
			check: func(t *testing.T, out Rounds, calls []investigatorCall, _ []string) {
				fb := calls[1].Request.Feedback
				if fb == nil || !strings.Contains(fb.Message, "The steward (T1) challenged: [ORCH-CB4]") || !strings.Contains(fb.Message, "item q1") || len(out.Stewards) != 1 || out.Stewards[0].Verdict != "challenge" || !slices.Contains(fb.Refs, out.Stewards[0].Ref) {
					t.Errorf("round 2 feedback = %+v", fb)
				}
			}},
		{name: "a T2a challenge sends the candidate back and the challenge limit still verifies the next candidate", verdict: allSupported, stewards: "T1 T2a T2b",
			policy: func(p *RoundPolicy) { p.MaxChallenges = 1 },
			roles:  "intake facts fact-check investigator investigator",
			agent: func(t *testing.T, c investigatorCall) string {
				c.round0(t, func(v *Round) {
					v.Status, v.FactsUpdate, v.Identity = "candidate", []Fact{}, nil
					v.DeployedBuilds, v.Candidate = deployedBuild(), codeClaim("b1", nil)
				})
				return ""
			},
			steward: func(t *testing.T, call agentCall) string {
				verdict := "pass"
				if call.Task.Trigger == "T2a" {
					verdict = "challenge"
				}
				if skipped := strings.Contains(call.Task.Requirements, "without a T2a gate"); skipped != (call.Task.Trigger == "T2b") {
					t.Errorf("%s requirements say T2a was skipped: %v", call.Task.Trigger, skipped)
				}
				call.reply(t, stewardVerdict(call, verdict), nil)
				return ""
			},
			check: func(t *testing.T, out Rounds, calls []investigatorCall, _ []string) {
				// The spent challenges skip T2a; the claim binds no steward and
				// the limit stays recorded even though verification passed.
				if out.Limit != LimitChallenges || !out.Passed() || len(out.Claims) != 1 || out.Claims[0].T2a != (contract.Ref{}) || !strings.Contains(calls[1].Request.Feedback.Message, "The steward (T2a) challenged") {
					t.Errorf("rounds = %+v", out)
				}
				if claim := decodeRef[Claim](t, nil, out.Claims[0].Claim); claim.Steward != nil {
					t.Errorf("claim steward = %+v; want null when T2a was skipped", claim.Steward)
				}
			}},
		{name: "spent challenges and verifications end the rounds without another claim", verdict: allSupported, stewards: "T1 T2a T2b",
			policy: func(p *RoundPolicy) { p.MaxChallenges, p.Verification.MaxRuns = 1, 1 },
			roles:  "intake facts fact-check investigator investigator",
			agent: func(t *testing.T, c investigatorCall) string {
				c.round0(t, func(v *Round) {
					v.Status, v.FactsUpdate, v.Identity = "candidate", []Fact{}, nil
					v.DeployedBuilds, v.Candidate = deployedBuild(), codeClaim("b1", nil)
				})
				return ""
			},
			steward: func(t *testing.T, call agentCall) string {
				verdict := "pass"
				if call.Task.Trigger == "T2b" {
					verdict = "challenge"
				}
				call.reply(t, stewardVerdict(call, verdict), nil)
				return ""
			},
			check: func(t *testing.T, out Rounds, _ []investigatorCall, _ []string) {
				if out.Limit != LimitVerifications || len(out.Claims) != 1 || out.Passed() {
					t.Errorf("rounds = %+v", out)
				}
			}},
		{name: "a stuck round gets a T3 redirection that does not count as a challenge", verdict: allSupported, stewards: "T1 T3 T2a T2b",
			policy: func(p *RoundPolicy) { p.MaxChallenges = 1 },
			roles:  "intake facts fact-check investigator investigator",
			agent: func(t *testing.T, c investigatorCall) string {
				c.round0(t, func(v *Round) {
					v.FactsUpdate, v.Identity = []Fact{}, nil
					v.Status = "stuck"
					if c.round == 2 {
						v.Status, v.DeployedBuilds, v.Candidate = "candidate", deployedBuild(), codeClaim("b1", nil)
					}
				})
				return ""
			},
			check: func(t *testing.T, out Rounds, calls []investigatorCall, _ []string) {
				if !out.Passed() || !strings.Contains(calls[1].Request.Feedback.Message, "The steward (T3) challenged") {
					t.Errorf("rounds = %+v", out)
				}
			}},
		{name: "two quiet continue rounds after T1 run a T4 direction check that may pass", verdict: allSupported, stewards: "T1 T4",
			policy: func(p *RoundPolicy) { p.DirectionCheckEvery, p.MaxRounds = 2, 6 },
			roles:  "intake facts fact-check investigator fact-check investigator investigator investigator",
			agent: func(t *testing.T, c investigatorCall) string {
				c.round0(t, func(v *Round) {
					if c.round > 1 {
						v.FactsUpdate, v.Identity = []Fact{}, nil
					}
					if c.round == 4 {
						ends(v)
					}
				})
				return ""
			},
			steward: func(t *testing.T, call agentCall) string {
				if want := fmt.Sprintf(stewardRequirements, call.Task.Trigger); !strings.Contains(call.Task.Requirements, want) {
					t.Errorf("%s requirements = %q", call.Task.Trigger, call.Task.Requirements)
				}
				call.reply(t, stewardVerdict(call, "pass"), nil)
				return ""
			},
			check: func(t *testing.T, out Rounds, calls []investigatorCall, _ []string) {
				// Round 1 ran T1, so it does not count; rounds 2 and 3 do.
				if t4 := out.Stewards[1]; t4.Round != 3 || t4.Verdict != "pass" {
					t.Errorf("T4 after round %d verdict %s, want a pass after round 3", t4.Round, t4.Verdict)
				}
				if fb := calls[3].Request.Feedback; fb != nil {
					t.Errorf("round 4 feedback = %+v, want none after a pass", fb)
				}
			}},
		{name: "a T4 challenge reaches the next round and does not count as a challenge", verdict: allSupported, stewards: "T1 T4 T2a T2b",
			policy: func(p *RoundPolicy) { p.DirectionCheckEvery, p.MaxRounds, p.MaxChallenges = 2, 6, 1 },
			roles:  "intake facts fact-check investigator fact-check investigator investigator investigator",
			agent: func(t *testing.T, c investigatorCall) string {
				c.round0(t, func(v *Round) {
					if c.round > 1 {
						v.FactsUpdate, v.Identity = []Fact{}, nil
					}
					if c.round == 4 {
						v.Status, v.DeployedBuilds, v.Candidate = "candidate", deployedBuild(), codeClaim("b1", nil)
					}
				})
				return ""
			},
			steward: func(t *testing.T, call agentCall) string {
				verdict := "pass"
				if call.Task.Trigger == "T4" {
					verdict = "challenge"
				}
				call.reply(t, stewardVerdict(call, verdict), nil)
				return ""
			},
			check: func(t *testing.T, out Rounds, calls []investigatorCall, _ []string) {
				// A counted T4 would spend the one challenge and skip T2a.
				fb := calls[3].Request.Feedback
				if fb == nil || !strings.Contains(fb.Message, "The steward (T4) challenged: [ORCH-CB4]") || !slices.Contains(fb.Refs, out.Stewards[1].Ref) {
					t.Errorf("round 4 feedback = %+v", fb)
				}
				if !out.Passed() || out.Limit != "" || out.Claims[0].T2a != out.Stewards[2].Ref {
					t.Errorf("rounds = %+v", out)
				}
			}},
		{name: "any steward call restarts the quiet round count", verdict: allSupported, stewards: "T1 T3 T4",
			policy: func(p *RoundPolicy) { p.DirectionCheckEvery, p.MaxRounds = 2, 8 },
			roles:  "intake facts fact-check investigator fact-check investigator investigator investigator investigator investigator",
			agent: func(t *testing.T, c investigatorCall) string {
				c.round0(t, func(v *Round) {
					if c.round > 1 {
						v.FactsUpdate, v.Identity = []Fact{}, nil
					}
					switch c.round {
					case 3:
						v.Status = "stuck"
					case 6:
						ends(v)
					}
				})
				return ""
			},
			check: func(t *testing.T, out Rounds, _ []investigatorCall, _ []string) {
				// Without the T3 restart, rounds 2 and 4 would run T4 after round 4.
				if t4 := out.Stewards[2]; t4.Round != 5 {
					t.Errorf("T4 after round %d, want after round 5", t4.Round)
				}
			}},
		{name: "a direction check every 0 rounds runs no T4", verdict: allSupported,
			policy: func(p *RoundPolicy) { p.DirectionCheckEvery, p.MaxRounds = 0, 6 },
			roles:  "intake facts fact-check investigator fact-check investigator investigator investigator",
			agent: func(t *testing.T, c investigatorCall) string {
				c.round0(t, func(v *Round) {
					if c.round > 1 {
						v.FactsUpdate, v.Identity = []Fact{}, nil
					}
					if c.round == 4 {
						ends(v)
					}
				})
				return ""
			}},
		{name: "a quiet last round gets no direction check", verdict: allSupported,
			policy: func(p *RoundPolicy) { p.DirectionCheckEvery, p.MaxRounds = 2, 3 },
			roles:  "intake facts fact-check investigator fact-check investigator investigator",
			agent: func(t *testing.T, c investigatorCall) string {
				c.round0(t, func(v *Round) {
					if c.round > 1 {
						v.FactsUpdate, v.Identity = []Fact{}, nil
					}
				})
				return ""
			},
			check: func(t *testing.T, out Rounds, _ []investigatorCall, _ []string) {
				if out.Limit != LimitRounds || len(out.Records) != 3 {
					t.Errorf("rounds = %+v", out)
				}
			}},
		{name: "with the default every, four continue rounds before a candidate run T4 after round 3", verdict: allSupported, stewards: "T1 T4 T2a T2b",
			policy: func(p *RoundPolicy) {
				p.DirectionCheckEvery, p.MaxRounds = DefaultConfig().Policy.DirectionCheckEvery, DefaultConfig().Policy.MaxRounds
			},
			roles: "intake facts fact-check investigator fact-check investigator investigator investigator investigator",
			agent: func(t *testing.T, c investigatorCall) string {
				c.round0(t, func(v *Round) {
					if c.round > 1 {
						v.FactsUpdate, v.Identity = []Fact{}, nil
					}
					if c.round == 5 {
						v.Status, v.DeployedBuilds, v.Candidate = "candidate", deployedBuild(), codeClaim("b1", nil)
					}
				})
				return ""
			},
			check: func(t *testing.T, out Rounds, _ []investigatorCall, _ []string) {
				if t4, t2a := out.Stewards[1], out.Stewards[2]; t4.Round != 3 || t2a.Round != 5 || !out.Passed() {
					t.Errorf("T4 after round %d, T2a after round %d, passed %v; want T4 after round 3 and T2a after round 5", t4.Round, t2a.Round, out.Passed())
				}
			}},
		{name: "a negative direction check interval fails the policy", verdict: allSupported, policy: func(p *RoundPolicy) { p.DirectionCheckEvery = -1 },
			roles: "intake facts fact-check", fails: "DirectionCheckEvery: got -1",
			agent: func(t *testing.T, c investigatorCall) string { return "" }},
		{name: "audit findings reach the next round and a finding without a recorded entry is repaired", verdict: allSupported,
			roles: "intake facts fact-check investigator fact-check investigator fact-check",
			agent: func(t *testing.T, c investigatorCall) string {
				c.round0(t, func(v *Round) {
					if c.round == 2 {
						ends(v)
					}
				})
				return ""
			},
			auditor: func(t *testing.T, call agentCall) string {
				finding := Finding{Category: "unreceipted-query", Entry: ptr("nope"), Evidence: []Evidence{}, Reason: "a log search without a receipt", Effect: "undermines"}
				if call.Request.Feedback != nil {
					if !strings.Contains(call.Request.Feedback.Message, `findings[0].entry: got "nope"`) {
						t.Errorf("repair feedback = %q", call.Request.Feedback.Message)
					}
					finding.Entry, finding.Receipt = nil, ptr("q1")
				}
				// Round 1 ran identity-only even though it confirmed stack-a.
				want := map[int]string{1: "The round ran with the confirmed home stack none", 2: `The round ran with the confirmed home stack "stack-a"`}[call.Task.Round]
				if !strings.Contains(call.Task.Requirements, want) {
					t.Errorf("round %d audit requirements do not say %q", call.Task.Round, want)
				}
				findings := []Finding{finding}
				if call.Task.Round == 2 {
					findings = []Finding{}
				}
				call.reply(t, Audit{Round: call.citable("round under audit"), Findings: findings, Gaps: []Gap{}}, nil)
				return ""
			},
			check: func(t *testing.T, out Rounds, calls []investigatorCall, _ []string) {
				if fb := calls[1].Request.Feedback; fb == nil || !strings.Contains(fb.Message, "The audit of round 1 reported 1 findings") || !slices.Contains(fb.Refs, out.Records[0].Audit) {
					t.Errorf("round 2 feedback = %+v", fb)
				}
			}},
		{name: "a finding on an unknown receipt is repaired with an identity lookup", verdict: allSupported,
			roles: "intake facts fact-check investigator fact-check",
			agent: func(t *testing.T, c investigatorCall) string { c.round0(t, ends); return "" },
			auditor: func(t *testing.T, call agentCall) string {
				// The round's identity lookups are receipts too, and the
				// first finding names one; the second names an unknown id.
				findings := []Finding{{Category: "delegation", Receipt: ptr("l-b"), Evidence: []Evidence{}, Reason: "a subagent call", Effect: "note"},
					{Category: "delegation", Receipt: ptr("q9"), Evidence: []Evidence{}, Reason: "a subagent call", Effect: "note"}}
				if call.Request.Feedback != nil {
					if !strings.Contains(call.Request.Feedback.Message, `findings[1].receipt: got "q9"; want the id of one of the round's receipts or identity lookups: one of q1, l-a, l-b`) {
						t.Errorf("repair feedback = %q", call.Request.Feedback.Message)
					}
					findings[1].Receipt, findings[1].Entry = nil, ptr(firstEntryID(t, call.citable("session observation")))
				}
				call.reply(t, Audit{Round: call.citable("round under audit"), Findings: findings, Gaps: []Gap{}}, nil)
				return ""
			}},
		{name: "a steward verdict for another trigger is repaired", verdict: allSupported,
			roles: "intake facts fact-check investigator fact-check",
			agent: func(t *testing.T, c investigatorCall) string {
				c.round0(t, func(v *Round) { v.Status = "continue" })
				return ""
			},
			policy: func(p *RoundPolicy) { p.MaxRounds = 1 },
			steward: func(t *testing.T, call agentCall) string {
				v := stewardVerdict(call, "pass")
				if call.Request.Feedback == nil {
					v.Trigger = "T2a"
				} else if !strings.Contains(call.Request.Feedback.Message, `trigger: got "T2a"; want "T1"`) {
					t.Errorf("repair feedback = %q", call.Request.Feedback.Message)
				}
				call.reply(t, v, nil)
				return ""
			}},
		{name: "a steward wiki page cited from elsewhere is repaired into its own copy", verdict: allSupported,
			roles: "intake facts fact-check investigator fact-check",
			agent: func(t *testing.T, c investigatorCall) string {
				c.round0(t, func(v *Round) { v.Status = "continue" })
				return ""
			},
			policy: func(p *RoundPolicy) { p.MaxRounds = 1 },
			steward: func(t *testing.T, call agentCall) string {
				v := stewardVerdict(call, "pass")
				page := Evidence{FileID: "page"}
				if call.Request.Feedback == nil {
					page.Ref = ptr(call.citable("intake"))
				} else if !strings.Contains(call.Request.Feedback.Message, "wiki[0].evidence[0].ref: want null") {
					t.Errorf("repair feedback = %q", call.Request.Feedback.Message)
				}
				v.Wiki = []StewardWiki{{Query: "tenant 17 failures", Evidence: []Evidence{page}}}
				call.reply(t, v, map[string][]byte{"page": []byte("a prior investigation\n")})
				return ""
			}},
		{name: "a T1 challenge on a round 1 candidate reaches round 2 before T2a", verdict: allSupported, stewards: "T1 T2a T2b",
			roles: "intake facts fact-check investigator investigator",
			agent: func(t *testing.T, c investigatorCall) string {
				c.round0(t, func(v *Round) {
					v.Status, v.FactsUpdate, v.Identity = "candidate", []Fact{}, nil
					v.DeployedBuilds, v.Candidate = deployedBuild(), codeClaim("b1", nil)
				})
				return ""
			},
			steward: func(t *testing.T, call agentCall) string {
				verdict := "pass"
				if call.Task.Trigger == "T1" {
					verdict = "challenge"
				}
				call.reply(t, stewardVerdict(call, verdict), nil)
				return ""
			},
			check: func(t *testing.T, out Rounds, calls []investigatorCall, _ []string) {
				if !out.Passed() || out.Stewards[1].Round != 2 || !strings.Contains(calls[1].Request.Feedback.Message, "The steward (T1) challenged") {
					t.Errorf("rounds = %+v", out)
				}
			}},
		{name: "a T1 challenge with no round left still lets T2a gate the candidate", verdict: allSupported, stewards: "T1 T2a T2b",
			policy: func(p *RoundPolicy) { p.MaxRounds = 1 },
			roles:  "intake facts fact-check investigator",
			agent: func(t *testing.T, c investigatorCall) string {
				c.round0(t, func(v *Round) {
					v.Status, v.FactsUpdate, v.Identity = "candidate", []Fact{}, nil
					v.DeployedBuilds, v.Candidate = deployedBuild(), codeClaim("b1", nil)
				})
				return ""
			},
			steward: func(t *testing.T, call agentCall) string {
				verdict := "pass"
				if call.Task.Trigger == "T1" {
					verdict = "challenge"
				}
				call.reply(t, stewardVerdict(call, verdict), nil)
				return ""
			},
			check: func(t *testing.T, out Rounds, _ []investigatorCall, _ []string) {
				if !out.Passed() {
					t.Errorf("rounds = %+v", out)
				}
			}},
		{name: "a stuck last round gets no redirection", verdict: allSupported, policy: func(p *RoundPolicy) { p.MaxRounds = 1 },
			roles: "intake facts fact-check investigator fact-check",
			agent: func(t *testing.T, c investigatorCall) string {
				c.round0(t, func(v *Round) { v.Status = "stuck" })
				return ""
			},
			check: func(t *testing.T, out Rounds, _ []investigatorCall, _ []string) {
				if out.Limit != LimitRounds || out.Last.Status != "stuck" {
					t.Errorf("rounds = %+v", out)
				}
			}},
		{name: "verifiers see only the claim and its evidence and a basis outside it is repaired", verdict: allSupported, stewards: "T1 T2a T2b",
			roles: "intake facts fact-check investigator",
			agent: func(t *testing.T, c investigatorCall) string {
				if !strings.Contains(c.Message, "Write evidence files into") || strings.Contains(c.Message, "This contract declares no files") {
					t.Errorf("investigator dispatch %q, want the file directories", c.Message)
				}
				c.round0(t, func(v *Round) {
					v.Status, v.FactsUpdate, v.Identity = "candidate", []Fact{}, nil
					v.DeployedBuilds, v.Candidate = deployedBuild(), codeClaim("b1", nil)
				})
				return ""
			},
			verifier: func(t *testing.T, call agentCall) string {
				claim := decodeRef[Claim](t, nil, call.citable("claim"))
				if labels := labelsOf(call.Task); labels != "claim,allowed evidence owner" || len(call.Request.Inputs) != 2 || call.Request.Inputs[0] != call.citable("claim") || call.Request.Inputs[1] != claim.Round || len(call.Task.Skills) != 0 || !strings.Contains(call.Task.Requirements, verifierRequirements) {
					t.Errorf("verifier sees %s, inputs %v, skills %v; want only the claim and its round", labels, call.Request.Inputs, call.Task.Skills)
				}
				if !strings.Contains(call.Message, "This contract declares no files") || strings.Contains(call.Message, "Write evidence files into") {
					t.Errorf("verifier dispatch %q, want the no-files instruction instead of the file directories", call.Message)
				}
				if *claim.Candidate.CodeRefs[0].Evidence[0].Ref != claim.Round {
					t.Errorf("code excerpt not cited through the round: %+v", claim.Candidate.CodeRefs[0])
				}
				if call.Task.Verify.Role != "con" {
					call.reply(t, verdictFor(call, nil), nil)
					return ""
				}
				v := verdictFor(call, nil)
				if call.Request.Feedback == nil {
					v.Assessment.Basis = []Evidence{{Ref: ptr(call.citable("claim")), FileID: "elsewhere"}}
				} else if !strings.Contains(call.Request.Feedback.Message, `assessment.basis[0]: file "elsewhere" is not cited exactly`) {
					t.Errorf("repair feedback = %q", call.Request.Feedback.Message)
				}
				call.reply(t, v, nil)
				return ""
			}},
		{name: "a verifier that keeps timing out is recorded unavailable", verdict: allSupported, stewards: "T1 T2a T2b",
			roles:  "intake facts fact-check investigator",
			policy: func(p *RoundPolicy) { p.Verification.Timeout = time.Second },
			agent: func(t *testing.T, c investigatorCall) string {
				c.round0(t, func(v *Round) {
					v.Status, v.FactsUpdate, v.Identity = "candidate", []Fact{}, nil
					v.DeployedBuilds, v.Candidate = deployedBuild(), codeClaim("b1", nil)
				})
				return ""
			},
			verifier: func(t *testing.T, call agentCall) string {
				if call.Task.Verify.Role == "cross" {
					return "hold"
				}
				call.reply(t, verdictFor(call, nil), nil)
				return ""
			},
			check: func(t *testing.T, out Rounds, _ []investigatorCall, _ []string) {
				delivery := decodeRef[Delivery](t, nil, out.Claims[0].Delivery)
				cross := delivery.Roles[2]
				if !cross.Unavailable || cross.Result != nil || len(cross.Failures) != 2 || cross.Failures[0].Code != string(engine.TimedOut) || delivery.Roles[0].Result == nil {
					t.Errorf("delivery = %+v", delivery)
				}
			}},
		{name: "a T2b challenge reopens the rounds and the verification limit ends them", verdict: allSupported, stewards: "T1 T2a T2b T2a",
			roles:  "intake facts fact-check investigator investigator",
			policy: func(p *RoundPolicy) { p.Verification.MaxRuns = 1; p.MaxChallenges = 3 },
			agent: func(t *testing.T, c investigatorCall) string {
				c.round0(t, func(v *Round) {
					v.Status, v.FactsUpdate, v.Identity = "candidate", []Fact{}, nil
					v.DeployedBuilds, v.Candidate = deployedBuild(), codeClaim("b1", nil)
				})
				return ""
			},
			steward: func(t *testing.T, call agentCall) string {
				verdict := "pass"
				if call.Task.Trigger == "T2b" {
					verdict = "challenge"
				}
				call.reply(t, stewardVerdict(call, verdict), nil)
				return ""
			},
			check: func(t *testing.T, out Rounds, calls []investigatorCall, _ []string) {
				if out.Limit != LimitVerifications || out.Passed() || len(out.Claims) != 1 || !strings.Contains(calls[1].Request.Feedback.Message, "The steward (T2b) challenged") {
					t.Errorf("rounds = %+v", out)
				}
			}},
		{name: "a verifier contract still invalid after its repair fails the run", verdict: allSupported,
			roles: "intake facts fact-check investigator", fails: `role: got "con"; want "pro"`,
			agent: func(t *testing.T, c investigatorCall) string {
				c.round0(t, func(v *Round) {
					v.Status, v.FactsUpdate, v.Identity = "candidate", []Fact{}, nil
					v.DeployedBuilds, v.Candidate = deployedBuild(), codeClaim("b1", nil)
				})
				return ""
			},
			verifier: func(t *testing.T, call agentCall) string {
				call.reply(t, verdictFor(call, func(v *Verification) {
					if v.Role == "pro" {
						v.Role = "con"
					}
				}), nil)
				return ""
			}},
		// Sessions, not attempts: the round reserves 38 attempts and the
		// verification 32 but the round itself takes only five, so no attempt
		// limit admits the round and refuses the verification.
		{name: "a run budget that covers T2a but not the verification ends the rounds", verdict: allSupported, stewards: "T1 T2a",
			roles: "intake facts fact-check investigator", run: func(p *engine.RunPolicy) { p.MaxTotalSessions = 16 },
			agent: func(t *testing.T, c investigatorCall) string {
				c.round0(t, func(v *Round) {
					v.Status, v.FactsUpdate, v.Identity = "candidate", []Fact{}, nil
					v.DeployedBuilds, v.Candidate = deployedBuild(), codeClaim("b1", nil)
				})
				return ""
			},
			check: func(t *testing.T, out Rounds, _ []investigatorCall, _ []string) {
				if out.Limit != LimitRun || len(out.Claims) != 0 {
					t.Errorf("rounds = %+v", out)
				}
			}},
		{name: "a T2b challenge counts toward the challenge limit and the next candidate is verified once more", verdict: allSupported, stewards: "T1 T2a T2b T2b",
			roles: "intake facts fact-check investigator investigator", policy: func(p *RoundPolicy) { p.MaxChallenges = 1 },
			agent: func(t *testing.T, c investigatorCall) string {
				c.round0(t, func(v *Round) {
					v.Status, v.FactsUpdate, v.Identity = "candidate", []Fact{}, nil
					v.DeployedBuilds, v.Candidate = deployedBuild(), codeClaim("b1", nil)
				})
				return ""
			},
			steward: func(t *testing.T, call agentCall) string {
				verdict := "pass"
				if call.Task.Trigger == "T2b" {
					verdict = "challenge"
					if labels := labelsOf(call.Task); !strings.Contains(labels, "verification 1 claim,verification 1 delivery,verification 1 pro,verification 1 con,verification 1 cross") {
						t.Errorf("T2b inputs = %s", labels)
					}
				}
				call.reply(t, stewardVerdict(call, verdict), nil)
				return ""
			},
			check: func(t *testing.T, out Rounds, _ []investigatorCall, _ []string) {
				if out.Limit != LimitChallenges || len(out.Claims) != 2 || out.Passed() {
					t.Errorf("rounds = %+v", out)
				}
			}},
		{name: "a candidate citing a steward's wiki copy is repaired", verdict: allSupported, stewards: "T1 T2a T2b",
			roles: "intake facts fact-check investigator fact-check investigator investigator",
			agent: func(t *testing.T, c investigatorCall) string {
				if c.round == 1 {
					c.round0(t, nil)
					return ""
				}
				c.round0(t, func(v *Round) {
					v.Status, v.FactsUpdate, v.Identity = "candidate", []Fact{}, nil
					v.DeployedBuilds, v.Candidate = deployedBuild(), codeClaim("b1", nil)
					if !c.repair {
						v.Candidate.AllowedEvidence = append(v.Candidate.AllowedEvidence, Evidence{Ref: ptr(c.citable("steward T1 after round 1")), FileID: "page"})
					} else if !strings.Contains(c.Request.Feedback.Message, "a triage.steward.v1; verifiers may not read it") {
						t.Errorf("repair feedback = %q", c.Request.Feedback.Message)
					}
				})
				return ""
			},
			steward: func(t *testing.T, call agentCall) string {
				v := stewardVerdict(call, "pass")
				v.Wiki = []StewardWiki{{Query: "tenant 17", Evidence: []Evidence{{FileID: "page"}}}}
				call.reply(t, v, map[string][]byte{"page": []byte("a prior investigation\n")})
				return ""
			}},
		{name: "a timed-out round reruns in a fresh session from the same inputs", verdict: allSupported, policy: func(p *RoundPolicy) { p.RoundTimeout = time.Second },
			roles: "intake facts fact-check investigator investigator fact-check",
			agent: func(t *testing.T, c investigatorCall) string {
				if c.Request.Feedback == nil {
					return "hold"
				}
				if c.Request.Feedback.SourceCode != string(engine.TimedOut) || !strings.HasPrefix(c.Request.Feedback.Message, fmt.Sprintf(rerunNote, engine.TimedOut)) {
					t.Errorf("rerun feedback = %+v, want the timeout diagnostic", c.Request.Feedback)
				}
				c.round0(t, ends)
				return ""
			},
			check: func(t *testing.T, out Rounds, calls []investigatorCall, handles []string) {
				if len(out.Recoveries) != 1 || out.Recoveries[0].Code != engine.TimedOut || len(handles) != 2 || handles[0] == handles[1] {
					t.Errorf("recoveries = %+v handles = %v", out.Recoveries, handles)
				}
				record := decodeRef[ObservationRecord](t, nil, out.Records[0].Observation)
				if len(record.Attempts) != 2 || record.Attempts[0].Committed || !record.Attempts[1].Committed || record.Round != out.Records[0].Round {
					t.Errorf("observation record = %+v, want the timed-out attempt and the committed one", record)
				}
				if a, b := calls[0].Task.Citable, calls[1].Task.Citable; len(a) != len(b) || a[len(a)-1] != b[len(b)-1] {
					t.Errorf("rerun inputs differ: %v vs %v", a, b)
				}
			}},
		{name: "context usage at the threshold hands off to a fresh session", verdict: allSupported, percent: ptr(95.0),
			roles: "intake facts fact-check investigator fact-check investigator fact-check",
			agent: func(t *testing.T, c investigatorCall) string {
				if c.round == 2 {
					c.round0(t, ends)
					return ""
				}
				c.round0(t, nil)
				return ""
			},
			check: func(t *testing.T, out Rounds, calls []investigatorCall, handles []string) {
				if fb := calls[1].Request.Feedback; fb == nil || !strings.Contains(fb.Message, "reached 95% context usage") {
					t.Errorf("round 2 feedback = %+v", fb)
				}
				if len(handles) != 2 || handles[0] == handles[1] {
					t.Errorf("round sessions = %v, want a fresh session after the handoff", handles)
				}
			}},
		{name: "unknown context usage keeps the session and says so", verdict: allSupported, unknown: true,
			roles: "intake facts fact-check investigator fact-check investigator fact-check",
			agent: func(t *testing.T, c investigatorCall) string {
				if c.round == 2 {
					c.round0(t, ends)
					return ""
				}
				c.round0(t, nil)
				return ""
			},
			check: func(t *testing.T, out Rounds, calls []investigatorCall, handles []string) {
				if fb := calls[1].Request.Feedback; fb == nil || !strings.Contains(fb.Message, "Context usage is unknown") {
					t.Errorf("round 2 feedback = %+v", fb)
				}
				if len(handles) != 2 || handles[0] != handles[1] {
					t.Errorf("round sessions = %v", handles)
				}
			}},
		{name: "the round limit ends a continuing investigation", verdict: allSupported, policy: func(p *RoundPolicy) { p.MaxRounds = 1 },
			roles: "intake facts fact-check investigator fact-check",
			agent: func(t *testing.T, c investigatorCall) string { c.round0(t, nil); return "" },
			check: func(t *testing.T, out Rounds, _ []investigatorCall, _ []string) {
				if out.Limit != LimitRounds || len(out.Records) != 1 || out.Last.Status != "continue" {
					t.Errorf("rounds = %+v", out)
				}
			}},
		{name: "an identity value that does not echo its row is repaired in the same session", verdict: allSupported,
			roles: "intake facts fact-check investigator investigator fact-check",
			agent: func(t *testing.T, c investigatorCall) string {
				if !c.repair {
					c.round0(t, func(v *Round) { ends(v); v.Identity.Decisions[0].Value = ptr("stack-b") })
					return ""
				}
				if !strings.Contains(c.Request.Feedback.Message, `want "stack-a", the stack of lookup "l-a" row 0`) {
					t.Errorf("repair feedback = %q", c.Request.Feedback.Message)
				}
				c.round0(t, ends)
				return ""
			},
			check: func(t *testing.T, out Rounds, _ []investigatorCall, handles []string) {
				if len(handles) != 2 || handles[0] != handles[1] || out.HomeStack != "stack-a" {
					t.Errorf("handles = %v home = %q", handles, out.HomeStack)
				}
				record := decodeRef[ObservationRecord](t, nil, out.Records[0].Observation)
				if len(record.Attempts) != 2 || record.Attempts[0].Committed || !record.Attempts[1].Committed {
					t.Errorf("observation record = %+v, want the rejected attempt and its repair", record)
				}
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			saved := harnessPercent
			defer func() { harnessPercent = saved }()
			if tc.percent != nil {
				harnessPercent = tc.percent
			}
			if tc.unknown {
				harnessPercent = nil
			}
			p := policy
			if tc.policy != nil {
				tc.policy(&p)
			}
			skills := newSkillFixture(t)
			var out Rounds
			var calls []investigatorCall
			var stewards []agentCall
			checks := 0
			started := time.Now()
			harnessPolicy = tc.run
			defer func() { harnessPolicy = nil }()
			res := runHarness(t, "CASE-17 pop=stack-a", func(ctx context.Context, r *engine.Run, _ engine.Input) (engine.Result, error) {
				sk, err := PrepareSkills(ctx, r, r.Root(), skills.source)
				if err != nil {
					return engine.Result{}, err
				}
				s0, err := runS0(ctx, r, sk, S0Models{Intake: model, Facts: model, Validator: model}, 0)
				if err != nil {
					return engine.Result{}, err
				}
				out, err = runRounds(ctx, r, sk, s0, RoundModels{Investigator: model, Validator: model, Steward: model}, p)
				if err != nil {
					return engine.Result{}, err
				}
				// Every session is closed by the rounds themselves, not
				// by the run's final cleanup.
				for id, s := range r.Snapshot().Sessions {
					if s.State != "Closed" {
						t.Errorf("session %s is %s when the rounds return", id, s.State)
					}
				}
				if len(out.Records) == 0 {
					return engine.Result{}, nil
				}
				last := out.Records[len(out.Records)-1].Round
				return engine.Result{Outputs: map[string]contract.Ref{"round": last}, Final: &engine.FinalSelection{Output: "round"}}, nil
			}, func(t *testing.T, call agentCall) string {
				switch call.Role {
				case "intake":
					v, files := intakeFiles()
					call.reply(t, v, files)
				case "facts":
					f := factsFor(call)
					if tc.facts != nil {
						tc.facts(&f, call)
					}
					call.reply(t, f, nil)
				case "vision":
					if tc.vision != nil {
						return tc.vision(t, call)
					}
					transcribe(t, call, nil)
				case "fact-check":
					if call.Task.Round > 0 {
						checks++
					}
					if tc.checker != nil && call.Task.Round > 0 {
						return tc.checker(t, call, checks)
					}
					call.reply(t, checkFor(t, call, tc.verdict), nil)
				case "verify-pro", "verify-con", "verify-cross":
					if tc.verifier != nil {
						return tc.verifier(t, call)
					}
					call.reply(t, verdictFor(call, nil), nil)
				case "audit":
					if tc.auditor != nil {
						return tc.auditor(t, call)
					}
					call.reply(t, Audit{Round: call.citable("round under audit"), Findings: []Finding{}, Gaps: []Gap{}}, nil)
				case "steward":
					stewards = append(stewards, call)
					if tc.steward != nil {
						return tc.steward(t, call)
					}
					call.reply(t, stewardVerdict(call, "pass"), nil)
				case "investigator":
					c := investigatorCall{agentCall: call, round: call.Task.Round, repair: call.Request.Feedback != nil && strings.HasPrefix(call.Request.Feedback.Message, "Previous contract")}
					calls = append(calls, c)
					return tc.agent(t, c)
				}
				return ""
			})
			if tc.fails != "" {
				if res.Report.Outcome != engine.Failed || !strings.Contains(fmt.Sprint(res.Report.Failure), tc.fails) {
					t.Fatalf("outcome = %s failure = %v, want %q", res.Report.Outcome, res.Report.Failure, tc.fails)
				}
				return
			}
			if res.Report.Outcome != engine.Succeeded {
				t.Fatalf("outcome = %s: %v", res.Report.Outcome, res.Report.Failure)
			}
			if tc.within > 0 && time.Since(started) > tc.within {
				t.Errorf("took %s, want under %s", time.Since(started), tc.within)
			}
			var roles []string
			audits := 0
			for _, role := range res.Roles {
				switch role {
				case "audit":
					audits++
				case "steward", "verify-pro", "verify-con", "verify-cross":
				default:
					roles = append(roles, role)
				}
			}
			if got := strings.Join(roles, " "); got != tc.roles {
				t.Fatalf("dispatched roles without audits and stewards = %q, want %q", got, tc.roles)
			}
			if tc.fails == "" && (audits < len(out.Records) || len(out.Records) > 0 && out.Records[len(out.Records)-1].Audit == (contract.Ref{})) {
				t.Errorf("audits = %d for %d rounds", audits, len(out.Records))
			}
			var triggers []string
			for _, st := range out.Stewards {
				triggers = append(triggers, st.Trigger)
			}
			// T1 follows the identity round unless that round was blocked.
			want := tc.stewards
			if want == "" && len(out.Records) > 0 && (len(out.Records) != 1 || out.Last.Status != "blocked") {
				want = "T1"
			}
			if got := strings.Join(triggers, " "); tc.fails == "" && got != want {
				t.Errorf("steward triggers = %q, want %q", got, want)
			}
			var handles []string
			var rounds []engine.AttemptState
			for _, a := range res.Report.Snapshot.Attempts {
				if a.Key == "round" {
					rounds = append(rounds, a)
				}
			}
			slices.SortFunc(rounds, func(a, b engine.AttemptState) int { return a.StartedAt.Compare(b.StartedAt) })
			for _, a := range rounds {
				handles = append(handles, a.HandleID)
			}
			for _, s := range res.Report.Snapshot.Sessions {
				if s.State != "Closed" {
					t.Errorf("session %s left %s", s.ID, s.State)
				}
			}
			if tc.check != nil {
				tc.check(t, out, calls, handles)
			}
		})
	}
}

func TestRoundFits(t *testing.T) {
	p := RoundPolicy{TimeoutRetries: 1}
	snapshot := func(sessions, attempts int) engine.Snapshot {
		s := engine.Snapshot{CreatedAt: time.Now(), Policy: engine.RunPolicy{MaxTotalSessions: 14, MaxTotalAttempts: 40, RunTimeout: time.Hour}, Sessions: map[string]engine.SessionStatus{}, Attempts: map[string]engine.AttemptState{}}
		for i := range sessions {
			s.Sessions[fmt.Sprint(i)] = engine.SessionStatus{}
		}
		for i := range attempts {
			s.Attempts[fmt.Sprint(i)] = engine.AttemptState{}
		}
		return s
	}
	for _, tc := range []struct {
		sessions, attempts int
		fits               bool
	}{{2, 2, true}, {3, 2, false}, {2, 3, false}} {
		if got := roundFits(snapshot(tc.sessions, tc.attempts), p); got != tc.fits {
			t.Errorf("roundFits(%d sessions, %d attempts) = %v, want %v", tc.sessions, tc.attempts, got, tc.fits)
		}
	}
	// A round's worst case must also fit before the run deadline.
	late := snapshot(0, 0)
	p.RoundTimeout = time.Hour
	if roundFits(late, p) {
		t.Error("a round that cannot finish before the deadline fits")
	}
	late.Policy.DisableRunTimeout = true
	if !roundFits(late, p) {
		t.Error("a run without a deadline refused a round")
	}
}

// transcribe is the fake vision agent: it answers the request it was given.
func transcribe(t *testing.T, call agentCall, change func(*Vision)) {
	t.Helper()
	v := Vision{Request: call.Task.Vision.Request, Image: call.Task.Vision.Image, Transcript: Evidence{FileID: "transcript"}, Answer: "a host name", Gaps: []Gap{}}
	if change != nil {
		change(&v)
	}
	call.reply(t, v, map[string][]byte{"transcript": []byte("host acme.example.invalid\n")})
}

func labelsOf(t task) string {
	var labels []string
	for _, in := range t.Citable {
		labels = append(labels, in.Label)
	}
	return strings.Join(labels, ",")
}

func TestVisionAllowed(t *testing.T) {
	p := RoundPolicy{TimeoutRetries: 1, Vision: VisionPolicy{MaxSteps: 5}}
	snapshot := func(sessions, attempts int) engine.Snapshot {
		s := engine.Snapshot{Policy: engine.RunPolicy{MaxTotalSessions: 20, MaxTotalAttempts: 57}, Sessions: map[string]engine.SessionStatus{}, Attempts: map[string]engine.AttemptState{}}
		for i := range sessions {
			s.Sessions[fmt.Sprint(i)] = engine.SessionStatus{}
		}
		for i := range attempts {
			s.Attempts[fmt.Sprint(i)] = engine.AttemptState{}
		}
		return s
	}
	// A round reserves 12 sessions and 38 attempts; a vision Step takes up
	// to 2 sessions and 6 attempts; the batch record takes 1 attempt.
	for _, tc := range []struct {
		sessions, attempts, used, want int
	}{
		{0, 0, 0, 3},
		{0, 0, 3, 2},
		{6, 0, 0, 1},
		{8, 0, 0, 0},
		{0, 5, 0, 2},
		{0, 12, 0, 1},
		{0, 13, 0, 0},
		{0, 25, 0, 0},
	} {
		if got := visionAllowed(snapshot(tc.sessions, tc.attempts), p, tc.used); got != tc.want {
			t.Errorf("visionAllowed(%d sessions, %d attempts, %d used) = %d, want %d", tc.sessions, tc.attempts, tc.used, got, tc.want)
		}
	}
}

func TestSameEvidence(t *testing.T) {
	owner, other := contract.Ref{AttemptID: "owner"}, contract.Ref{AttemptID: "other"}
	whole := ""
	want := Evidence{Ref: &owner, FileID: "bundle", Locator: &Locator{Pointer: &whole}}
	for _, tc := range []struct {
		name string
		got  Evidence
		err  string
	}{
		{"same", Evidence{Ref: &owner, FileID: "bundle", Locator: &Locator{Pointer: &whole}}, ""},
		{"null ref", Evidence{FileID: "bundle", Locator: want.Locator}, "image.ref: got null"},
		{"other ref", Evidence{Ref: &other, FileID: "bundle", Locator: want.Locator}, "image.ref: got attempt other"},
		{"other file", Evidence{Ref: &owner, FileID: "shot", Locator: want.Locator}, `image.file_id: got "shot"; want "bundle"`},
		{"other locator", Evidence{Ref: &owner, FileID: "bundle"}, "image.locator"},
	} {
		if got := errText(sameEvidence("image", tc.got, want)); tc.err == "" && got != "" || tc.err != "" && !strings.Contains(got, tc.err) {
			t.Errorf("%s: sameEvidence = %q, want %q", tc.name, got, tc.err)
		}
	}
}

func TestAbsentGapID(t *testing.T) {
	long := strings.Repeat("x", 127)
	for _, tc := range []struct {
		name string
		id   string
		gaps []Gap
		want string
	}{
		{"short id", "pop", nil, "p-pop"},
		{"long id falls back to a position", long, []Gap{{ID: "p-a"}}, "p-2"},
		{"a fallback colliding with a short id gets a suffix", long, []Gap{{ID: "p-2"}}, "p-2-2"},
		{"suffixes chain", long, []Gap{{ID: "p-3"}, {ID: "p-3-2"}}, "p-3-3"},
	} {
		if got := absentGapID("p-", tc.id, tc.gaps); got != tc.want {
			t.Errorf("%s: absentGapID = %q, want %q", tc.name, got, tc.want)
		}
	}
}

func TestVisionPolicyCheck(t *testing.T) {
	model := runtime.ModelSpec{Provider: "fixture", ID: "model"}
	for _, tc := range []struct {
		name string
		p    VisionPolicy
		ok   bool
	}{
		{"valid", VisionPolicy{Model: model, MaxSteps: 1, Parallel: 1, Timeout: time.Second}, true},
		{"no model", VisionPolicy{MaxSteps: 1, Parallel: 1, Timeout: time.Second}, false},
		{"no parallelism", VisionPolicy{Model: model, MaxSteps: 1, Timeout: time.Second}, false},
		{"no timeout", VisionPolicy{Model: model, MaxSteps: 1, Parallel: 1}, false},
	} {
		if err := tc.p.check(); (err == nil) != tc.ok {
			t.Errorf("%s: check = %v", tc.name, err)
		}
	}
}

// stewardVerdict is the fake steward: a pass, or a challenge on the latest
// round; T3 always challenges.
func stewardVerdict(call agentCall, verdict string) Steward {
	if call.Task.Trigger == "T3" {
		verdict = "challenge"
	}
	v := Steward{Trigger: call.Task.Trigger, Verdict: verdict, Notes: []string{}, Items: []StewardItem{}, Wiki: []StewardWiki{}, Gaps: []Gap{}}
	if verdict == "challenge" {
		round := call.citable(fmt.Sprintf("round %d", call.Task.Round))
		v.Items = []StewardItem{{PatternID: "ORCH-CB4", Target: StewardTarget{Ref: round}, Question: "where is the runtime evidence for this?"}}
	}
	return v
}

// firstEntryID reads the first recorded entry id of an observation record.
func firstEntryID(t *testing.T, ref contract.Ref) string {
	t.Helper()
	raw, err := os.ReadFile(ref.Path)
	if err != nil {
		t.Fatal(err)
	}
	p, err := contract.DecodePublication[ObservationRecord](raw)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range p.Files {
		if f.ID != *p.Data.Attempts[0].EntriesFile {
			continue
		}
		data, err := os.ReadFile(filepath.Join(filepath.Dir(ref.Path), f.Path))
		if err != nil {
			t.Fatal(err)
		}
		if ids := entryIDs(data); len(ids) > 0 {
			return ids[0]
		}
	}
	t.Fatal("the observation records no entry")
	return ""
}

var itemIDsListQ1 = regexp.MustCompile(`item ids in its data: [^;]*\bq1\b`)

func TestItemIDs(t *testing.T) {
	data := json.RawMessage(`{"receipts":[{"id":"q2"},{"id":"q1"}],"gap_dispositions":[{"gap":{"ref":{"run_id":"r"},"id":"g-other"}}],"nested":{"ref":{"run_id":"r"},"id":"pointer","child":{"id":"q3"}},"numeric":{"id":7},"candidate":{"premises":["P1 (runtime): text"]}}`)
	if got := itemIDs(data); !slices.Equal(got, []string{"q1", "q2", "q3"}) {
		t.Errorf("itemIDs = %v, want [q1 q2 q3]", got)
	}
	hint := itemIDHint(data)
	for _, want := range []string{"item ids in its data: q1, q2, q3", "a premise or a statement, is targeted with a null id"} {
		if !strings.Contains(hint, want) {
			t.Errorf("hint %q lacks %q", hint, want)
		}
	}
	if got := itemIDHint(json.RawMessage(`{"candidate":{"premises":["P1"]}}`)); !strings.Contains(got, "item ids in its data: none;") {
		t.Errorf("hint without ids = %q", got)
	}
	var many []string
	for i := 0; i < maxListedIDs+3; i++ {
		many = append(many, fmt.Sprintf(`{"id":"i%02d"}`, i))
	}
	if got := itemIDHint(json.RawMessage(`{"items":[` + strings.Join(many, ",") + `]}`)); !strings.Contains(got, "i19 and 3 more;") || strings.Contains(got, "i20") {
		t.Errorf("long hint = %q", got)
	}
}

func TestAttachObservations(t *testing.T) {
	dir := t.TempDir()
	big := filepath.Join(dir, "big.jsonl")
	if err := os.WriteFile(big, bytes.Repeat([]byte("x"), 64<<20+1), 0600); err != nil {
		t.Fatal(err)
	}
	small := filepath.Join(dir, "small.jsonl")
	if err := os.WriteFile(small, []byte(`{"source":"rpc","entry":{"id":"e1"}}`+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	var record ObservationRecord
	var ids map[string]bool
	report := runSkills(t, func(ctx context.Context, r *engine.Run) error {
		round, err := attachFixture(ctx, r, "round", PromptSchema, CallerPrompt{Ticket: "CASE-17"}, nil)
		if err != nil {
			return err
		}
		ref, got, err := attachObservations(ctx, r, "observation", round, []observed{
			{"a1", &engine.Observation{Path: small, Entries: 1, Calls: []engine.ToolCall{{EntryID: "e2", Tool: "bash", Arguments: "ls"}}}},
			{"a2", &engine.Observation{Path: big, Entries: 9}},
			{"a3", &engine.Observation{Path: filepath.Join(dir, "absent.jsonl"), Gaps: []string{"stopped at the entry limit"}}},
		})
		if err != nil {
			return err
		}
		ids = got
		record = decodeRef[ObservationRecord](t, r, ref)
		return nil
	})
	if report.Outcome != engine.Succeeded {
		t.Fatalf("fixture run failed: %v", report.Failure)
	}
	if !ids["e1"] || !ids["e2"] || len(ids) != 2 {
		t.Errorf("entry ids = %v", ids)
	}
	a := record.Attempts
	if len(a) != 3 || a[0].EntriesFile == nil || a[0].CallsFile == nil || a[1].EntriesFile != nil || a[2].EntriesFile != nil {
		t.Fatalf("attempts = %+v", a)
	}
	if !strings.Contains(strings.Join(a[1].Gaps, ";"), "entries file not attached") || !strings.Contains(strings.Join(a[2].Gaps, ";"), "could not be read") {
		t.Errorf("gaps = %v / %v", a[1].Gaps, a[2].Gaps)
	}
	note := coverageNote(record)
	for _, want := range []string{"a2: entries file not attached", "a3: stopped at the entry limit", "treat the absence of a call as unknown"} {
		if !strings.Contains(note, want) {
			t.Errorf("coverage note %q lacks %q", note, want)
		}
	}
	if coverageNote(ObservationRecord{Attempts: []ObservedAttempt{{AttemptID: "a"}}}) != "" {
		t.Error("a complete observation has a coverage note")
	}
}

func TestAttachObservationsWithinAttemptLimits(t *testing.T) {
	dir := t.TempDir()
	var paths []string
	for i := range 2 {
		path := filepath.Join(dir, fmt.Sprintf("e%d.jsonl", i))
		if err := os.WriteFile(path, []byte(fmt.Sprintf(`{"source":"rpc","entry":{"id":"e%d"}}`+"\n", i)), 0600); err != nil {
			t.Fatal(err)
		}
		paths = append(paths, path)
	}
	policy := engine.DefaultRunPolicy()
	policy.MaxAttemptFiles = 3
	var record ObservationRecord
	var ids map[string]bool
	report := runSkillsPolicy(t, policy, func(ctx context.Context, r *engine.Run) error {
		round, err := attachFixture(ctx, r, "round", PromptSchema, CallerPrompt{Ticket: "CASE-17"}, nil)
		if err != nil {
			return err
		}
		ref, got, err := attachObservations(ctx, r, "observation", round, []observed{
			{"a1", &engine.Observation{Path: paths[0], Entries: 1, Calls: []engine.ToolCall{{EntryID: "c1", Tool: "bash"}}}},
			{"a2", &engine.Observation{Path: paths[1], Entries: 1, Calls: []engine.ToolCall{{EntryID: "c2", Tool: "bash"}}}},
		})
		if err != nil {
			return err
		}
		ids, record = got, decodeRef[ObservationRecord](t, r, ref)
		return nil
	})
	if report.Outcome != engine.Succeeded {
		t.Fatalf("fixture run failed: %v", report.Failure)
	}
	a := record.Attempts
	// Both indexes go first; one entries file still fits, the other is a gap.
	if a[0].CallsFile == nil || a[1].CallsFile == nil || a[0].EntriesFile == nil || a[1].EntriesFile != nil || !strings.Contains(strings.Join(a[1].Gaps, ";"), "reached the attempt file limits") {
		t.Fatalf("attempts = %+v", a)
	}
	if !ids["c1"] || !ids["c2"] || !ids["e0"] || ids["e1"] {
		t.Errorf("entry ids = %v; want only committed entries", ids)
	}
}

// verdictFor is the fake verifier: it supports the claim from its first
// allowed evidence file.
func verdictFor(call agentCall, change func(*Verification)) Verification {
	v := call.Task.Verify
	out := Verification{Claim: v.Claim, Role: v.Role, AllowedEvidence: v.AllowedEvidence, Assessment: VerificationAssessment{
		Support: "supported", Reason: "the query result shows it", Basis: []Evidence{v.AllowedEvidence[0]}, RuntimeBasis: []Evidence{},
		Measurement: "valid", Window: "unavailable", Filter: "unavailable", Environment: "stack-a", Release: "unavailable", Counterexamples: []VerificationIssue{}, Gaps: []string{}}}
	if change != nil {
		change(&out)
	}
	return out
}

func TestCheckVerification(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*Verification, contract.Ref)
		files  map[string][]byte
		want   string
	}{
		{name: "valid", change: func(*Verification, contract.Ref) {}},
		{name: "files", change: func(*Verification, contract.Ref) {}, files: map[string][]byte{"x": []byte("x")}, want: "a verifier writes no files"},
		{name: "another claim", change: func(v *Verification, other contract.Ref) { v.Claim = other }, want: "claim:"},
		{name: "another role", change: func(v *Verification, _ contract.Ref) { v.Role = "con" }, want: `role: got "con"; want "pro"`},
		{name: "evidence out of order", change: func(v *Verification, _ contract.Ref) {
			v.AllowedEvidence[0], v.AllowedEvidence[1] = v.AllowedEvidence[1], v.AllowedEvidence[0]
		}, want: `allowed_evidence[0].file_id: got "`},
		// Live: two verifiers wrote ref null for the round's own files.
		{name: "evidence without the round ref", change: func(v *Verification, _ contract.Ref) {
			v.AllowedEvidence[1].Ref = nil
		}, want: "allowed_evidence[1].ref: got null; want attempt "},
		{name: "evidence dropped", change: func(v *Verification, _ contract.Ref) {
			v.AllowedEvidence = v.AllowedEvidence[:1]
		}, want: "allowed_evidence: got 1 entries; want the claim's 2 copied in order"},
		{name: "blank measurement", change: func(v *Verification, _ contract.Ref) { v.Assessment.Measurement = "\u00a0" }, want: "assessment.measurement"},
		{name: "blank gap", change: func(v *Verification, _ contract.Ref) { v.Assessment.Gaps = []string{"\u00a0"} }, want: "assessment.gaps[0]"},
		{name: "runtime basis outside", change: func(v *Verification, other contract.Ref) {
			v.Assessment.RuntimeBasis = []Evidence{{Ref: &other, FileID: "prompt"}}
		}, want: `assessment.runtime_basis[0]: file "prompt" is not cited exactly`},
		{name: "basis with another ref", change: func(v *Verification, _ contract.Ref) {
			e := v.AllowedEvidence[0]
			e.Ref = nil
			v.Assessment.Basis = []Evidence{e}
		}, want: `is not cited exactly as the claim allows it: got ref null`},
		// Live: a verifier met the null ref and then, after its repair, the
		// locator; both are reported in one rejection now.
		{name: "null ref and an added locator together", change: func(v *Verification, _ contract.Ref) {
			e := v.AllowedEvidence[0]
			offset, length := int64(0), int64(10)
			e.Locator = &Locator{Offset: &offset, Length: &length}
			v.Assessment.Basis = []Evidence{e}
			v.AllowedEvidence[1].Ref = nil
		}, want: "allowed_evidence[1].ref: got null; want attempt "},
		{name: "null ref and an added locator, the locator also listed", change: func(v *Verification, _ contract.Ref) {
			e := v.AllowedEvidence[0]
			offset, length := int64(0), int64(10)
			e.Locator = &Locator{Offset: &offset, Length: &length}
			v.Assessment.Basis = []Evidence{e}
			v.AllowedEvidence[1].Ref = nil
		}, want: "\nassessment.basis[0]: file "},
		{name: "evidence dropped and a basis outside", change: func(v *Verification, other contract.Ref) {
			v.AllowedEvidence = v.AllowedEvidence[:1]
			v.Assessment.Basis = []Evidence{{Ref: &other, FileID: "prompt"}}
		}, want: "copied in order\nassessment.basis[0]: file \"prompt\""},
		{name: "blank counterexample with a basis outside", change: func(v *Verification, other contract.Ref) {
			v.Assessment.Counterexamples = []VerificationIssue{{Statement: "s", Disposition: "\u00a0", Reason: "r", Basis: []Evidence{{Ref: &other, FileID: "prompt"}}}}
		}, want: "reason must not be blank\nassessment.counterexamples[0].basis[0]: file \"prompt\""},
		{name: "blank fields in a fixed order", change: func(v *Verification, _ contract.Ref) {
			v.Assessment.Window, v.Assessment.Support = "\u00a0", "\u00a0"
		}, want: "assessment.support: got only whitespace; state it, or state that it is unavailable\nassessment.window: "},
		// Live: verifiers narrowed allowed entries with a locator of their own.
		{name: "basis with an added locator", change: func(v *Verification, _ contract.Ref) {
			e := v.AllowedEvidence[0]
			offset, length := int64(0), int64(10)
			e.Locator = &Locator{Offset: &offset, Length: &length}
			v.Assessment.Basis = []Evidence{e}
		}, want: `with locator offset 0 length 10; want an exact copy of ref attempt `},
		{name: "basis with a mistyped digest", change: func(v *Verification, _ contract.Ref) {
			e := v.AllowedEvidence[0]
			ref := *e.Ref
			ref.SHA256 = strings.Repeat("0", 64)
			e.Ref = &ref
			v.Assessment.Basis = []Evidence{e}
		}, want: `(yours differs in sha256 "` + strings.Repeat("0", 64) + `"`},
		{name: "basis of an unknown file", change: func(v *Verification, _ contract.Ref) {
			v.Assessment.Basis = []Evidence{{FileID: "nowhere"}}
		}, want: `file "nowhere" is not cited exactly as the claim allows it: the claim's allowed_evidence has no entry for this file id`},
		{name: "counterexample basis outside", change: func(v *Verification, other contract.Ref) {
			v.Assessment.Counterexamples = []VerificationIssue{{Statement: "s", Disposition: "d", Reason: "r", Basis: []Evidence{{Ref: &other, FileID: "prompt"}}}}
		}, want: "assessment.counterexamples[0].basis[0]"},
		{name: "blank counterexample", change: func(v *Verification, _ contract.Ref) {
			v.Assessment.Counterexamples = []VerificationIssue{{Statement: "s", Disposition: "\u00a0", Reason: "r", Basis: []Evidence{}}}
		}, want: "assessment.counterexamples[0]: statement, disposition and reason"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var err error
			report := runSkills(t, func(ctx context.Context, r *engine.Run) error {
				v, files := intakeFiles()
				intake, e := attachFixture(ctx, r, "intake", IntakeSchema, v, files)
				if e != nil {
					return e
				}
				round := baseRound(intake)
				round.Status, round.FactsUpdate, round.Identity, round.Receipts = "candidate", []Fact{}, nil, []Receipt{}
				round.DeployedBuilds, round.Candidate = deployedBuild(), codeClaim("b1", nil)
				roundRef, e := attachFixture(ctx, r, "round", RoundSchema, round, roundFiles())
				if e != nil {
					return e
				}
				other, e := attachFixture(ctx, r, "other", PromptSchema, CallerPrompt{Ticket: "CASE-17"}, map[string][]byte{"prompt": []byte("CASE-17")})
				if e != nil {
					return e
				}
				claim := claimFor(roundRef, *round.Candidate, other)
				claimRef, e := attachFixture(ctx, r, "claim", ClaimSchema, claim, nil)
				if e != nil {
					return e
				}
				verification := verdictFor(agentCall{Task: task{Verify: &verifyTask{Role: "pro", Claim: claimRef, AllowedEvidence: claim.Candidate.AllowedEvidence}}}, nil)
				verification.AllowedEvidence = slices.Clone(verification.AllowedEvidence)
				tc.change(&verification, other)
				ref, e := attachFixture(ctx, r, "verification", VerificationSchema, verification, tc.files)
				if e != nil {
					return e
				}
				err = checkVerification(ctx, r, ref, claimRef, claim, "pro")
				return nil
			})
			if report.Outcome != engine.Succeeded {
				t.Fatalf("fixture run failed: %v", report.Failure)
			}
			if got := errText(err); tc.want == "" && got != "" || tc.want != "" && !strings.Contains(got, tc.want) {
				t.Fatalf("checkVerification = %q, want %q", got, tc.want)
			}
		})
	}
}
