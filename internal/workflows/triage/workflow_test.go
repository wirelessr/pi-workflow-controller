package triage

import (
	"context"
	"strings"
	"testing"

	"pi-workflow-controller/internal/engine"
	"pi-workflow-controller/internal/runtime"
)

// TestExecute runs the whole workflow with its default configuration over
// the real engine, runtime and RPC protocol, without and with a model map.
// With a map every session starts the mapped model at the declared thinking,
// and the verifier and report owner checks accept it.
func TestExecute(t *testing.T) {
	// Run with the shipped run limits; the harness keeps its own runtime
	// timeouts.
	harnessPolicy = func(p *engine.RunPolicy) {
		runtime := p.Runtime
		*p = RunPolicy()
		p.Runtime = runtime
	}
	defer func() { harnessPolicy = nil }()
	c := DefaultConfig()
	want := map[string]runtime.ModelSpec{}
	mapped := engine.ModelMap{}
	for name, fields := range roleFields(&c) {
		want[name] = *fields[0]
		mapped[fields[0].Provider+"/"+fields[0].ID] = runtime.ModelSpec{Provider: "provider-b", ID: "mapped/" + fields[0].ID}
	}
	// Vision runs only on screenshots, which this ticket has none of.
	delete(want, "triage-vision")
	for _, tc := range []struct {
		name   string
		models engine.ModelMap
	}{{"declared", nil}, {"model map", mapped}} {
		t.Run(tc.name, func(t *testing.T) {
			harnessModelMap = tc.models
			defer func() { harnessModelMap = nil }()
			skills := newSkillFixture(t)
			res := runHarness(t, "CASE-17 pop=pop-a", func(ctx context.Context, r *engine.Run, _ engine.Input) (engine.Result, error) {
				return execute(ctx, r, skills.source, DefaultConfig())
			}, func(t *testing.T, call agentCall) string {
				switch call.Role {
				case "intake":
					v, files := intakeFiles()
					call.reply(t, v, files)
				case "facts":
					call.reply(t, factsFor(call), nil)
				case "fact-check":
					call.reply(t, checkFor(t, call, func(string) string { return "supported" }), nil)
				case "audit":
					call.reply(t, Audit{Round: call.citable("round under audit"), Findings: []Finding{}, Gaps: []Gap{}}, nil)
				case "steward":
					call.reply(t, stewardVerdict(call, "pass"), nil)
				case "verify-pro", "verify-con", "verify-cross":
					call.reply(t, verdictFor(call, nil), nil)
				case "investigator":
					inv := investigatorCall{agentCall: call, round: call.Task.Round}
					inv.round0(t, func(v *Round) {
						if call.Task.Round == 2 {
							v.Status, v.FactsUpdate, v.Identity = "candidate", []Fact{}, nil
							v.DeployedBuilds, v.Candidate = deployedBuild(), codeClaim("b1", nil)
						}
					})
				case "report":
					writeReport(t, call, nil, true)
				}
				return ""
			})
			if res.Report.Outcome != engine.Succeeded {
				t.Fatalf("outcome = %s: %v", res.Report.Outcome, res.Report.Failure)
			}
			if final := res.Report.Final; final == nil || final.Output != "report" || !strings.HasSuffix(final.ArtifactPath, "triage-report.md") {
				t.Fatalf("final = %+v", res.Report.Final)
			}
			if got := strings.Join(res.Roles, " "); !strings.HasSuffix(got, " steward report") || !strings.Contains(got, "verify-pro") {
				t.Errorf("roles = %s", got)
			}
			// Every role runs on the model its configuration names, or on
			// that model's map entry at the configured thinking.
			seen := map[string]bool{}
			for _, s := range res.Report.Snapshot.Sessions {
				model, ok := want[s.Role.Name]
				if tc.models != nil {
					model.Provider, model.ID = "provider-b", "mapped/"+model.ID
				}
				if !ok || s.Role.Model != model {
					t.Errorf("session %s runs %+v, want %+v", s.Role.Name, s.Role.Model, model)
				}
				seen[s.Role.Name] = true
			}
			if len(seen) != len(want) {
				t.Errorf("roles run = %v, want all of %v", seen, want)
			}
		})
	}
}

func TestExecuteNeedsTheSkillsDir(t *testing.T) {
	res := runHarness(t, "CASE-17", func(ctx context.Context, r *engine.Run, _ engine.Input) (engine.Result, error) {
		return execute(ctx, r, "", DefaultConfig())
	}, func(t *testing.T, call agentCall) string {
		t.Errorf("dispatched %s without skills", call.Role)
		return ""
	})
	if res.Report.Outcome != engine.Failed || !strings.Contains(res.Report.Failure.Error(), SkillsDirEnv) {
		t.Fatalf("outcome = %s failure = %v", res.Report.Outcome, res.Report.Failure)
	}
}

func TestDefinition(t *testing.T) {
	d := Definition("/skills")
	if d.Name != "jira-triage" || d.Policy.MaxLiveSessions < len(verifierRoles)+1 {
		t.Fatalf("definition = %+v", d)
	}
	c := DefaultConfig()
	if err := c.Policy.checkRun(RunPolicy()); err != nil {
		t.Fatal(err)
	}
	// The run budget covers every round at its worst case; the rounds' own
	// checks end them before the engine would refuse a Step.
	sessions, attempts := roundCost(c.Policy)
	if p := RunPolicy(); c.Policy.MaxRounds*sessions > p.MaxTotalSessions || c.Policy.MaxRounds*attempts > p.MaxTotalAttempts {
		t.Errorf("run policy %d sessions %d attempts is below %d rounds of %d and %d", p.MaxTotalSessions, p.MaxTotalAttempts, c.Policy.MaxRounds, sessions, attempts)
	}
}
