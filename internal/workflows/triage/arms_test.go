package triage

import (
	"context"
	"strings"
	"testing"

	"pi-workflow-controller/internal/engine"
	"pi-workflow-controller/internal/runtime"
)

// TestApplyRoleModels locks which Config fields each role name binds: the
// role names are "triage-"+TaskStep.Stage, and the two Validator fields are
// shared.
func TestApplyRoleModels(t *testing.T) {
	a, b := fireworks("arm-a", "high"), fireworks("arm-b", "low")
	pair := ArmPair{A: a, B: b}
	for _, tc := range []struct {
		name  string
		roles map[string]ArmPair
		// set binds m into the fields the roles read.
		set  func(c *Config, m runtime.ModelSpec)
		want string
	}{
		{"none", map[string]ArmPair{}, func(*Config, runtime.ModelSpec) {}, ""},
		{"intake", map[string]ArmPair{"triage-intake": pair}, func(c *Config, m runtime.ModelSpec) { c.S0.Intake = m }, ""},
		{"facts", map[string]ArmPair{"triage-facts": pair}, func(c *Config, m runtime.ModelSpec) { c.S0.Facts = m }, ""},
		{"fact-check and audit", map[string]ArmPair{"triage-fact-check": pair, "triage-audit": pair}, func(c *Config, m runtime.ModelSpec) { c.S0.Validator, c.Rounds.Validator = m, m }, ""},
		{"investigator", map[string]ArmPair{"triage-investigator": pair}, func(c *Config, m runtime.ModelSpec) { c.Rounds.Investigator = m }, ""},
		{"steward", map[string]ArmPair{"triage-steward": pair}, func(c *Config, m runtime.ModelSpec) { c.Rounds.Steward = m }, ""},
		{"vision", map[string]ArmPair{"triage-vision": pair}, func(c *Config, m runtime.ModelSpec) { c.Policy.Vision.Model = m }, ""},
		{"verifiers", map[string]ArmPair{"triage-verify-pro": pair, "triage-verify-con": pair, "triage-verify-cross": pair}, func(c *Config, m runtime.ModelSpec) {
			c.Policy.Verification.Pro, c.Policy.Verification.Con, c.Policy.Verification.Cross = m, m, m
		}, ""},
		{"verify-pro", map[string]ArmPair{"triage-verify-pro": pair}, func(c *Config, m runtime.ModelSpec) { c.Policy.Verification.Pro = m }, ""},
		{"report", map[string]ArmPair{"triage-report": pair}, func(c *Config, m runtime.ModelSpec) { c.Policy.Report.Model = m }, ""},
		// fact-check changes the rounds Validator, which unlisted audit reads.
		{"fact-check alone", map[string]ArmPair{"triage-fact-check": pair}, nil, "unlisted role triage-audit"},
		{"audit alone", map[string]ArmPair{"triage-audit": pair}, nil, "unlisted role triage-fact-check"},
		{"shared validator arm a differs", map[string]ArmPair{"triage-fact-check": pair, "triage-audit": {A: b, B: b}}, nil, "arm a"},
		// Arm b is checked whichever arm is picked, so random cannot roll
		// into a mismatch.
		{"shared validator arm b differs", map[string]ArmPair{"triage-fact-check": pair, "triage-audit": {A: a, B: a}}, nil, "arm b"},
		{"unknown role", map[string]ArmPair{"triage-planner": pair}, nil, `role "triage-planner" is not a jira-triage role`},
		{"stage name without prefix", map[string]ArmPair{"report": pair}, nil, "not a jira-triage role"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, arm := range []string{"a", "b"} {
				got, err := ApplyRoleModels(DefaultConfig(), tc.roles, arm)
				if tc.want != "" {
					if err == nil || !strings.Contains(err.Error(), tc.want) {
						t.Fatalf("arm %s: err = %v, want %q", arm, err, tc.want)
					}
					continue
				}
				if err != nil {
					t.Fatalf("arm %s: %v", arm, err)
				}
				want, m := DefaultConfig(), a
				if arm == "b" {
					m = b
				}
				tc.set(&want, m)
				if got != want {
					t.Fatalf("arm %s: config = %+v, want %+v", arm, got, want)
				}
			}
		})
	}
	if _, err := ApplyRoleModels(DefaultConfig(), nil, "random"); err == nil {
		t.Fatal("unrolled arm accepted")
	}
	// Every role this workflow opens has a mapping.
	c := DefaultConfig()
	if len(roleFields(&c)) != 11 {
		t.Fatalf("roles = %d", len(roleFields(&c)))
	}
}

// TestExecuteAppliedRoleModels runs the whole workflow with every role on
// arm b and checks each session runs its arm's model.
func TestExecuteAppliedRoleModels(t *testing.T) {
	roles := map[string]ArmPair{}
	c := DefaultConfig()
	for name := range roleFields(&c) {
		id := strings.TrimPrefix(name, "triage-")
		if name == "triage-fact-check" || name == "triage-audit" {
			id = "validator"
		}
		roles[name] = ArmPair{A: fireworks("a-"+id, "high"), B: fireworks("b-"+id, "low")}
	}
	applied, err := ApplyRoleModels(c, roles, "b")
	if err != nil {
		t.Fatal(err)
	}
	harnessPolicy = func(p *engine.RunPolicy) {
		runtime := p.Runtime
		*p = RunPolicy()
		p.Runtime = runtime
	}
	defer func() { harnessPolicy = nil }()
	skills := newSkillFixture(t)
	res := runHarness(t, "CASE-17 pop=pop-a", func(ctx context.Context, r *engine.Run, _ engine.Input) (engine.Result, error) {
		return execute(ctx, r, skills.source, applied)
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
	seen := map[string]bool{}
	for _, s := range res.Report.Snapshot.Sessions {
		if p, ok := roles[s.Role.Name]; !ok || s.Role.Model != p.B {
			t.Errorf("session %s runs %+v", s.Role.Name, s.Role.Model)
		}
		seen[s.Role.Name] = true
	}
	// Vision runs only on screenshots, which this ticket has none of.
	if len(seen) != len(roles)-1 || seen["triage-vision"] {
		t.Errorf("roles run = %v", seen)
	}
}

func TestDefinitionWithConfig(t *testing.T) {
	d := DefinitionWithConfig("/skills", DefaultConfig())
	if d.Name != Name || d.Name != Definition("/skills").Name || d.Policy != RunPolicy() || d.Execute == nil {
		t.Fatalf("definition = %+v", d)
	}
}
