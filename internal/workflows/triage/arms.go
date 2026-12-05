package triage

import (
	"fmt"
	"maps"
	"slices"

	"pi-workflow-controller/internal/runtime"
)

// ArmPair is one role's model on arm a and on arm b.
type ArmPair struct{ A, B runtime.ModelSpec }

// roleFields lists, for every session role this workflow opens ("triage-"
// + TaskStep.Stage), every Config field the role's sessions read. The two
// Validator fields are shared: fact-check reads both, audit the rounds one.
func roleFields(c *Config) map[string][]*runtime.ModelSpec {
	return map[string][]*runtime.ModelSpec{
		"triage-intake":       {&c.S0.Intake},
		"triage-facts":        {&c.S0.Facts},
		"triage-fact-check":   {&c.S0.Validator, &c.Rounds.Validator},
		"triage-audit":        {&c.Rounds.Validator},
		"triage-investigator": {&c.Rounds.Investigator},
		"triage-steward":      {&c.Rounds.Steward},
		"triage-vision":       {&c.Policy.Vision.Model},
		"triage-verify-pro":   {&c.Policy.Verification.Pro},
		"triage-verify-con":   {&c.Policy.Verification.Con},
		"triage-verify-cross": {&c.Policy.Verification.Cross},
		"triage-report":       {&c.Policy.Report.Model},
	}
}

// ApplyRoleModels returns c with each role in roles bound to its arm's
// model, arm being "a" or "b". It checks both arms, so the arm a strategy
// rolls never decides whether it is valid: after applying an arm, every
// field a listed role reads holds that arm's model and every field an
// unlisted role reads is unchanged. Roles sharing a field, such as
// fact-check and audit, must therefore be listed together with the same
// models. An unknown role name fails.
func ApplyRoleModels(c Config, roles map[string]ArmPair, arm string) (Config, error) {
	if arm != "a" && arm != "b" {
		return Config{}, fmt.Errorf("arm %q is not a or b", arm)
	}
	known := roleFields(&c)
	names := make([]string, 0, len(roles))
	for name := range roles {
		if _, ok := known[name]; !ok {
			return Config{}, fmt.Errorf("role %q is not a %s role", name, Name)
		}
		names = append(names, name)
	}
	slices.Sort(names)
	model := func(p ArmPair, arm string) runtime.ModelSpec {
		if arm == "b" {
			return p.B
		}
		return p.A
	}
	var chosen Config
	for _, a := range []string{"a", "b"} {
		applied := c
		fields := roleFields(&applied)
		for _, name := range names {
			for _, f := range fields[name] {
				*f = model(roles[name], a)
			}
		}
		for _, name := range slices.Sorted(maps.Keys(known)) {
			for i, f := range fields[name] {
				want, listed := *known[name][i], false
				if p, ok := roles[name]; ok {
					want, listed = model(p, a), true
				}
				if *f != want {
					if listed {
						return Config{}, fmt.Errorf("arm %s: role %s reads %+v, not its model %+v, from a field another role shares", a, name, *f, want)
					}
					return Config{}, fmt.Errorf("arm %s: unlisted role %s would run %+v instead of %+v, through a field a listed role shares", a, name, *f, want)
				}
			}
		}
		if a == arm {
			chosen = applied
		}
	}
	return chosen, nil
}
