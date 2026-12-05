package shadow_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"pi-workflow-controller/internal/runtime"
	"pi-workflow-controller/internal/runtime/shadow"
)

func writeStrategy(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "strategy.json")
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

const modelA, modelB = `{"provider":"p","id":"model-a","thinking":"high"}`, `{"provider":"p","id":"model-b","thinking":"low"}`

func TestLoad(t *testing.T) {
	role := `"roles":{"worker":{"a":` + modelA + `,"b":` + modelB + `}}`
	for _, tc := range []struct {
		name, body, want string
	}{
		{"pick a", `{"pick":"a","reserve":"2m","shadow_wait":"30s",` + role + `}`, ""},
		{"pick b", `{"pick":"b","reserve":"1s","shadow_wait":"1s",` + role + `}`, ""},
		{"unknown field", `{"pick":"a","reserve":"2m","shadow_wait":"30s","extra":1,` + role + `}`, "unknown field"},
		{"unknown model field", `{"pick":"a","reserve":"2m","shadow_wait":"30s","roles":{"worker":{"a":{"provider":"p","id":"m","thinking":"high","temperature":1},"b":` + modelB + `}}}`, "unknown field"},
		{"unknown arm", `{"pick":"a","reserve":"2m","shadow_wait":"30s","roles":{"worker":{"a":` + modelA + `,"b":` + modelB + `,"c":` + modelA + `}}}`, "unknown field"},
		{"missing pick", `{"reserve":"2m","shadow_wait":"30s",` + role + `}`, "needs pick"},
		{"missing reserve", `{"pick":"a","shadow_wait":"30s",` + role + `}`, "needs pick"},
		{"missing wait", `{"pick":"a","reserve":"2m",` + role + `}`, "needs pick"},
		{"no roles", `{"pick":"a","reserve":"2m","shadow_wait":"30s","roles":{}}`, "at least one role"},
		{"bad pick", `{"pick":"hash","reserve":"2m","shadow_wait":"30s",` + role + `}`, "not a, b or random"},
		{"bad reserve", `{"pick":"a","reserve":"2","shadow_wait":"30s",` + role + `}`, "reserve"},
		{"zero reserve", `{"pick":"a","reserve":"0s","shadow_wait":"30s",` + role + `}`, `reserve "0s" is not a positive duration`},
		{"negative reserve", `{"pick":"a","reserve":"-1s","shadow_wait":"30s",` + role + `}`, "reserve"},
		{"zero wait", `{"pick":"a","reserve":"2m","shadow_wait":"0s",` + role + `}`, "shadow_wait"},
		{"missing arm", `{"pick":"a","reserve":"2m","shadow_wait":"30s","roles":{"worker":{"a":` + modelA + `}}}`, "needs a and b"},
		{"null arm", `{"pick":"a","reserve":"2m","shadow_wait":"30s","roles":{"worker":{"a":` + modelA + `,"b":null}}}`, "needs a and b"},
		{"empty thinking", `{"pick":"a","reserve":"2m","shadow_wait":"30s","roles":{"worker":{"a":` + modelA + `,"b":{"provider":"p","id":"m","thinking":""}}}}`, "needs a and b"},
		{"trailing data", `{"pick":"a","reserve":"2m","shadow_wait":"30s",` + role + `} {}`, "after the JSON object"},
		{"not JSON", `pick=a`, "strategy file"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := shadow.Load(writeStrategy(t, tc.body))
			if tc.want != "" {
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("err = %v, want %q", err, tc.want)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			want := shadow.Pair{A: runtime.ModelSpec{Provider: "p", ID: "model-a", Thinking: "high"}, B: runtime.ModelSpec{Provider: "p", ID: "model-b", Thinking: "low"}}
			if s.Arm != s.Pick || len(s.Roles) != 1 || s.Roles["worker"] != want || s.ShadowWait <= 0 || s.Reserve <= 0 {
				t.Fatalf("strategy = %+v", s)
			}
		})
	}
	if _, err := shadow.Load(filepath.Join(t.TempDir(), "missing.json")); err == nil {
		t.Fatal("missing strategy file loaded")
	}
}

// Random rolls once per load, so loads see both arms; the chance that 64
// loads all roll the same arm is 2^-63.
func TestLoadRandomRollsBothArms(t *testing.T) {
	path := writeStrategy(t, `{"pick":"random","reserve":"1m","shadow_wait":"1m","roles":{"worker":{"a":`+modelA+`,"b":`+modelB+`}}}`)
	seen := map[string]bool{}
	for range 64 {
		s, err := shadow.Load(path)
		if err != nil {
			t.Fatal(err)
		}
		if s.Pick != "random" || (s.Arm != "a" && s.Arm != "b") || s.Reserve != time.Minute {
			t.Fatalf("strategy = %+v", s)
		}
		seen[s.Arm] = true
	}
	if !seen["a"] || !seen["b"] {
		t.Fatalf("arms rolled = %v", seen)
	}
}
