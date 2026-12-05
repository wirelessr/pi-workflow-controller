// Package shadow runs, next to the session of each role a strategy names, a
// shadow Pi session on the other arm's model. The shadow receives a copy of
// the first dispatch of its session; its output stays outside the Store and
// is never a Ref. Which arm continues the workflow is fixed once per process.
package shadow

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"pi-workflow-controller/internal/runtime"
)

// StrategyEnv names the strategy file; unset, no shadow runs.
const StrategyEnv = "PWC_AB_STRATEGY"

// Pair is the two arms' models of one role.
type Pair struct{ A, B runtime.ModelSpec }

// Strategy is a loaded strategy file. Arm is "a" or "b": the file's pick, or
// for "random" the arm rolled when the file was loaded.
type Strategy struct {
	Pick, Arm           string
	Reserve, ShadowWait time.Duration
	// Roles maps a session role name to its arms. The workflow that owns the
	// names rejects unknown ones.
	Roles map[string]Pair
}

// models returns the continuing and the shadow model of pair.
func (s Strategy) models(pair Pair) (primary, shadow runtime.ModelSpec) {
	if s.Arm == "b" {
		return pair.B, pair.A
	}
	return pair.A, pair.B
}

// Load reads and validates the strategy file at path and, for pick
// "random", rolls the arm with crypto/rand. Unknown fields, a missing field
// and an incomplete model fail.
func Load(path string) (Strategy, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return Strategy{}, err
	}
	return parse(raw, roll)
}

func roll() (string, error) {
	var b [1]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	if b[0]&1 == 1 {
		return "b", nil
	}
	return "a", nil
}

func parse(raw []byte, roll func() (string, error)) (Strategy, error) {
	var file struct {
		Pick       *string `json:"pick"`
		Reserve    *string `json:"reserve"`
		ShadowWait *string `json:"shadow_wait"`
		Roles      map[string]struct {
			A *runtime.ModelSpec `json:"a"`
			B *runtime.ModelSpec `json:"b"`
		} `json:"roles"`
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&file); err != nil {
		return Strategy{}, fmt.Errorf("strategy file: %w", err)
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return Strategy{}, errors.New("strategy file: data after the JSON object")
	}
	if file.Pick == nil || file.Reserve == nil || file.ShadowWait == nil || len(file.Roles) == 0 {
		return Strategy{}, errors.New("strategy file needs pick, reserve, shadow_wait and at least one role")
	}
	s := Strategy{Pick: *file.Pick, Arm: *file.Pick, Roles: map[string]Pair{}}
	switch s.Pick {
	case "a", "b":
	case "random":
		arm, err := roll()
		if err != nil {
			return Strategy{}, fmt.Errorf("strategy pick random: %w", err)
		}
		s.Arm = arm
	default:
		return Strategy{}, fmt.Errorf("strategy pick %q is not a, b or random", s.Pick)
	}
	var err error
	if s.Reserve, err = time.ParseDuration(*file.Reserve); err != nil || s.Reserve <= 0 {
		// A zero reserve lets the shadow wait run to the attempt deadline.
		return Strategy{}, fmt.Errorf("strategy reserve %q is not a positive duration", *file.Reserve)
	}
	if s.ShadowWait, err = time.ParseDuration(*file.ShadowWait); err != nil || s.ShadowWait <= 0 {
		return Strategy{}, fmt.Errorf("strategy shadow_wait %q is not a positive duration", *file.ShadowWait)
	}
	complete := func(m *runtime.ModelSpec) bool {
		return m != nil && m.Provider != "" && m.ID != "" && m.Thinking != ""
	}
	for name, arms := range file.Roles {
		if name == "" || !complete(arms.A) || !complete(arms.B) {
			return Strategy{}, fmt.Errorf("strategy role %q needs a and b models with provider, id and thinking", name)
		}
		s.Roles[name] = Pair{A: *arms.A, B: *arms.B}
	}
	return s, nil
}
