package engine

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"pi-workflow-controller/internal/runtime"
)

// ModelMap is a deployment-side translation of declared models, applied when
// a session opens. A key is "provider/id" of a declared model, split at its
// first "/", so a provider never contains "/" and an id may. A value names
// the provider and id to start; the declared thinking level is always kept.
type ModelMap map[string]runtime.ModelSpec

// LoadModelMap reads a model map file: one JSON object from "provider/id"
// to {"provider", "id"}, nothing else.
func LoadModelMap(path string) (ModelMap, error) {
	if !filepath.IsAbs(path) {
		return nil, fmt.Errorf("model map path %q is not absolute", path)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	// A dedicated value type: runtime.ModelSpec has no JSON tags and would
	// accept a thinking field.
	var file map[string]struct {
		Provider string `json:"provider"`
		ID       string `json:"id"`
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&file); err != nil {
		return nil, fmt.Errorf("model map file: %w", err)
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("model map file: data after the JSON object")
	}
	if len(file) == 0 {
		return nil, errors.New("model map file lists no model")
	}
	m := ModelMap{}
	for key, value := range file {
		if provider, id, ok := strings.Cut(key, "/"); !ok || provider == "" || id == "" {
			return nil, fmt.Errorf("model map key %q is not provider/id", key)
		}
		if value.Provider == "" || value.ID == "" {
			return nil, fmt.Errorf("model map entry %q needs provider and id", key)
		}
		m[key] = runtime.ModelSpec{Provider: value.Provider, ID: value.ID}
	}
	return m, nil
}

// ResolveModel returns the model a session of the declared spec starts. With
// no map it is the spec itself; with a map, a declared model the map does not
// list fails closed.
func (r *Run) ResolveModel(spec runtime.ModelSpec) (runtime.ModelSpec, error) {
	if r.modelMap == nil {
		return spec, nil
	}
	mapped, ok := r.modelMap[spec.Provider+"/"+spec.ID]
	if !ok || strings.Contains(spec.Provider, "/") {
		return runtime.ModelSpec{}, newFailure(InvalidDefinition, "ResolveModel", fmt.Sprintf("model map lists no model %s/%s", spec.Provider, spec.ID))
	}
	mapped.Thinking = spec.Thinking
	return mapped, nil
}
