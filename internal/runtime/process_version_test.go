package runtime

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestSupportedPiVersion(t *testing.T) {
	for _, tc := range []struct {
		version string
		want    bool
	}{
		{"0.84.3", true},
		{"1.7.0", true},
		{"0.84.2", false},
		{"1.7.1", false},
		{"1.7.0-beta.1", false},
		{"v1.7.0", false},
		{"", false},
	} {
		if got := IsSupportedPiVersion(tc.version); got != tc.want {
			t.Errorf("IsSupportedPiVersion(%q) = %v, want %v", tc.version, got, tc.want)
		}
	}
}

func TestProbeVersionUsesConfiguredExecutable(t *testing.T) {
	dir := t.TempDir()
	script := filepath.Join(dir, "fakepi")
	if err := os.WriteFile(script, []byte("#!/bin/sh\necho 1.7.0\n"), 0700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	got, err := ProbeVersion(ctx, Options{Executable: script, BridgeDir: dir})
	if err != nil || got != "1.7.0" {
		t.Fatalf("ProbeVersion = %q, %v", got, err)
	}
	if _, err := ProbeVersion(ctx, Options{Executable: filepath.Join(dir, "missing"), BridgeDir: dir}); err == nil {
		t.Fatal("a missing executable must be an error")
	}
}

// The start path must accept exactly the supported releases and reject lookalikes before any persistent child is spawned.
func TestStartVersionTable(t *testing.T) {
	for _, tc := range []struct {
		mode string
		ok   bool
	}{
		{"version-0.84.3", true},
		{"version-1.7.0", true},
		{"version-v1.7.0", false},
		{"version-1.7.1", false},
		{"version-1.7.0 (build 4)", false},
		{"version-1.7.0-beta.1", false},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			f, e := newFixture(t, tc.mode, nil)
			if tc.ok {
				if e != nil {
					t.Fatalf("supported version rejected: %v", e)
				}
				return
			}
			_ = requireCode(t, e, UnsupportedPiVersion)
			if f.pid != 0 {
				t.Fatal("unsupported version started a persistent child")
			}
		})
	}
}
