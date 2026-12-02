// Copyright © Microsoft <wastore@microsoft.com>
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in
// all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
// THE SOFTWARE.

// Package featureflags provides a central registry and per-job resolver for short-lived
// Storage Mover release toggles.
//
// Lifecycle for a release toggle:
//  1. Register the flag here with DefaultEnabled: false, an Owner, and a TargetRelease.
//  2. Merge small, incremental PRs into mover/c2c-stage behind resolver.IsEnabled(Flag).
//  3. Enable during testing via MOVER_FF_<NAME>=true, MOVER_FF_ENABLE_ALL=true, or Mover
//     per-job Overrides (sourced from featureConfig.json or env).
//  4. Before release, flip DefaultEnabled to true (or enable via featureConfig.json).
//  5. After release stabilization, delete the flag entry and the legacy code path.
//
// In non-mover (!mover) OSS AzCopy builds, every flag unconditionally resolves to false so
// in-progress Storage Mover work is never exposed to public AzCopy CLI users.
package featureflags

import (
	"fmt"
	"sort"
	"strings"
)

// Name uniquely identifies a release feature flag.
type Name string

// Source records which configuration layer determined a flag's effective value.
type Source string

const (
	SourceDefault          Source = "default"
	SourceEnv              Source = "env"
	SourceEnvAll           Source = "env_all"
	SourceOverride         Source = "override"
	SourceDisabledNonMover Source = "disabled_non_mover"
)

// EnableAllEnvVar enables every registered release flag in mover builds unless explicitly
// overridden to false by a per-job Override or the flag's own env var.
// Intended for CI release-candidate test matrices and pre-release integration testing.
const EnableAllEnvVar = "MOVER_FF_ENABLE_ALL"

// FlagSpec defines the metadata and compiled default for a release feature flag.
type FlagSpec struct {
	Name           Name
	EnvVar         string
	Owner          string
	TargetRelease  string
	DefaultEnabled bool
	Description    string
}

// Overrides carries per-job flag overrides passed from Storage Mover into AzCopy.
// Passing overrides explicitly avoids mutating process-global environment variables and
// remains safe across concurrent jobs and parallel tests.
type Overrides map[Name]bool

// Resolution records the resolved state and provenance of a single flag.
type Resolution struct {
	Name    Name
	Enabled bool
	Source  Source
}

const (
	// ExampleFastPathCheck is a dummy release flag used to demonstrate trunk-based
	// feature-flag gating across AzCopy and Storage Mover.
	ExampleFastPathCheck Name = "example_fast_path_check"
)

// registry is the single source of truth for all active release toggles.
var registry = []FlagSpec{
	{
		Name:           ExampleFastPathCheck,
		EnvVar:         "MOVER_FF_EXAMPLE_FAST_PATH_CHECK",
		Owner:          "storage-mover-c2c",
		TargetRelease:  "2027-01",
		DefaultEnabled: false,
		Description:    "Dummy showcase flag demonstrating per-job release toggling between legacy and v2 strategy paths.",
	},
}

var registryByName = func() map[Name]FlagSpec {
	m := make(map[Name]FlagSpec, len(registry))
	for _, spec := range registry {
		m[spec.Name] = spec
	}
	return m
}()

// AllSpecs returns a copy of all registered flag specifications.
func AllSpecs() []FlagSpec {
	out := make([]FlagSpec, len(registry))
	copy(out, registry)
	return out
}

// Lookup returns the FlagSpec for name if registered.
func Lookup(name Name) (FlagSpec, bool) {
	spec, ok := registryByName[name]
	return spec, ok
}

// Resolver holds an immutable per-job snapshot of all resolved feature flags.
type Resolver struct {
	resolutions map[Name]Resolution
}

// IsEnabled returns whether the given flag is enabled in this resolved snapshot.
// Unknown flags always return false (fail-safe).
func (r *Resolver) IsEnabled(name Name) bool {
	if r == nil {
		return false
	}
	return r.resolutions[name].Enabled
}

// Detail returns the full resolution (value + provenance) for the given flag.
func (r *Resolver) Detail(name Name) Resolution {
	if r == nil {
		return Resolution{Name: name, Enabled: false, Source: SourceDefault}
	}
	if res, ok := r.resolutions[name]; ok {
		return res
	}
	return Resolution{Name: name, Enabled: false, Source: SourceDefault}
}

// Summary formats all resolved flags as a deterministic, PII-free single-line string
// suitable for logging once at job startup.
func (r *Resolver) Summary() string {
	if r == nil || len(r.resolutions) == 0 {
		return "feature_flags=[]"
	}
	names := make([]string, 0, len(r.resolutions))
	for n := range r.resolutions {
		names = append(names, string(n))
	}
	sort.Strings(names)

	parts := make([]string, 0, len(names))
	for _, n := range names {
		res := r.resolutions[Name(n)]
		parts = append(parts, fmt.Sprintf("%s=%t(%s)", res.Name, res.Enabled, res.Source))
	}
	return "feature_flags=[" + strings.Join(parts, ", ") + "]"
}

func parseBoolEnv(raw string) (val bool, valid bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "1", "true", "yes", "on":
		return true, true
	case "0", "false", "no", "off":
		return false, true
	default:
		return false, false
	}
}
