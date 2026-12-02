// Copyright © Microsoft <wastore@microsoft.com>

package featureflags

import (
	"strings"
	"testing"

	"github.com/Azure/azure-storage-azcopy/v10/common/buildmode"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRegistryHygiene(t *testing.T) {
	specs := AllSpecs()
	require.NotEmpty(t, specs)

	seenNames := make(map[Name]bool, len(specs))
	seenEnvVars := make(map[string]bool, len(specs))
	for _, spec := range specs {
		assert.NotEmpty(t, spec.Name, "flag must have a name")
		assert.False(t, seenNames[spec.Name], "duplicate flag name: %s", spec.Name)
		seenNames[spec.Name] = true

		assert.True(t, strings.HasPrefix(spec.EnvVar, "MOVER_FF_"),
			"flag %s env var %q must use MOVER_FF_ prefix", spec.Name, spec.EnvVar)
		assert.False(t, seenEnvVars[spec.EnvVar], "duplicate env var: %s", spec.EnvVar)
		seenEnvVars[spec.EnvVar] = true

		assert.NotEmpty(t, spec.Owner, "flag %s must specify an owner", spec.Name)
		assert.NotEmpty(t, spec.TargetRelease, "flag %s must specify a target release for cleanup", spec.Name)
		assert.NotEmpty(t, spec.Description, "flag %s must specify a description", spec.Name)
	}
}

func TestResolve_DefaultAndPrecedence(t *testing.T) {
	spec, ok := Lookup(ExampleFastPathCheck)
	require.True(t, ok)

	// 1. Default state is always false (safe for production).
	t.Run("default_off", func(t *testing.T) {
		r := Resolve(nil)
		assert.False(t, r.IsEnabled(ExampleFastPathCheck))
		if buildmode.IsMover {
			assert.Equal(t, SourceDefault, r.Detail(ExampleFastPathCheck).Source)
		} else {
			assert.Equal(t, SourceDisabledNonMover, r.Detail(ExampleFastPathCheck).Source)
		}
	})

	// 2. Per-flag env var enables in mover builds only.
	t.Run("per_flag_env", func(t *testing.T) {
		t.Setenv(spec.EnvVar, "true")
		r := Resolve(nil)
		assert.Equal(t, buildmode.IsMover, r.IsEnabled(ExampleFastPathCheck))
		if buildmode.IsMover {
			assert.Equal(t, SourceEnv, r.Detail(ExampleFastPathCheck).Source)
		}
	})

	// 3. Blanket MOVER_FF_ENABLE_ALL=true enables in mover builds, but explicit per-flag false wins.
	t.Run("enable_all_with_explicit_disable", func(t *testing.T) {
		t.Setenv(EnableAllEnvVar, "true")
		rAll := Resolve(nil)
		assert.Equal(t, buildmode.IsMover, rAll.IsEnabled(ExampleFastPathCheck))
		if buildmode.IsMover {
			assert.Equal(t, SourceEnvAll, rAll.Detail(ExampleFastPathCheck).Source)
		}

		t.Setenv(spec.EnvVar, "false")
		rDisabled := Resolve(nil)
		assert.False(t, rDisabled.IsEnabled(ExampleFastPathCheck))
		if buildmode.IsMover {
			assert.Equal(t, SourceEnv, rDisabled.Detail(ExampleFastPathCheck).Source)
		}
	})

	// 4. Explicit per-job override beats env vars in mover builds, still false in !mover builds.
	t.Run("per_job_override_beats_env", func(t *testing.T) {
		t.Setenv(spec.EnvVar, "false")
		r := Resolve(Overrides{ExampleFastPathCheck: true})
		assert.Equal(t, buildmode.IsMover, r.IsEnabled(ExampleFastPathCheck))
		if buildmode.IsMover {
			assert.Equal(t, SourceOverride, r.Detail(ExampleFastPathCheck).Source)
		}
	})

	// 5. Unknown flags fail safe to false and Summary is deterministic.
	t.Run("unknown_flag_and_summary", func(t *testing.T) {
		r := Resolve(nil)
		assert.False(t, r.IsEnabled(Name("nonexistent_flag")))
		assert.Contains(t, r.Summary(), string(ExampleFastPathCheck))
	})
}
