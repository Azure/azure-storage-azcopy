// Copyright © Microsoft <wastore@microsoft.com>

package cmd

import (
	"testing"

	"github.com/Azure/azure-storage-azcopy/v10/common/buildmode"
	"github.com/Azure/azure-storage-azcopy/v10/common/featureflags"
	"github.com/stretchr/testify/assert"
)

func TestSelectExampleStrategy_BothFlagStates(t *testing.T) {
	t.Run("flag_off_uses_legacy", func(t *testing.T) {
		flags := featureflags.Resolve(nil)
		assert.Equal(t, "legacy", selectExampleStrategy(flags).Name())
	})

	t.Run("flag_on_via_mover_override", func(t *testing.T) {
		flags := featureflags.Resolve(featureflags.Overrides{
			featureflags.ExampleFastPathCheck: true,
		})
		expected := "legacy"
		if buildmode.IsMover {
			expected = "v2-fast-path"
		}
		assert.Equal(t, expected, selectExampleStrategy(flags).Name())
	})

	t.Run("flag_on_via_env_for_testing", func(t *testing.T) {
		t.Setenv("MOVER_FF_EXAMPLE_FAST_PATH_CHECK", "true")
		flags := featureflags.Resolve(nil)
		expected := "legacy"
		if buildmode.IsMover {
			expected = "v2-fast-path"
		}
		assert.Equal(t, expected, selectExampleStrategy(flags).Name())
	})

	t.Run("flag_off_override_beats_enable_all", func(t *testing.T) {
		t.Setenv(featureflags.EnableAllEnvVar, "true")
		flags := featureflags.Resolve(featureflags.Overrides{
			featureflags.ExampleFastPathCheck: false,
		})
		assert.Equal(t, "legacy", selectExampleStrategy(flags).Name())
	})
}
