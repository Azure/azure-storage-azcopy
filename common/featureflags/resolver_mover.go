//go:build mover
// +build mover

// Copyright © Microsoft <wastore@microsoft.com>

package featureflags

import "os"

// Resolve builds an immutable per-job flag snapshot using the following precedence
// (highest to lowest):
//  1. Explicit per-job overrides passed by Storage Mover (overrides)
//  2. Per-flag environment variable (e.g. MOVER_FF_EXAMPLE_FAST_PATH_CHECK)
//  3. Blanket testing switch (MOVER_FF_ENABLE_ALL=true)
//  4. Compiled default in the flag registry (FlagSpec.DefaultEnabled)
func Resolve(overrides Overrides) *Resolver {
	return resolveWithLookup(overrides, os.LookupEnv)
}

func resolveWithLookup(overrides Overrides, lookupEnv func(string) (string, bool)) *Resolver {
	enableAll := false
	if raw, ok := lookupEnv(EnableAllEnvVar); ok {
		if parsed, valid := parseBoolEnv(raw); valid && parsed {
			enableAll = true
		}
	}

	resolutions := make(map[Name]Resolution, len(registry))
	for _, spec := range registry {
		res := Resolution{
			Name:    spec.Name,
			Enabled: spec.DefaultEnabled,
			Source:  SourceDefault,
		}

		if enableAll {
			res.Enabled = true
			res.Source = SourceEnvAll
		}

		if spec.EnvVar != "" {
			if raw, ok := lookupEnv(spec.EnvVar); ok {
				if parsed, valid := parseBoolEnv(raw); valid {
					res.Enabled = parsed
					res.Source = SourceEnv
				}
			}
		}

		if overrides != nil {
			if v, ok := overrides[spec.Name]; ok {
				res.Enabled = v
				res.Source = SourceOverride
			}
		}

		resolutions[spec.Name] = res
	}

	return &Resolver{resolutions: resolutions}
}
