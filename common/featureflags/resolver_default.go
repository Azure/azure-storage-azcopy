//go:build !mover
// +build !mover

// Copyright © Microsoft <wastore@microsoft.com>

package featureflags

// Resolve returns a resolver with all mover release flags disabled in non-mover builds.
// This ensures incomplete Storage Mover features are never exposed to OSS AzCopy users.
func Resolve(_ Overrides) *Resolver {
	resolutions := make(map[Name]Resolution, len(registry))
	for _, spec := range registry {
		resolutions[spec.Name] = Resolution{
			Name:    spec.Name,
			Enabled: false,
			Source:  SourceDisabledNonMover,
		}
	}
	return &Resolver{resolutions: resolutions}
}
