// Copyright © Microsoft <wastore@microsoft.com>

package cmd

import "github.com/Azure/azure-storage-azcopy/v10/common/featureflags"

// exampleTransferStrategy illustrates the "Branch by Abstraction" pattern recommended for
// trunk-based feature flags: keep the flag check isolated to a single factory/decision point
// rather than scattering `if flags.IsEnabled(...)` across business logic.
type exampleTransferStrategy interface {
	Name() string
}

type legacyExampleStrategy struct{}

func (legacyExampleStrategy) Name() string { return "legacy" }

type fastPathExampleStrategy struct{}

func (fastPathExampleStrategy) Name() string { return "v2-fast-path" }

// selectExampleStrategy picks the legacy or v2 implementation once at job setup based on the
// resolved per-job feature flags snapshot.
func selectExampleStrategy(flags *featureflags.Resolver) exampleTransferStrategy {
	if flags.IsEnabled(featureflags.ExampleFastPathCheck) {
		return fastPathExampleStrategy{}
	}
	return legacyExampleStrategy{}
}

// FeatureFlags returns the resolved per-job feature flags snapshot for this cooked sync job.
func (cooked *cookedSyncCmdArgs) FeatureFlags() *featureflags.Resolver {
	return cooked.featureFlags
}
