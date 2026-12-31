//go:build !olde2etest

package e2etest

import (
	"testing"

	"github.com/Azure/azure-storage-azcopy/v10/common"
)

func TestExplicitCredentialTypeMembers(t *testing.T) {
	if len(explicitCredentialTypeMembers) != 7 {
		t.Fatalf("expected every credential flag to be enumerated, got %d: %v", len(explicitCredentialTypeMembers), explicitCredentialTypeMembers)
	}

	if got := EExplicitCredentialType.Ignore().String(); got != "{Ignore}" {
		t.Fatalf("bad Ignore string: %s", got)
	}

	if EExplicitCredentialType.Ignore().Count() != 1 {
		t.Fatalf("Ignore must count as a single auth type")
	}

	combined := EExplicitCredentialType.With(EExplicitCredentialType.SASToken(), EExplicitCredentialType.Ignore())
	if combined.Count() != 2 {
		t.Fatalf("combined count wrong: %d", combined.Count())
	}

	if got := combined.String(); got != "{SASToken,Ignore}" {
		t.Fatalf("bad combined string: %s", got)
	}

	if got := EExplicitCredentialType.None().String(); got != "None" {
		t.Fatalf("bad None string: %s", got)
	}
}

type recordingTarget struct {
	*MockServiceResourceManager
	got GetURIOptions
}

func (r *recordingTarget) URI(opts ...GetURIOptions) string {
	r.got = FirstOrZero(opts)
	return "recorded"
}

func TestApplyTargetAuthIgnoreAppendsNoCredential(t *testing.T) {
	a := &FrameworkAsserter{t: t}

	// File does not advertise PublicAuth, so CreateAzCopyTarget would reject a real credential type
	// that the resource does not support. Ignore must bypass that check.
	rm := &recordingTarget{MockServiceResourceManager: &MockServiceResourceManager{serviceType: common.ELocation.File()}}
	target := CreateAzCopyTarget(rm, EExplicitCredentialType.Ignore(), a)

	cmd := &AzCopyCommand{Environment: &AzCopyEnvironment{}}
	if uri := cmd.applyTargetAuth(a, target); uri != "recorded" {
		t.Fatalf("unexpected uri %s", uri)
	}

	if rm.got.AzureOpts.WithSAS {
		t.Fatalf("Ignore must not append a SAS token")
	}
}
