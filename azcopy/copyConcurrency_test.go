package azcopy

import (
	"testing"

	"github.com/Azure/azure-storage-azcopy/v10/common"
)

func TestShouldAutoTuneForAzureFiles(t *testing.T) {
	scenarios := []struct {
		name     string
		fromTo   common.FromTo
		envValue string
		expected bool
	}{
		{"File source, env unset", common.EFromTo.FileFile(), "", true},
		{"File destination, env unset", common.EFromTo.LocalFile(), "", true},
		{"File source to local, env unset", common.EFromTo.FileLocal(), "", true},
		{"No Azure Files, env unset", common.EFromTo.LocalBlob(), "", false},
		// Regression test for https://github.com/Azure/azure-storage-azcopy/issues/3446:
		// a user-specified value must win even when the source is Azure Files.
		{"File to File, env set", common.EFromTo.FileFile(), "2000", false},
		{"File source to Blob, env set", common.EFromTo.FileBlob(), "2000", false},
		{"File destination, env set", common.EFromTo.LocalFile(), "2000", false},
		{"No Azure Files, env set", common.EFromTo.BlobBlob(), "2000", false},
	}

	for _, s := range scenarios {
		t.Run(s.name, func(t *testing.T) {
			if got := shouldAutoTuneForAzureFiles(s.fromTo, s.envValue); got != s.expected {
				t.Errorf("shouldAutoTuneForAzureFiles(%v, %q) = %v, want %v", s.fromTo, s.envValue, got, s.expected)
			}
		})
	}
}
