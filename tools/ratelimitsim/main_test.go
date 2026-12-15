// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package main

import (
	"reflect"
	"testing"
	"time"

	"github.com/Azure/azure-storage-azcopy/v10/internal/ratelimitsim"
)

func TestParseBlobSets(t *testing.T) {
	tests := []struct {
		name     string
		value    string
		defaultB int64
		want     []ratelimitsim.BlobSet
		wantErr  bool
	}{
		{
			name:     "single group",
			value:    "600",
			defaultB: 1024,
			want:     []ratelimitsim.BlobSet{{Count: 600, Size: 1024}},
		},
		{
			name:  "mixed groups",
			value: "2400x1KiB,600x8MiB",
			want: []ratelimitsim.BlobSet{
				{Count: 2400, Size: 1 << 10},
				{Count: 600, Size: 8 << 20},
			},
		},
		{name: "bad group", value: "2x1MiB,bad", wantErr: true},
		{name: "negative count", value: "-1", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseBlobSets(tt.value, tt.defaultB)
			if (err != nil) != tt.wantErr {
				t.Fatalf("parseBlobSets error=%v, wantErr=%v", err, tt.wantErr)
			}
			if err == nil && !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("parseBlobSets=%+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestParseByteSize(t *testing.T) {
	tests := []struct {
		value string
		want  int64
	}{
		{"1024", 1024},
		{"1KiB", 1 << 10},
		{"64MiB", 64 << 20},
		{"1GB", 1_000_000_000},
	}
	for _, tt := range tests {
		t.Run(tt.value, func(t *testing.T) {
			got, err := parseByteSize(tt.value)
			if err != nil {
				t.Fatalf("parseByteSize: %v", err)
			}
			if got != tt.want {
				t.Fatalf("parseByteSize=%d, want %d", got, tt.want)
			}
		})
	}
	if _, err := parseByteSize("9223372036854775807GiB"); err == nil {
		t.Fatal("overflowing byte size was accepted")
	}
}

func TestRuleFlagParsesByteThrottleAndWindow(t *testing.T) {
	tests := []struct {
		name  string
		kind  ratelimitsim.RuleKind
		value string
		want  ratelimitsim.Rule
	}{
		{
			name:  "ops",
			kind:  ratelimitsim.RuleOps,
			value: "simsrc.blob.test=18@10s-60s",
			want: ratelimitsim.Rule{
				Host: "simsrc.blob.test", Kind: ratelimitsim.RuleOps, Ops: 18,
				Status: 503, Code: "ServerBusy",
				Message: "Operations per second is over the account limit.",
				From:    10 * time.Second, Until: 60 * time.Second,
			},
		},
		{
			name:  "ingress",
			kind:  ratelimitsim.RuleIngress,
			value: "simdst.blob.test=64MiB",
			want:  ratelimitsim.IngressThrottle("simdst.blob.test", 64<<20),
		},
		{
			name:  "egress",
			kind:  ratelimitsim.RuleEgress,
			value: "simsrc.blob.test=32MiB@10s-60s",
			want: ratelimitsim.Rule{
				Host: "simsrc.blob.test", Kind: ratelimitsim.RuleEgress, BytesPerSecond: 32 << 20,
				Status: 503, Code: "ServerBusy", Message: "Egress is over the account limit.",
				From: 10 * time.Second, Until: 60 * time.Second,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got []ratelimitsim.Rule
			flag := ruleFlag{kind: tt.kind, rules: &got}
			if err := flag.Set(tt.value); err != nil {
				t.Fatalf("Set: %v", err)
			}
			if len(got) != 1 || !reflect.DeepEqual(got[0], tt.want) {
				t.Fatalf("parsed rules=%+v, want %+v", got, tt.want)
			}
		})
	}
}
