package cmd

import (
	"fmt"
	"time"

	"github.com/Azure/azure-storage-azcopy/v10/common"
)

// LastModifiedTimeFilter selects source files without pruning directories.
// A nil filter preserves unfiltered behavior.
type LastModifiedTimeFilter struct {
	includeAfter  *time.Time
	includeBefore *time.Time
}

// ParseLastModifiedTimeFilter requires explicit time zones and inclusive bounds.
func ParseLastModifiedTimeFilter(includeAfter, includeBefore string) (*LastModifiedTimeFilter, error) {
	if includeAfter == "" && includeBefore == "" {
		return nil, nil
	}

	parse := func(name, value string) (*time.Time, error) {
		if value == "" {
			return nil, nil
		}
		parsed, err := time.Parse(time.RFC3339Nano, value)
		if err != nil {
			return nil, fmt.Errorf("%s must be an RFC3339 timestamp with an explicit time zone: %w", name, err)
		}
		if parsed.IsZero() {
			return nil, fmt.Errorf("%s must not be the zero timestamp", name)
		}
		parsed = parsed.UTC()
		return &parsed, nil
	}

	after, err := parse("includeAfter", includeAfter)
	if err != nil {
		return nil, err
	}
	before, err := parse("includeBefore", includeBefore)
	if err != nil {
		return nil, err
	}
	if after != nil && before != nil && after.After(*before) {
		return nil, fmt.Errorf("includeAfter must be on or before includeBefore")
	}
	return &LastModifiedTimeFilter{includeAfter: after, includeBefore: before}, nil
}

// Matches evaluates source LMT, never creation/change time or destination LMT.
func (f *LastModifiedTimeFilter) Matches(object StoredObject) (bool, error) {
	if f == nil || object.entityType == common.EEntityType.Folder() || object.entityType == common.EEntityType.Other() {
		return true, nil
	}
	if object.lastModifiedTime.IsZero() {
		return false, fmt.Errorf("last-modified-time filtering requires source LMT for %q", object.relativePath)
	}
	if f.includeAfter != nil && !(&IncludeAfterDateFilter{Threshold: *f.includeAfter}).DoesPass(object) {
		return false, nil
	}
	if f.includeBefore != nil && !(&IncludeBeforeDateFilter{Threshold: *f.includeBefore}).DoesPass(object) {
		return false, nil
	}
	return true, nil
}
