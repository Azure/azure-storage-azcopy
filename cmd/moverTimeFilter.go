package cmd

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/azure-storage-azcopy/v10/common"
)

// LastModifiedTimeFilter selects source files without pruning directories.
// A nil filter preserves unfiltered behavior.
type LastModifiedTimeFilter struct {
	includeAfter  *time.Time
	includeBefore *time.Time
}

type SourceSelectionStats struct {
	SelectedFiles     uint64
	ExcludedByPattern uint64
	ExcludedByTime    uint64
	MissingLMT        uint64
}

// SourceSelection is scoped to one enumeration, including all of its directory traversers.
// Pattern and time decisions precede comparison and selection reporting.
type SourceSelection struct {
	filter            *LastModifiedTimeFilter
	root              string
	selectedFiles     atomic.Uint64
	excludedByPattern atomic.Uint64
	excludedByTime    atomic.Uint64
	missingLMT        atomic.Uint64
	mu                sync.Mutex
	failure           error
}

func (s *SourceSelection) recordFailure(err error) {
	if s == nil || err == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failure == nil {
		s.failure = err
	}
}

func (s *SourceSelection) CheckEnumeration(ctx context.Context) error {
	if s == nil {
		return ctx.Err()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return errors.Join(s.failure, ctx.Err())
}

func NewSourceSelection(filter *LastModifiedTimeFilter, root string) *SourceSelection {
	if filter == nil {
		return nil
	}
	return &SourceSelection{filter: filter, root: root}
}

func (s *SourceSelection) Stats() SourceSelectionStats {
	if s == nil {
		return SourceSelectionStats{}
	}
	return SourceSelectionStats{
		SelectedFiles: s.selectedFiles.Load(), ExcludedByPattern: s.excludedByPattern.Load(),
		ExcludedByTime: s.excludedByTime.Load(), MissingLMT: s.missingLMT.Load(),
	}
}

func (s *SourceSelection) wrap(ctx context.Context, resource common.ResourceString, inner ResourceTraverser) (ResourceTraverser, error) {
	prefix, err := filepath.Rel(s.root, resource.ValueLocal())
	if err != nil || prefix == ".." || strings.HasPrefix(prefix, ".."+string(filepath.Separator)) {
		return nil, fmt.Errorf("time-filtered traversal must remain within its source root")
	}
	if prefix == "." {
		prefix = ""
	}
	return &sourceSelectionTraverser{ResourceTraverser: inner, selection: s, ctx: ctx, prefix: filepath.ToSlash(prefix)}, nil
}

type sourceSelectionTraverser struct {
	ResourceTraverser
	selection *SourceSelection
	ctx       context.Context
	prefix    string
}

func (t *sourceSelectionTraverser) Traverse(preprocessor objectMorpher, processor objectProcessor, filters []ObjectFilter) error {
	if err := t.selection.CheckEnumeration(t.ctx); err != nil {
		return err
	}
	// Candidate paths are already job-relative here. Suppress rule-only counts;
	// record a source decision only after both pattern and time membership.
	membershipFilters := ScopeSelectionFilters(filters, "", false)
	recordDecision := func(selected bool) {
		for _, filter := range filters {
			if host, ok := filter.(*SelectionFilter); ok {
				host.recordSourceDecision(selected)
			}
		}
	}
	var mu sync.Mutex
	var firstErr error
	err := t.ResourceTraverser.Traverse(preprocessor, func(object StoredObject) error {
		// Some traversers report processor errors and continue. Retain the first
		// failure so incomplete selection can never produce a final plan part.
		mu.Lock()
		defer mu.Unlock()
		if firstErr != nil {
			return firstErr
		}
		if firstErr = t.ctx.Err(); firstErr != nil {
			return firstErr
		}
		if object.entityType == common.EEntityType.Folder() || object.entityType == common.EEntityType.Other() {
			firstErr = processor(object)
			return firstErr
		}
		candidate := object
		if t.prefix != "" {
			candidate.relativePath = strings.TrimSuffix(t.prefix+"/"+object.relativePath, "/")
		}
		if !passedFilters(membershipFilters, candidate) {
			t.selection.excludedByPattern.Add(1)
			recordDecision(false)
			return nil
		}
		matches, matchErr := t.selection.filter.Matches(candidate)
		if matchErr != nil {
			t.selection.missingLMT.Add(1)
			firstErr = matchErr
			return matchErr
		}
		if !matches {
			t.selection.excludedByTime.Add(1)
			recordDecision(false)
			return nil
		}
		t.selection.selectedFiles.Add(1)
		recordDecision(true)
		firstErr = processor(object)
		return firstErr
	}, nil)
	t.selection.recordFailure(errors.Join(err, firstErr))
	return t.selection.CheckEnumeration(t.ctx)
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
