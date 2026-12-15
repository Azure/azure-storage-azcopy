package cmd

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/Azure/azure-storage-azcopy/v10/common"
)

// SelectionFilter is an opt-in host policy. Native CLI filter semantics are unchanged.
// The matcher must be immutable and safe for concurrent calls.
type SelectionFilter struct {
	match       func(string) bool
	prefix      string
	countSource bool
	counters    *selectionCounters
}

type selectionCounters struct {
	selected    atomic.Uint64
	notSelected atomic.Uint64
	failed      atomic.Bool
}

func NewSelectionFilter(match func(string) bool) (*SelectionFilter, error) {
	if match == nil {
		return nil, errors.New("selection requires a compiled path matcher")
	}
	return &SelectionFilter{match: match, counters: &selectionCounters{}}, nil
}

func (f *SelectionFilter) DoesSupportThisOS() (string, bool) { return "", true }
func (f *SelectionFilter) AppliesOnlyToFiles() bool          { return false }

func (f *SelectionFilter) DoesPass(object StoredObject) bool {
	if object.entityType == common.EEntityType.Folder() {
		return true // Keep parents traversable, independently of property transfers.
	}
	name := object.relativePath
	if name == "" {
		name = object.name
	}
	if f.prefix != "" {
		name = f.prefix + "/" + name
	}
	selected := f.match(name)
	f.recordSourceDecision(selected)
	return selected
}

func (f *SelectionFilter) recordSourceDecision(selected bool) {
	if f.countSource {
		if selected {
			f.counters.selected.Add(1)
		} else {
			f.counters.notSelected.Add(1)
		}
	}
}

func (f *SelectionFilter) Counts() (selected, notSelected uint64) {
	return f.counters.selected.Load(), f.counters.notSelected.Load()
}

func (f *SelectionFilter) RecordEnumerationFailure() { f.counters.failed.Store(true) }

func (f *SelectionFilter) CheckEnumeration(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if f.counters.failed.Load() {
		return errors.New("filtered source enumeration was incomplete; refusing finalization and Mirror deletions")
	}
	return nil
}

// ScopeSelectionFilters changes only host selection context, never native filters.
func ScopeSelectionFilters(filters []ObjectFilter, prefix string, source bool) []ObjectFilter {
	scoped := append([]ObjectFilter(nil), filters...)
	for i, filter := range scoped {
		if selection, ok := filter.(*SelectionFilter); ok {
			local := *selection
			local.prefix = prefix
			local.countSource = source
			scoped[i] = &local
		}
	}
	return scoped
}

func hasSelectionFilter(filters []ObjectFilter) bool {
	for _, filter := range filters {
		if _, ok := filter.(*SelectionFilter); ok {
			return true
		}
	}
	return false
}

// SelectionSource emits properties only for real ancestors of selected source files.
// The plan's folder-property policy controls whether the source root is transferred.
type SelectionSource struct {
	root       string
	rootIsDir  bool
	mu         sync.Mutex
	emitted    map[string]bool
	parentSink objectProcessor
}

func NewSelectionSource(root string, parentSink func(StoredObject) error) (*SelectionSource, error) {
	if parentSink == nil {
		return nil, errors.New("selection requires an ancestor plan sink")
	}
	root = strings.TrimSuffix(root, "/*")
	root = strings.TrimSuffix(root, `\*`)
	info, err := os.Stat(root)
	if err != nil {
		return nil, fmt.Errorf("selection source: %w", err)
	}
	if !info.IsDir() {
		root = filepath.Dir(root)
	}
	return &SelectionSource{root: root, rootIsDir: info.IsDir(), emitted: make(map[string]bool), parentSink: parentSink}, nil
}

// PrepareRoot preserves the directory root once something in its scope is selected.
func (s *SelectionSource) PrepareRoot(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.prepareRoot(ctx)
}

func (s *SelectionSource) prepareRoot(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !s.rootIsDir || s.emitted[""] {
		return nil
	}
	info, err := os.Stat(s.root)
	if err != nil {
		return fmt.Errorf("read selected source root: %w", err)
	}
	if !info.IsDir() {
		return errors.New("selected source root is no longer a directory")
	}
	object := newStoredObject(nil, "", "", common.EEntityType.Folder(),
		info.ModTime(), 0, noContentProps, noBlobProps, noMetadata, "")
	if err := s.parentSink(object); err != nil {
		return fmt.Errorf("schedule selected source root: %w", err)
	}
	s.emitted[""] = true
	return nil
}

func (s *SelectionSource) PrepareAncestors(ctx context.Context, relativePath string) error {
	if relativePath == "" {
		return ctx.Err()
	}
	if strings.HasPrefix(relativePath, "/") || path.Clean(relativePath) != relativePath ||
		relativePath == ".." || strings.HasPrefix(relativePath, "../") {
		return fmt.Errorf("invalid source-relative selection path %q", relativePath)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.prepareRoot(ctx); err != nil {
		return err
	}
	parent := path.Dir(relativePath)
	var pending []string
	for parent != "." && parent != "" {
		if s.emitted[parent] {
			break
		}
		pending = append(pending, parent)
		parent = path.Dir(parent)
	}
	for i := len(pending) - 1; i >= 0; i-- {
		if err := ctx.Err(); err != nil {
			return err
		}
		name := pending[i]
		full := filepath.Join(s.root, filepath.FromSlash(name))
		info, err := os.Lstat(full)
		if err != nil {
			return fmt.Errorf("read selected ancestor %q: %w", name, err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			s.emitted[name] = true // Do not turn a source symlink into directory properties.
			continue
		}
		if !info.IsDir() {
			return fmt.Errorf("selected ancestor %q is not a directory", name)
		}
		object := newStoredObject(nil, info.Name(), name, common.EEntityType.Folder(),
			info.ModTime(), 0, noContentProps, noBlobProps, noMetadata, "")
		if err := s.parentSink(object); err != nil {
			return fmt.Errorf("schedule selected ancestor %q: %w", name, err)
		}
		s.emitted[name] = true
	}
	return nil
}

// WrapCopyProcessor serializes ancestor and file dispatch into the existing plan sink.
func (s *SelectionSource) WrapCopyProcessor(ctx context.Context, processor func(StoredObject) error) func(StoredObject) error {
	var dispatch sync.Mutex
	return func(object StoredObject) error {
		if object.entityType == common.EEntityType.Folder() {
			return nil
		}
		dispatch.Lock()
		defer dispatch.Unlock()
		if err := s.PrepareAncestors(ctx, object.relativePath); err != nil {
			return err
		}
		return processor(object)
	}
}
