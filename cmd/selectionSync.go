package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"sync"

	"github.com/Azure/azure-storage-azcopy/v10/common"
)

type selectionSyncState struct {
	filter  *SelectionFilter
	source  *SelectionSource
	ctx     context.Context
	mu      sync.Mutex
	deletes *os.File
	cleaner objectProcessor
}

func newSelectionSyncState(ctx context.Context, filter *SelectionFilter, root string, parentSink objectProcessor,
	cleaner objectProcessor, mirror bool) (*selectionSyncState, error) {
	source, err := NewSelectionSource(root, parentSink)
	if err != nil {
		return nil, err
	}
	state := &selectionSyncState{filter: filter, source: source, ctx: ctx, cleaner: cleaner}
	if mirror {
		state.deletes, err = os.CreateTemp("", "azcopy-selection-deletes-*")
		if err != nil {
			return nil, fmt.Errorf("create filtered Mirror deletion journal: %w", err)
		}
	}
	return state, nil
}

func (s *selectionSyncState) sourceProcessor(next objectProcessor) objectProcessor {
	return func(object StoredObject) error {
		if object.entityType != common.EEntityType.Folder() {
			if err := s.source.PrepareAncestors(s.ctx, object.relativePath); err != nil {
				return err
			}
		}
		return next(object)
	}
}

func (s *selectionSyncState) wrapComparator(indexer *objectIndexer, compare objectProcessor) objectProcessor {
	return func(object StoredObject) error {
		if object.entityType == common.EEntityType.Folder() {
			indexer.rwMutex.RLock()
			source, exists := indexer.indexMap[object.relativePath]
			indexer.rwMutex.RUnlock()
			if exists && source.entityType != common.EEntityType.Folder() {
				return fmt.Errorf("selected file %q conflicts with a destination directory", object.relativePath)
			}
			return nil
		}
		return compare(object)
	}
}

func (s *selectionSyncState) deferDeletion(object StoredObject) error {
	if object.entityType == common.EEntityType.Folder() || s.deletes == nil {
		return nil
	}
	if !s.filter.DoesPass(object) {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := json.NewEncoder(s.deletes).Encode(object.relativePath); err != nil {
		return fmt.Errorf("journal filtered Mirror deletion: %w", err)
	}
	return nil
}

func (s *selectionSyncState) flushDeletions() error {
	if err := s.filter.CheckEnumeration(s.ctx); err != nil {
		return err
	}
	if s.deletes == nil {
		return nil
	}
	if _, err := s.deletes.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("read filtered Mirror deletion journal: %w", err)
	}
	reader := json.NewDecoder(s.deletes)
	for {
		var name string
		if err := reader.Decode(&name); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return fmt.Errorf("decode filtered Mirror deletion: %w", err)
		}
		if err := s.ctx.Err(); err != nil {
			return err
		}
		if err := s.cleaner(StoredObject{name: path.Base(name), relativePath: name, entityType: common.EEntityType.File()}); err != nil {
			return fmt.Errorf("delete selected destination file %q: %w", name, err)
		}
	}
}

func (s *selectionSyncState) close() error {
	if s.deletes == nil {
		return nil
	}
	return errors.Join(s.deletes.Close(), os.Remove(s.deletes.Name()))
}
