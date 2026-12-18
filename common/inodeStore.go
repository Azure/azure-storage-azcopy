// Copyright © 2026 Microsoft <azcopydev@microsoft.com>
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in
// all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
// THE SOFTWARE.
package common

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

// TargetedReadWriteCloser is the minimal I/O surface needed by InodeStore.
// *os.File satisfies this interface; tests can substitute an in-memory implementation.
type TargetedReadWriteCloser interface {
	io.ReaderAt
	io.WriterAt
	io.Closer
}

// inodeMeta tracks the position and allocated size of an inode's record in the store file.
type inodeMeta struct {
	offset   int64 // byte offset of the record in the file
	capacity int   // total bytes allocated for this record (including trailing \n)
}

// InodeStore tracks hardlink relationships by inode.
// Data is stored on disk with exactly one fixed-size record per inode.
// A small in-memory index (inode → offset + capacity, ~24 bytes per inode)
// enables O(1) seeks and in-place updates without scanning the file.
type InodeStore struct {
	mu       sync.RWMutex
	index    map[string]*inodeMeta // inode → file metadata
	file     TargetedReadWriteCloser
	fileSize int64  // current logical end of file (avoids Seek calls)
	filePath string // backing file path; empty for backend-based stores
	closed   bool
}

// recordPadding is extra bytes reserved per record to accommodate anchor path changes.
// If a new anchor exceeds the capacity, the record is relocated to the end of the file.
const recordPadding = 64

// InodeStoreFilePrefix and InodeStoreFileSuffix delimit inode store file names.
const (
	InodeStoreFilePrefix = "inodeStore-"
	InodeStoreFileSuffix = ".txt"
)

var errInodeStoreClosed = errors.New("inode store is closed")

// InodeStoreFileName returns the base name of the inode store file for jobID.
func InodeStoreFileName(jobID JobID) string {
	return fmt.Sprintf("%s%s%s", InodeStoreFilePrefix, jobID.String(), InodeStoreFileSuffix)
}

// InodeStoreFilePath returns the full path of the inode store file for jobID.
func InodeStoreFilePath(jobID JobID) string {
	return filepath.Join(AzcopyJobPlanFolder, InodeStoreFileName(jobID))
}

// IsInodeStoreFileName reports whether name is an inode store file name.
func IsInodeStoreFileName(name string) bool {
	return strings.HasPrefix(name, InodeStoreFilePrefix) && strings.HasSuffix(name, InodeStoreFileSuffix)
}

// NewInodeStore opens the inode store file for the given jobID if it already
// exists. If the file does not exist yet, it is created lazily on the first
// write (GetOrAdd), so jobs that never use an inode leave no file behind.
//
// If the file already exists and is non-empty, it scans all records and
// rebuilds the in-memory index so that subsequent writes continue from the
// correct end-of-file offset rather than overwriting existing data from offset 0.
func NewInodeStore(jobID JobID) (*InodeStore, error) {
	path := InodeStoreFilePath(jobID)
	store := &InodeStore{
		index:    make(map[string]*inodeMeta),
		filePath: path,
	}

	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return store, nil // no file yet; created lazily on first write
		}
		return nil, fmt.Errorf("failed to open inode store file: %w", err)
	}

	fi, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("failed to stat inode store file: %w", err)
	}

	fileSize := fi.Size()
	if fileSize > 0 {
		// Existing file: scan all records to rebuild the index.
		// Last occurrence of each inode wins because relocated records are appended.
		index, err := rehydrateInodeStore(f, fileSize)
		if err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("failed to rehydrate inode store: %w", err)
		}
		store.index = index
	}

	store.file = f
	store.fileSize = fileSize
	return store, nil
}

// NewInodeStoreFromBackend creates an InodeStore from an existing backend.
// This is intended for testing: callers can supply an in-memory implementation
// of TargetedReadWriteCloser instead of a real file.
func NewInodeStoreFromBackend(backend TargetedReadWriteCloser) *InodeStore {
	return &InodeStore{
		index:    make(map[string]*inodeMeta),
		file:     backend,
		fileSize: 0,
	}
}

// rehydrateInodeStore scans every fixed-capacity record in an existing store
// file and rebuilds the in-memory index. Each record occupies exactly as many
// bytes as were written (including the trailing '\n') so the scanner advances
// by the raw byte count of each line, not the printable content length.
// When a record was relocated to the end of the file (anchor path outgrew its
// slot), the old slot remains as dead space. By taking the last occurrence of
// each inode the live record always wins.
func rehydrateInodeStore(f *os.File, _ int64) (map[string]*inodeMeta, error) {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return nil, fmt.Errorf("failed to seek inode store file: %w", err)
	}

	index := make(map[string]*inodeMeta)

	scanner := bufio.NewScanner(f)
	// Custom split: include the '\n' terminator in each token so that
	// capacity = len(token) exactly matches the on-disk record size.
	scanner.Split(func(data []byte, atEOF bool) (advance int, token []byte, err error) {
		if atEOF && len(data) == 0 {
			return 0, nil, nil
		}
		for i, b := range data {
			if b == '\n' {
				return i + 1, data[:i+1], nil
			}
		}
		if atEOF {
			return len(data), data, nil
		}
		return 0, nil, nil
	})
	// Accommodate the largest possible record: two max-path strings + padding.
	const maxRecordBuf = 16 * 1024
	scanner.Buffer(make([]byte, maxRecordBuf), maxRecordBuf)

	var offset int64
	for scanner.Scan() {
		raw := scanner.Bytes()
		capacity := len(raw)
		// A valid record always ends with '\n'.
		if capacity == 0 || raw[capacity-1] != '\n' {
			offset += int64(capacity)
			continue // truncated or corrupt tail; skip
		}
		line := strings.TrimRight(string(raw), " \n")
		parts := strings.SplitN(line, "\t", 3)
		if len(parts) != 3 || parts[0] == "" {
			// Dead space left by record relocation, or corrupt record; skip.
			offset += int64(capacity)
			continue
		}
		inode := parts[0]
		index[inode] = &inodeMeta{offset: offset, capacity: capacity}
		offset += int64(capacity)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("failed scanning inode store: %w", err)
	}
	return index, nil
}

// writeRecord writes a padded record at the current end of the file.
// Returns the offset and capacity. Must be called with s.mu write lock held.
func (s *InodeStore) writeRecord(inode, firstPath, anchor string) (offset int64, capacity int, err error) {
	content := fmt.Sprintf("%s\t%s\t%s", inode, firstPath, anchor)
	capacity = len(content) + recordPadding + 1 // +1 for trailing \n
	padded := content + strings.Repeat(" ", capacity-len(content)-1) + "\n"

	offset = s.fileSize
	if _, err = s.file.WriteAt([]byte(padded), offset); err != nil {
		return 0, 0, fmt.Errorf("failed to write record: %w", err)
	}
	s.fileSize += int64(capacity)
	return offset, capacity, nil
}

// overwriteRecord updates the anchor of an existing record in place.
// If the new content exceeds the record's capacity, relocates to the end of the file.
// Must be called with s.mu write lock held.
func (s *InodeStore) overwriteRecord(meta *inodeMeta, inode, firstPath, newAnchor string) error {
	content := fmt.Sprintf("%s\t%s\t%s", inode, firstPath, newAnchor)

	if len(content)+1 > meta.capacity {
		// New content doesn't fit — relocate record to end of file (old slot becomes dead space)
		offset, capacity, err := s.writeRecord(inode, firstPath, newAnchor)
		if err != nil {
			return err
		}
		meta.offset = offset
		meta.capacity = capacity
		return nil
	}

	padded := content + strings.Repeat(" ", meta.capacity-len(content)-1) + "\n"
	if _, err := s.file.WriteAt([]byte(padded), meta.offset); err != nil {
		return fmt.Errorf("failed to overwrite record: %w", err)
	}
	return nil
}

const recordFieldSep = "\t"

// readRecord reads and parses the record at the given metadata location.
// Uses position-independent ReadAt so it's safe under RLock with concurrent readers.
func (s *InodeStore) readRecord(meta *inodeMeta) (firstPath, anchor string, err error) {
	buf := make([]byte, meta.capacity)
	if _, err := s.file.ReadAt(buf, meta.offset); err != nil {
		return "", "", fmt.Errorf("failed to read record at offset %d: %w", meta.offset, err)
	}
	line := strings.TrimRight(string(buf), " \n")
	parts := strings.SplitN(line, recordFieldSep, 3)
	if len(parts) != 3 {
		return "", "", fmt.Errorf("corrupt record at offset %d: %q", meta.offset, line)
	}
	return parts[1], parts[2], nil
}

// ensureFileLocked creates the backing file on first use if it does not exist.
// It is idempotent and must be called with s.mu write lock held, so concurrent
// GetOrAdd calls cannot race to create or open the file more than once.
func (s *InodeStore) ensureFileLocked() error {
	if s.closed {
		return errInodeStoreClosed
	}
	if s.file != nil {
		return nil
	}
	f, err := os.OpenFile(s.filePath, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return fmt.Errorf("failed to open inode store file: %w", err)
	}
	s.file = f
	return nil
}

// GetOrAdd registers a path for the given inode.
// If the inode is new, writes a record to disk and returns ("", false, nil).
// If the inode was seen before, returns (firstPath, true, nil) and
// updates the anchor in place on disk if the new path is lexicographically smaller.
func (s *InodeStore) GetOrAdd(inode, path string) (existingPath string, exists bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.ensureFileLocked(); err != nil {
		return "", false, err
	}

	if meta, ok := s.index[inode]; ok {
		// Inode seen before → read current record from disk
		firstPath, anchor, err := s.readRecord(meta)
		if err != nil {
			return "", false, err
		}
		// Update anchor deterministically: keep the lexicographically smallest path.
		if path < anchor {
			if err := s.overwriteRecord(meta, inode, firstPath, path); err != nil {
				return "", false, err
			}
		}
		return firstPath, true, nil
	}

	// New inode → write first record to disk
	offset, capacity, err := s.writeRecord(inode, path, path)
	if err != nil {
		return "", false, err
	}
	s.index[inode] = &inodeMeta{offset: offset, capacity: capacity}
	return "", false, nil
}

// GetAnchor returns the current anchor path for the given inode by reading from disk.
func (s *InodeStore) GetAnchor(inode string) (string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.closed {
		return "", errInodeStoreClosed
	}
	meta, ok := s.index[inode]
	if !ok || s.file == nil {
		return "", fmt.Errorf("anchor for inode %s not found", inode)
	}
	_, anchor, err := s.readRecord(meta)
	if err != nil {
		return "", err
	}
	return anchor, nil
}

// Close releases the resources held by the InodeStore, including the backing file.
// It is idempotent and safe to call on a store that never opened a file.
func (s *InodeStore) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil
	}
	s.closed = true
	if s.file == nil {
		return nil
	}
	err := s.file.Close()
	s.file = nil
	return err
}
