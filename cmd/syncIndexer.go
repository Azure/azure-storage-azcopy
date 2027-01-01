// Copyright © 2017 Microsoft <wastore@microsoft.com>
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

package cmd

import (
	"strings"
	"sync"
	"time"

	"github.com/Azure/azure-storage-azcopy/v10/common"
	"github.com/Azure/azure-storage-azcopy/v10/common/buildmode"
)

// A mounted manifest window never supplies remote headers, tags or leases.
// Keep just the local properties until comparison or unmatched-file scheduling.
type manifestLocalEntry struct {
	entityType                                  common.EntityType
	size                                        int64
	lastModifiedTime, lastWriteTime, changeTime time.Time
	md5                                         []byte
}

// the objectIndexer is essential for the generic sync enumerator to work
// it can serve as a:
//  1. objectProcessor: accumulate a lookup map with given StoredObjects
//  2. resourceTraverser: go through the entities in the map like a traverser
type objectIndexer struct {
	indexMap        map[string]StoredObject
	manifestEntries map[string]*manifestLocalEntry
	counter         int

	// isDestinationCaseInsensitive is true when the destination is case-insensitive
	// In Windows, both paths D:\path\to\dir and D:\Path\TO\DiR point to the same resource.
	// Apple File System (APFS) can be configured to be case-sensitive or case-insensitive.
	// So for such locations, the key in the indexMap will be lowercase to avoid infinite syncing.
	isDestinationCaseInsensitive bool

	// rwMutex is used to synchronize access to the indexMap
	// XDM: this is exclusively used in SyncOrchestrator as of 08-2025
	rwMutex sync.RWMutex

	// if this is true, access the indexer with the rwMutex lock
	accessUnderLock bool
}

func newObjectIndexer() *objectIndexer {
	indexer := &objectIndexer{
		indexMap: make(map[string]StoredObject),
	}

	if UseSyncOrchestrator && buildmode.IsMover {
		indexer.accessUnderLock = true
	}

	return indexer
}

func newManifestWindowIndexer() *objectIndexer {
	return &objectIndexer{manifestEntries: make(map[string]*manifestLocalEntry), accessUnderLock: true}
}

func (i *objectIndexer) sourceObject(key string) (StoredObject, bool) {
	if i.manifestEntries == nil {
		obj, ok := i.indexMap[key]
		return obj, ok
	}
	entry, ok := i.manifestEntries[key]
	if !ok {
		return StoredObject{}, false
	}
	return StoredObject{
		name: getObjectNameOnly(key), relativePath: key, entityType: entry.entityType,
		size: entry.size, md5: entry.md5, lastModifiedTime: entry.lastModifiedTime,
		lastWriteTime: entry.lastWriteTime, changeTime: entry.changeTime,
	}, true
}

func (i *objectIndexer) removeSource(key string) {
	if i.manifestEntries != nil {
		delete(i.manifestEntries, key)
	} else {
		delete(i.indexMap, key)
	}
}

// process the given stored object by indexing it using its relative path
func (i *objectIndexer) store(storedObject StoredObject) (err error) {
	// TODO we might buffer too much data in memory, figure out whether we should limit the max number of files
	// TODO previously we used 10M as the max, but it was proven to be too small for some users

	// It is safe to index all StoredObjects just by relative path, regardless of their entity type, because
	// no filesystem allows a file and a folder to have the exact same full path.  This is true of
	// Linux file systems, Windows, Azure Files and ADLS Gen 2 (and logically should be true of all file systems).
	if i.manifestEntries != nil {
		i.manifestEntries[storedObject.relativePath] = &manifestLocalEntry{
			entityType: storedObject.entityType, size: storedObject.size, md5: storedObject.md5,
			lastModifiedTime: storedObject.lastModifiedTime, lastWriteTime: storedObject.lastWriteTime,
			changeTime: storedObject.changeTime,
		}
	} else if i.isDestinationCaseInsensitive {
		lcRelativePath := strings.ToLower(storedObject.relativePath)
		i.indexMap[lcRelativePath] = storedObject
	} else {
		i.indexMap[storedObject.relativePath] = storedObject
	}
	i.counter += 1
	return
}

// go through the remaining stored objects in the map to process them
func (i *objectIndexer) traverse(processor objectProcessor, filters []ObjectFilter) (err error) {
	for _, value := range i.indexMap {
		err = processIfPassedFilters(filters, value, processor)
		_, err = getProcessingError(err)
		if err != nil {
			return
		}
	}
	return
}
