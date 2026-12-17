// Copyright © 2025 Microsoft <wastore@microsoft.com>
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

package azcopy

import (
	"fmt"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	"github.com/Azure/azure-storage-azcopy/v10/common"
	"github.com/Azure/azure-storage-azcopy/v10/traverser"
)

const archivedSourceWarning = "Some source blobs are in the Archive tier. Archived blobs can't be read until they're rehydrated, " +
	"so their transfers will fail. To skip them, use --exclude-blob-tier=Archive. To transfer them, rehydrate them first, " +
	"for example with 'azcopy set-properties <blob-url> --block-blob-tier=hot --rehydrate-priority=standard', " +
	"and run this command again when rehydration has finished."

const archiveIncludedWarning = "--include-blob-tier includes Archive, but archived blobs can't be read until they're rehydrated, " +
	"so their transfers will fail. Rehydrate them first, for example with " +
	"'azcopy set-properties <blob-url> --block-blob-tier=hot --rehydrate-priority=standard', and copy them once rehydration " +
	"has finished; standard priority can take up to 15 hours, and until then the blobs still report the Archive tier."

// archivedSourceWarner warns when a transfer is scheduled for a source blob in the Archive tier, since that transfer
// will fail with 409 BlobArchived. It warns as soon as it sees the first one, then reports the total after enumeration.
type archivedSourceWarner struct {
	once  sync.Once
	count atomic.Int64
}

// newArchivedSourceWarner returns a warner for a job with these --include-blob-tier tiers. When they include Archive,
// it warns right away, since the user asked for blobs that can't be read, and doesn't suggest --exclude-blob-tier later.
func newArchivedSourceWarner(includeTiers []blob.AccessTier) *archivedSourceWarner {
	w := &archivedSourceWarner{}
	for _, tier := range includeTiers {
		if strings.EqualFold(string(tier), string(blob.AccessTierArchive)) {
			w.once.Do(func() {
				common.GetLifecycleMgr().Warn(archiveIncludedWarning)
				common.LogToJobLogWithPrefix(archiveIncludedWarning, common.LogWarning)
			})
		}
	}
	return w
}

func (w *archivedSourceWarner) observe(object traverser.StoredObject) {
	if object.EntityType != common.EEntityType.File() || !strings.EqualFold(string(object.BlobAccessTier), string(blob.AccessTierArchive)) {
		return
	}

	w.count.Add(1)
	w.once.Do(func() {
		common.GetLifecycleMgr().Warn(archivedSourceWarning)
		common.LogToJobLogWithPrefix(archivedSourceWarning, common.LogWarning)
	})
}

// wrap observes every object before passing it to next.
func (w *archivedSourceWarner) wrap(next traverser.ObjectProcessor) traverser.ObjectProcessor {
	return func(object traverser.StoredObject) error {
		w.observe(object)
		return next(object)
	}
}

func (w *archivedSourceWarner) report() {
	count := w.count.Load()
	if count == 0 {
		return
	}

	msg := fmt.Sprintf("%d scheduled source blob(s) are in the Archive tier and will fail unless they're rehydrated first.", count)
	common.GetLifecycleMgr().Warn(msg)
	common.LogToJobLogWithPrefix(msg, common.LogWarning)
}
