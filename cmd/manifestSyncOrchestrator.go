//go:build smslidingwindow

package cmd

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/Azure/azure-storage-azcopy/v10/common"
	"github.com/Azure/azure-storage-azcopy/v10/common/parallel"
)

// EnableDirectorySync lets the scale handler own mounted subtree traversal.
// The guard must be concurrency-safe and runs even for unchanged objects.
// A nil guard retains the strict pair pipeline.
func (o *ManifestSyncOptions) EnableDirectorySync(validate func(StoredObject) error) {
	o.validateSubtreeObject = validate
}

// Each resolver owns one occurrence until its last descendant finishes. The
// host's bounded resolver pool therefore also bounds outstanding manifest roots.
func (e *syncEnumerator) crawlManifest(ctx context.Context, syncOneDir func(context.Context, *syncEnumerator, minimalStoredObject, func(parallel.Directory)) error, parallelism int) error {
	if parallelism <= 0 {
		return errors.New("manifest Sync requires a positive directory worker count")
	}
	type occurrence struct {
		ctx     context.Context
		cancel  context.CancelCauseFunc
		pending sync.WaitGroup
	}
	type directory struct {
		row *occurrence
		dir minimalStoredObject
	}
	worker := func(item parallel.Directory, enqueue func(parallel.Directory), _ func(parallel.DirectoryEntry, error)) error {
		d := item.(directory)
		defer d.row.pending.Done()
		if d.row.ctx.Err() != nil {
			return nil
		}

		// The ordinary path-keyed index must not merge repeated or overlapping
		// rows. Only the window is private; all windows share the job's plan.
		window := *e
		window.ctx = d.row.ctx
		window.objectIndexer = newManifestWindowIndexer()
		comparison := e.manifest.comparison
		comparator := newSyncDestinationComparator(window.objectIndexer, e.ctp.scheduleCopyTransfer,
			func(StoredObject) error { return nil }, comparison.ComparisonHashType, comparison.PreferSMBTime,
			false, common.EDeleteDestination.False(), comparison.IncrementNotTransferred, comparison.SyncOrchOptions)
		comparator.strictSelection = true
		window.objectComparator = comparator.processIfNecessary
		if stats := comparison.Stats; stats != nil {
			stats.ActiveDirs.Add(1)
			defer stats.ActiveDirs.Add(-1)
			window.objectComparator = func(obj StoredObject) error {
				start := time.Now()
				err := comparator.processIfNecessary(obj)
				stats.ComparePlanNS.Add(time.Since(start).Nanoseconds())
				return err
			}
		}
		err := syncOneDir(d.row.ctx, &window, d.dir, func(child parallel.Directory) {
			d.row.pending.Add(1)
			enqueue(directory{d.row, child.(minimalStoredObject)})
		})
		if enableThrottling {
			totalFilesInIndexer.Add(-int64(window.objectIndexer.counter))
		}
		if err != nil {
			d.row.cancel(fmt.Errorf("sync directory %q: %w", d.dir.relativePath, err))
		}
		return nil // The owning resolver reports the failure against its CSV row.
	}

	roots := make(chan parallel.Directory)
	// Cancellation stops I/O through each row's context. Drain even canceled
	// queue entries so their pending counts are released before the host returns.
	results := parallel.CrawlRoots(context.WithoutCancel(ctx), roots, worker, parallelism)
	e.manifest.source.syncSubtree = func(ctx context.Context, entry ManifestEntry) error {
		name := strings.TrimSuffix(entry.Path, "/")
		if err := e.compareManifestRoot(ctx, name); err != nil {
			return fmt.Errorf("resolve manifest path %q: %w", entry.Path, err)
		}
		workCtx, cancel := context.WithCancelCause(ctx)
		defer cancel(nil)
		row := &occurrence{ctx: workCtx, cancel: cancel}
		row.pending.Add(1)
		stats := e.manifest.comparison.Stats
		var queued time.Time
		if stats != nil {
			queued = time.Now()
		}
		select {
		case roots <- directory{row, minimalStoredObject{relativePath: name, isPresentAtDestination: true}}:
			if stats != nil {
				stats.RootWaitNS.Add(time.Since(queued).Nanoseconds())
				stats.RootsSubmitted.Add(1)
			}
			row.pending.Wait()
			return context.Cause(workCtx)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	err := e.manifestEnumerate(ctx)
	e.manifest.source.syncSubtree = nil
	close(roots)
	for result := range results {
		if _, failure := result.Item(); failure != nil {
			err = errors.Join(err, failure)
		}
	}
	if err != nil || ctx.Err() != nil {
		return errors.Join(err, ctx.Err())
	}
	return e.finalize()
}

// A selected root has no enumerated parent. Compare that directory once,
// including empty directories, without listing any unselected siblings.
func (e *syncEnumerator) compareManifestRoot(ctx context.Context, name string) error {
	m := e.manifest
	var start time.Time
	if m.comparison.Stats != nil {
		start = time.Now()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	child, err := manifestChildResource(m.source.root, m.source.location, name)
	if err != nil {
		return err
	}
	stat := os.Lstat
	if m.source.options.SymlinkHandling.Follow() {
		stat = os.Stat
	}
	info, err := stat(child.ValueLocal())
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return ErrManifestEntryType
	}
	folder := newStoredObject(nil, info.Name(), name, common.EEntityType.Folder(),
		info.ModTime(), info.Size(), noContentProps, noBlobProps, noMetadata, "")
	if err := m.validateSource(folder); err != nil {
		return err
	}
	if runtime.GOOS == "linux" {
		props, err := common.GetExtendedProperties(child.ValueLocal(), folder.entityType)
		if err != nil {
			return err
		}
		folder.updateTimestamps(props.GetLastWriteTime(), props.GetChangeTime())
	}
	if count := m.source.options.IncrementEnumeration; count != nil {
		count(folder.entityType)
	}
	if m.comparison.Stats != nil {
		m.comparison.Stats.SourceNS.Add(time.Since(start).Nanoseconds())
	}
	target, err := m.destination.LookupDestination(ctx, name, m.comparison.FromTo)
	if err != nil {
		return err
	}
	if m.rootProperties != nil {
		if err := m.rootProperties.PrepareRoot(ctx); err != nil {
			return err
		}
	}
	return CompareManifestObjects(ManifestObjectPair{Source: folder, Destination: target}, m.comparison, e.ctp.scheduleCopyTransfer)
}

func (m *manifestSyncState) directoryTraversers(ctx context.Context, window *manifestTraversalState) (ResourceTraverser, ResourceTraverser, error) {
	src, err := manifestChildResource(m.source.root, m.source.location, window.path)
	if err != nil {
		return nil, nil, err
	}
	// Do not use the CLI wildcard expansion path, even if a literal "*" directory disappears.
	pt, err := m.source.childTraverser(ctx, src, window)
	if err != nil {
		return nil, nil, err
	}
	dst, err := manifestDestinationResource(m.destination.root, m.comparison.FromTo, window.path)
	if err != nil {
		return nil, nil, err
	}
	st, err := m.destination.childTraverser(ctx, dst, window)
	return pt, st, err
}
