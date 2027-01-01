package cmd

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/Azure/azure-storage-azcopy/v10/common"
)

type ManifestObjectPair struct {
	Source      StoredObject
	Destination *StoredObject
}

// ManifestSyncOptions delegates parsing, bounded fan-in and entry error reporting
// to the host. Enumerate must join its producers, invoke consume serially, and
// return every required-entry failure before a final plan part can be dispatched.
type ManifestSyncOptions struct {
	Enumerate func(ctx context.Context, source, destination *ManifestResolver, consume func(ManifestObjectPair) error) error
	Stats     *common.ManifestStats

	validateSubtreeObject func(StoredObject) error
}

type manifestSyncState struct {
	source, destination *ManifestResolver
	rootProperties      *SelectionSource
	comparison          ManifestComparisonOptions
	validateSource      func(StoredObject) error
}

type ManifestComparisonOptions struct {
	Stats                   *common.ManifestStats
	FromTo                  common.FromTo
	ComparisonHashType      common.SyncHashType
	PreferSMBTime           bool
	DisableComparison       bool
	DeleteDestination       common.DeleteDestination
	IncrementNotTransferred func(common.EntityType)
	SyncOrchOptions         *SyncOrchestratorOptions
}

// ResolveWithDestination emits point lookups to the host's consumer. When the
// scale handler owns a subtree, it joins that row's directory work instead.
func (r *ManifestResolver) ResolveWithDestination(ctx context.Context, entry ManifestEntry, destination *ManifestResolver, emit func(ManifestObjectPair) error) error {
	if destination == nil || emit == nil {
		return errors.New("manifest destination resolver and pair consumer are required")
	}
	if entry.Kind == ManifestSubtree && r.syncSubtree != nil {
		if err := validateManifestEntry(entry); err != nil {
			return err
		}
		return r.syncSubtree(ctx, entry)
	}
	return r.Resolve(ctx, entry, func(source StoredObject) error {
		lookupPath := source.relativePath
		if source.entityType == common.EEntityType.Folder() {
			lookupPath = strings.TrimSuffix(lookupPath, "/")
		}
		target, err := destination.LookupDestination(ctx, lookupPath, common.FromToValue(r.location, destination.location))
		if err != nil {
			return err
		}
		if target != nil {
			target.relativePath = source.relativePath
		}
		return emit(ManifestObjectPair{Source: source, Destination: target})
	})
}

// CompareManifestObjects reuses the normal comparison helpers with a one-object
// index. No job-wide ordering or deduplication is introduced.
func CompareManifestObjects(pair ManifestObjectPair, options ManifestComparisonOptions, schedule func(StoredObject) error) error {
	if options.Stats != nil {
		start := time.Now()
		defer func() { options.Stats.ComparePlanNS.Add(time.Since(start).Nanoseconds()) }()
	}
	if schedule == nil {
		return errors.New("manifest transfer scheduler is required")
	}
	if options.DeleteDestination != common.EDeleteDestination.False() {
		return ErrManifestMirror
	}
	if options.ComparisonHashType != common.ESyncHashType.None() && options.ComparisonHashType != common.ESyncHashType.MD5() {
		return errors.New("unsupported manifest comparison hash")
	}
	if pair.Source.relativePath == "" {
		return errors.New("manifest source object must have a job-relative path")
	}
	if pair.Destination == nil {
		return schedule(pair.Source)
	}
	destination := *pair.Destination
	if destination.relativePath != pair.Source.relativePath {
		if !IsDestinationCaseInsensitive(options.FromTo) || !strings.EqualFold(destination.relativePath, pair.Source.relativePath) {
			return errors.New("manifest source and destination paths do not identify the same selected object")
		}
		destination.relativePath = pair.Source.relativePath
	}
	index := newObjectIndexer()
	index.indexMap[pair.Source.relativePath] = pair.Source
	orchestratorOptions := options.SyncOrchOptions
	if orchestratorOptions != nil {
		cloned := *orchestratorOptions
		cloned.fromTo = options.FromTo
		orchestratorOptions = &cloned
	}
	comparator := newSyncDestinationComparator(index, schedule,
		func(StoredObject) error { return ErrManifestMirror },
		options.ComparisonHashType, options.PreferSMBTime, options.DisableComparison,
		common.EDeleteDestination.False(), options.IncrementNotTransferred, orchestratorOptions)
	if comparator.useOrchestratorOptions {
		processed, err := comparator.processIfNecessaryWithOrchestrator(pair.Source, destination)
		if processed || err != nil {
			return err
		}
		comparator.useOrchestratorOptions = false
	}
	return comparator.processIfNecessary(destination)
}

func (cca *cookedSyncCmdArgs) newManifestSyncEnumerator(ctx context.Context, options *SyncEnumeratorOptions,
	sourceOptions, destinationOptions InitResourceTraverserOptions,
	fpo common.FolderPropertyOption, template *common.CopyJobPartOrderRequest) (*syncEnumerator, error) {
	if options.Manifest.Enumerate == nil {
		return nil, errors.New("manifest enumeration callback is required")
	}
	if cca.deleteDestination != common.EDeleteDestination.False() || cca.mirrorMode {
		return nil, ErrManifestMirror
	}
	sourceOptions.IncrementEnumerationFailure = nil // Host retains entry-level failures.
	if stats := options.Manifest.Stats; stats != nil {
		template.ManifestStats = stats
		sourceOptions.ManifestStats = stats
		destinationOptions.manifestDestinationStats = stats
		unchanged := sourceOptions.IncrementNotTransferred
		sourceOptions.IncrementNotTransferred = func(kind common.EntityType) {
			switch kind {
			case common.EEntityType.File(), common.EEntityType.Hardlink():
				stats.Unchanged.Add(1)
			case common.EEntityType.Folder():
				stats.UnchangedDirs.Add(1)
			}
			if unchanged != nil {
				unchanged(kind)
			}
		}
	}
	source, err := NewManifestResolver(ctx, cca.source, cca.fromTo.From(), sourceOptions)
	if err != nil {
		return nil, err
	}
	destination, err := NewManifestResolver(ctx, cca.destination, cca.fromTo.To(), destinationOptions)
	if err != nil {
		return nil, err
	}
	switch cca.fromTo.To() {
	case common.ELocation.Blob(), common.ELocation.BlobFS(), common.ELocation.File(), common.ELocation.FileNFS():
	default:
		return nil, errors.New("unsupported manifest sync destination")
	}
	comparison := ManifestComparisonOptions{
		Stats:  options.Manifest.Stats,
		FromTo: cca.fromTo, ComparisonHashType: cca.compareHash,
		PreferSMBTime: cca.preserveInfo, DeleteDestination: cca.deleteDestination,
		IncrementNotTransferred: sourceOptions.IncrementNotTransferred,
		SyncOrchOptions:         options.SyncOrchOptions,
	}
	scheduler := newSyncTransferProcessor(cca, NumOfFilesPerDispatchJobPart, fpo, template)
	var rootProperties *SelectionSource
	if cca.fromTo.From() == common.ELocation.Local() && fpo == common.EFolderPropertiesOption.AllFolders() {
		rootProperties, err = NewSelectionSource(cca.source.ValueLocal(), scheduler.scheduleTransfer)
		if err != nil {
			return nil, err
		}
	}
	e := &syncEnumerator{
		ctp: scheduler, ctx: ctx,
		manifestEnumerate: func(runCtx context.Context) error {
			if source.syncSubtree == nil {
				var cancel context.CancelFunc
				runCtx, cancel = context.WithCancel(runCtx)
				defer cancel()
				cca.orchestratorCancel = cancel
			}
			var consumeErr error
			err := options.Manifest.Enumerate(runCtx, source, destination, func(pair ManifestObjectPair) error {
				if consumeErr != nil {
					return consumeErr
				}
				if err := runCtx.Err(); err != nil {
					consumeErr = err
					return err
				}
				if rootProperties != nil {
					consumeErr = rootProperties.PrepareRoot(runCtx)
					if consumeErr != nil {
						return consumeErr
					}
				}
				consumeErr = CompareManifestObjects(pair, comparison, scheduler.scheduleCopyTransfer)
				return consumeErr
			})
			return errors.Join(err, consumeErr, runCtx.Err())
		},
		finalize: func() error {
			initiated, err := scheduler.dispatchFinalPart()
			if err != nil && err != NothingScheduledError {
				return err
			}
			quitIfInSync(initiated, false, cca)
			cca.setScanningComplete()
			return nil
		},
	}
	if UseSyncOrchestrator && source.location == common.ELocation.Local() && options.Manifest.validateSubtreeObject != nil {
		sourceOptions.Recursive, destinationOptions.Recursive = false, false
		e.primaryTraverserTemplate = ResourceTraverserTemplate{location: source.location, options: sourceOptions}
		e.secondaryTraverserTemplate = ResourceTraverserTemplate{location: destination.location, options: destinationOptions}
		e.orchestratorOptions = options.SyncOrchOptions
		e.manifest = &manifestSyncState{
			source: source, destination: destination, rootProperties: rootProperties,
			comparison: comparison, validateSource: options.Manifest.validateSubtreeObject,
		}
	}
	return e, nil
}

// NewManifestTraverser adapts the host's single-consumer pipeline to regular-copy
// enumeration. The host must return entry failures, not log and discard them.
func NewManifestTraverser(ctx context.Context, enumerate func(context.Context, func(StoredObject) error) error) (ResourceTraverser, error) {
	if ctx == nil || enumerate == nil {
		return nil, errors.New("manifest context and enumeration callback are required")
	}
	return &manifestTraverser{ctx: ctx, enumerate: enumerate}, nil
}

type manifestTraverser struct {
	ctx       context.Context
	enumerate func(context.Context, func(StoredObject) error) error
}

func (t *manifestTraverser) IsDirectory(bool) (bool, error) { return true, nil }

func (t *manifestTraverser) Traverse(preprocessor objectMorpher, processor objectProcessor, filters []ObjectFilter) error {
	if len(filters) != 0 {
		return errors.New("manifest selection cannot be combined with other filters")
	}
	if processor == nil {
		return errors.New("manifest object processor is required")
	}
	if err := t.ctx.Err(); err != nil {
		return err
	}
	var processorErr error
	enumerationErr := t.enumerate(t.ctx, func(object StoredObject) error {
		if processorErr != nil {
			return processorErr
		}
		if err := t.ctx.Err(); err != nil {
			processorErr = err
			return err
		}
		if preprocessor != nil {
			preprocessor(&object)
		}
		processorErr = processor(object)
		return processorErr
	})
	return errors.Join(enumerationErr, processorErr, t.ctx.Err())
}
