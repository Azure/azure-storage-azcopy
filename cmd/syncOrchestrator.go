//go:build smslidingwindow
// +build smslidingwindow

// // Copyright © 2017 Microsoft <wastore@microsoft.com>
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
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	_ "net/http/pprof"
	"net/url"
	"os"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/Azure/azure-storage-azcopy/v10/common"
	"github.com/Azure/azure-storage-azcopy/v10/common/parallel"
)

// CustomSyncHandlerFunc defines the signature for custom sync handlers that process
// synchronization operations between source and destination locations.
type CustomSyncHandlerFunc func(cca *cookedSyncCmdArgs, enumerator *syncEnumerator, ctx context.Context) error

// CustomCounterIncrementer defines the signature for functions that increment
// counters during file system traversal operations.
type CustomCounterIncrementer func(entry fs.DirEntry, t *localTraverser) error

var (
	// UseSyncOrchestrator controls whether the sync orchestrator functionality is enabled.
	// When true, uses the sliding window approach for directory synchronization.
	UseSyncOrchestrator bool = true

	// Limit initialization uses process-wide settings. Snapshot the resulting
	// capacity and semaphore together before starting any directory workers.
	limitInitMu sync.Mutex

	// CustomSyncHandler holds the current sync handler implementation.
	// Defaults to syncOrchestratorHandler but can be customized for different strategies.
	CustomSyncHandler CustomSyncHandlerFunc = syncOrchestratorHandler
	// notFoundErrors contains error messages that are considered normal during sync operations.
	// These errors don't cause the sync to fail (e.g., 404 responses from target locations).
	notFoundErrors []string = []string{
		"ParentNotFound",
		"BlobNotFound",
		"ResourceNotFound",
	}
)

type minimalStoredObject struct {
	relativePath string // Relative path of the object within the directory

	// Originally, we only needed to store relativePath for the purpose of enqueueing subdirectories.
	// We are adding changeTime to this struct to provide us parent directory change time while we
	// process subdirectories. This is for enabling the optimization of skipping target traversal.
	// This has an implication of increased memory usage for all scenarios to provide optimization for
	// just NFS sources (as of 06/01/2025). Ideally, we can decide to not store changeTime here
	// at the time of initialization of the SyncTraverser. This is an optimization that we will consider
	// later.
	changeTime time.Time // Change time of the object

	isPresentAtDestination bool // Indicates if the object is present at the secondary location
	sourceAbsent           bool // A destination-only directory discovered after its source parent was listed.
}

// GetCustomSyncHandlerInfo returns a description of the current sync handler implementation.
// Used for logging and debugging purposes to identify which sync strategy is active.
func GetCustomSyncHandlerInfo() string {
	return "Sync Handler: Sliding Window"
}

// SyncTraverser manages the traversal of a single directory during sync operations.
// It processes files and subdirectories, storing them in the indexer and scheduling transfers.
type SyncTraverser struct {
	enumerator *syncEnumerator // Main sync enumerator that coordinates the overall sync operation
	comparator objectProcessor // Processes objects from the destination for comparison
	dir        string          // Current directory being processed (relative path)

	// There is a risk here to use pointers for sub directories because by the time we dereference
	// this storedObject pointer and enqueue the directory, it is removed from the indexer by
	// either comparator or finalize. Using paths here just to be safe.
	sub_dirs []minimalStoredObject // Subdirectories discovered during traversal (queued for enqueueing post processing)
	smbNames map[string][]string   // Manifest source paths by Azure Files SMB destination name.
}

// SyncOrchErrorInfo holds information about files and folders that failed enumeration.
// Implements TraverserErrorItemInfo interface to provide consistent error reporting.
type SyncOrchErrorInfo struct {
	DirPath           string          // Full path to the directory or file that failed
	DirName           string          // Name of the directory or file that failed
	ErrorMsg          error           // The actual error that occurred during processing
	TraverserLocation common.Location // The location of the error (source or destination)
}

// Compile-time check to ensure ErrorFileInfo implements TraverserErrorItemInfo
var _ TraverserErrorItemInfo = (*SyncOrchErrorInfo)(nil)

///////////////////////////////////////////////////////////////////////////
// START - Implementing methods defined in TraverserErrorItemInfo

func (e SyncOrchErrorInfo) FullPath() string {
	return e.DirPath
}

func (e SyncOrchErrorInfo) Name() string {
	return e.DirName
}

func (e SyncOrchErrorInfo) Size() int64 {
	return 0 // Size is not applicable for directories, so we return 0.
}

func (e SyncOrchErrorInfo) LastModifiedTime() time.Time {
	return time.Time{} // Last modified time is not applicable for directories, so we return zero time.
}

func (e SyncOrchErrorInfo) IsDir() bool {
	return true // This struct is used for directories, so we return true.
}

func (e SyncOrchErrorInfo) ErrorMessage() error {
	return e.ErrorMsg
}

func (e SyncOrchErrorInfo) Location() common.Location {
	return e.TraverserLocation
}

// END - Implementing methods defined in TraverserErrorItemInfo
// /////////////////////////////////////////////////////////////////////////

func IsDestinationNotFoundDuringSync(err error) bool {
	isNotFoundError := false
	for _, notFoundErr := range notFoundErrors {
		if strings.Contains(err.Error(), notFoundErr) {
			isNotFoundError = true
			break
		}
	}

	return isNotFoundError
}

func writeSyncErrToChannel(errorChannel chan<- TraverserErrorItemInfo, err SyncOrchErrorInfo) {
	if errorChannel != nil {
		select {
		case errorChannel <- err:
		default:
			// Channel might be full, log the error instead
			syncOrchestratorLog(
				common.LogError,
				fmt.Sprintf("Failed to send error to channel: %v", err.ErrorMessage()))
		}
	}
}

func validateLocalRoot(path string) error {
	_, err := os.Stat(path)
	if err != nil {
		return err
	}

	return nil
}

// validateS3Root returns the root object for the sync orchestrator based on the S3 source path.
// It parses the S3 URL and determines the entity type (file or folder) based on the URL structure.
//
// Parameters:
// - sourcePath: The S3 source path as a string.
//
// Returns:
// - StoredObject: The root StoredObject for the given S3 source path.
// - error: An error if parsing the URL or creating the StoredObject fails.
func validateS3Root(sourcePath string) error {

	parsedURL, err := url.Parse(sourcePath)
	if err != nil {
		return err
	}

	_, err = common.NewS3URLParts(*parsedURL)
	if err != nil {
		return err
	}

	return nil
}

// validateAndGetRootObject returns the root object for the sync orchestrator
// based on the source path and fromTo configuration. This determines the starting
// point for sync enumeration operations.
//
// Parameters:
// - path: The source path to create a root object for
// - fromTo: Specifies the source and destination location types
//
// Returns:
// - error: Error if the source type is unsupported or path processing fails
func validateAndGetRootObject(path string, fromTo common.FromTo) (minimalStoredObject, error) {

	syncOrchestratorLog(
		common.LogInfo,
		fmt.Sprintf("Getting root object for path = %s\n", path))
	var err error

	switch fromTo.From() {
	case common.ELocation.Local():
		err = validateLocalRoot(path)
	case common.ELocation.S3():
		err = validateS3Root(path)
	default:
		err = fmt.Errorf("sync orchestrator is not supported for %s source", fromTo.From().String())
	}

	if err == nil {
		return minimalStoredObject{
			relativePath:           "",
			changeTime:             time.Time{},
			isPresentAtDestination: true,
		}, nil
	} else {
		return minimalStoredObject{}, err
	}
}

// buildChildPath constructs the full child path by joining the base directory
// with the relative path, and handles path separator normalization.
// Ensures consistent path formatting across different operating systems.
func buildChildPath(baseDir, relativePath string) string {
	var strs []string

	if baseDir != "" {
		strs = []string{baseDir, relativePath}
	} else {
		strs = []string{relativePath}
	}

	childPath := strings.TrimSuffix(
		strings.Join(strs, common.AZCOPY_PATH_SEPARATOR_STRING),
		common.AZCOPY_PATH_SEPARATOR_STRING)

	return childPath
}

// processor handles StoredObjects from the source location during traversal.
// It builds the full path, categorizes objects as files or directories,
// and stores them in the indexer for later comparison and transfer.
func (st *SyncTraverser) processor(so StoredObject) error {
	// Build full path for the object relative to current directory
	so.relativePath = buildChildPath(st.dir, so.relativePath)
	if m := st.enumerator.manifest; m != nil {
		if err := st.enumerator.ctx.Err(); err != nil {
			return err
		}
		if err := validateManifestObjectPath(so.relativePath); err != nil {
			return err
		}
		if err := m.validateSource(so); err != nil {
			return err
		}
		if m.destination.location == common.ELocation.File() {
			// SMB listings return the stored spelling, not necessarily the
			// source spelling or case. Keep all sources mapping to one name.
			name, err := url.PathUnescape(pathEncodeRules(so.name, m.comparison.FromTo, false, false))
			if err != nil {
				return err
			}
			if st.smbNames == nil {
				st.smbNames = make(map[string][]string)
			}
			key := strings.ToLower(name)
			st.smbNames[key] = append(st.smbNames[key], so.relativePath)
		}
	}
	if st.enumerator.selection != nil && so.entityType != common.EEntityType.Folder() {
		if err := st.enumerator.selection.source.PrepareAncestors(st.enumerator.selection.ctx, so.relativePath); err != nil {
			return err
		}
	}

	// Thread-safe storage in the indexer first
	st.enumerator.objectIndexer.rwMutex.Lock()
	err := st.enumerator.objectIndexer.store(so)
	st.enumerator.objectIndexer.rwMutex.Unlock()

	if err != nil {
		return err
	}

	// Update throttling counters if enabled
	if enableThrottling {
		totalFilesInIndexer.Add(1) // Increment the count of files in the indexer
	}

	if so.entityType == common.EEntityType.Folder() {
		st.sub_dirs = append(st.sub_dirs, minimalStoredObject{
			relativePath: so.relativePath,
			changeTime:   so.changeTime,
		})
	}

	return nil
}

// customComparator processes StoredObjects from the destination location during traversal.
// It builds the full path and passes the object to the main comparator for sync decision making.
func (st *SyncTraverser) customComparator(so StoredObject) error {
	if st.enumerator.manifest != nil {
		if err := st.enumerator.ctx.Err(); err != nil {
			return err
		}
		if st.smbNames != nil {
			for _, source := range st.smbNames[strings.ToLower(so.relativePath)] {
				so.relativePath = source
				if err := st.comparator(so); err != nil {
					return err
				}
			}
			return nil
		}
	}
	// Build full path for destination object
	so.relativePath = buildChildPath(st.dir, so.relativePath)
	selected := st.enumerator.selection
	strictDescendant := so.relativePath != "" && so.relativePath != st.dir &&
		(st.dir == "" || strings.HasPrefix(so.relativePath, st.dir+"/"))
	if selected != nil && selected.deletes != nil && strictDescendant && so.entityType == common.EEntityType.Folder() {
		st.enumerator.objectIndexer.rwMutex.RLock()
		_, exists := st.enumerator.objectIndexer.indexMap[so.relativePath]
		st.enumerator.objectIndexer.rwMutex.RUnlock()
		if !exists {
			st.sub_dirs = append(st.sub_dirs, minimalStoredObject{
				relativePath: so.relativePath, sourceAbsent: true, isPresentAtDestination: true,
			})
		}
	}

	// comparison and deletion from indexer will happen under the lock
	return st.comparator(so)
}

// finalize completes the processing of the current directory by scheduling
// transfers for all discovered files and cleaning up the indexer.
// This method is called after both source and destination traversals are complete.
func (st *SyncTraverser) finalize(scheduleTransfer bool) error {
	if entries := st.enumerator.objectIndexer.manifestEntries; entries != nil {
		// Both traversers have joined. This private map contains only direct
		// children, so we can remove them without copying every remaining key.
		for child := range entries {
			if err := st.finalizeChild(child, scheduleTransfer); err != nil {
				return err
			}
		}
		return nil
	}

	// Build the directory prefix for matching child objects
	var dirPrefix string
	if st.dir == "" {
		// Root directory - we need to match items that don't have a parent directory
		// or items that are direct children of root
		dirPrefix = ""
	} else {
		// Non-root directory - match items that start with "dir/"
		dirPrefix = st.dir + common.AZCOPY_PATH_SEPARATOR_STRING
	}

	// Use exclusive lock for the entire operation to prevent concurrent iteration and modification
	st.enumerator.objectIndexer.rwMutex.RLock()

	if enableThrottling && st.enumerator.manifest == nil {
		totalFilesInIndexer.Store(int64(len(st.enumerator.objectIndexer.indexMap))) // Set accurate count
	}

	// Collect items to process (we need to collect first to avoid modifying map while iterating)
	var itemsToProcess []string
	for path := range st.enumerator.objectIndexer.indexMap {
		if st.belongsToCurrentDirectory(path, dirPrefix) {
			itemsToProcess = append(itemsToProcess, path)
		}
	}
	st.enumerator.objectIndexer.rwMutex.RUnlock()

	// Process collected items while still holding the lock to prevent concurrent access
	for _, path := range itemsToProcess {
		err := st.finalizeChild(path, scheduleTransfer)
		if err != nil {
			return err
		}
	}

	return nil
}

// belongsToCurrentDirectory determines if a given path belongs to the current directory
// being processed by this SyncTraverser instance.
func (st *SyncTraverser) belongsToCurrentDirectory(path, dirPrefix string) bool {
	if st.dir == "" {
		// Root directory case:
		// - Accept paths that don't contain any separators (direct children)
		// - Or paths that are exactly what we're looking for at root level
		if !strings.Contains(path, common.AZCOPY_PATH_SEPARATOR_STRING) {
			return true
		}
		// For root, we might also want to include direct children
		// Count separators to determine if it's a direct child
		separatorCount := strings.Count(path, common.AZCOPY_PATH_SEPARATOR_STRING)
		return separatorCount <= 1 // Direct child or root item
	} else {
		// Non-root directory case:
		// Must start with our directory prefix and be a direct child
		if !strings.HasPrefix(path, dirPrefix) {
			return false
		}

		// Get the remainder after our prefix
		remainder := path[len(dirPrefix):]

		// If remainder is empty, this is the directory itself
		if remainder == "" {
			return true
		}

		// If remainder contains separators, it's a grandchild, not direct child
		// We only want direct children
		return !strings.Contains(remainder, common.AZCOPY_PATH_SEPARATOR_STRING)
	}
}

// hasAnyChildChangedSinceLastSync checks if at least 1 child object changed in the current directory
// since the last successful sync job start time.
func (st *SyncTraverser) hasAnyChildChangedSinceLastSync() (bool, uint32) {
	// Build the directory prefix for matching child objects
	var dirPrefix string
	if st.dir == "" {
		// Root directory - we need to match items that don't have a parent directory
		// or items that are direct children of root
		dirPrefix = ""
	} else {
		// Non-root directory - match items that start with "dir/"
		dirPrefix = st.dir + common.AZCOPY_PATH_SEPARATOR_STRING
	}

	foundOneChanged := false

	// This is purely for incrementing the metrics with a computation cost
	childCount := uint32(0)

	st.enumerator.objectIndexer.rwMutex.RLock()
	// Collect items to process (we need to collect first to avoid modifying map while iterating)
	for path := range st.enumerator.objectIndexer.indexMap {
		if st.belongsToCurrentDirectory(path, dirPrefix) {
			// Increment child count for each item
			// This will be the total number of children in the directory only if there are
			// no changes in any file.
			childCount++

			if st.enumerator.objectIndexer.indexMap[path].changeTime.IsZero() {
				// If change time is zero, we cannot determine if it changed since last sync
				// so we assume it has changed
				foundOneChanged = true
				break
			} else if st.enumerator.objectIndexer.indexMap[path].changeTime.After(st.enumerator.orchestratorOptions.lastSuccessfulSyncJobStartTime) {
				foundOneChanged = true
				break
			}
		}
	}
	st.enumerator.objectIndexer.rwMutex.RUnlock()
	return foundOneChanged, childCount - uint32(len(st.sub_dirs))
}

// finalizeChild processes a single child object (file or directory) by scheduling it for transfer.
// It retrieves the stored object from the indexer and schedules it for transfer.
// If the object is a directory, it will be processed after all files in that directory are finalized.
// This method is called after the traversal is complete for each child object.
func (st *SyncTraverser) finalizeChild(child string, scheduleTransfer bool) error {
	st.enumerator.objectIndexer.rwMutex.RLock()
	// Get pointer to the stored object from indexer
	storedObject, exists := st.enumerator.objectIndexer.sourceObject(child)
	st.enumerator.objectIndexer.rwMutex.RUnlock()

	if exists {
		// Schedule the file/directory for transfer using the pointer
		if scheduleTransfer {
			if st.enumerator.manifest != nil && st.enumerator.ctx.Err() != nil {
				return st.enumerator.ctx.Err()
			}
			err := st.enumerator.ctp.scheduleCopyTransfer(storedObject)
			if err != nil {
				return err
			}
		}

		// Remove from indexer to free memory
		st.enumerator.objectIndexer.rwMutex.Lock()
		st.enumerator.objectIndexer.removeSource(child)
		st.enumerator.objectIndexer.rwMutex.Unlock()

		if enableThrottling && st.enumerator.manifest == nil {
			totalFilesInIndexer.Add(-1) // Decrement the count after processing
		}
	}

	return nil
}

// shouldTrySkippingTargetTraversal checks if we should even try skipping the target traversal
func (st *SyncTraverser) shouldTrySkippingTargetTraversal(parentDirCTime time.Time, deleteDestination common.DeleteDestination) bool {

	// Check 1: valid
	// This flag indicates whether the sync orchestrator options are valid.
	//
	// Check 2: optimizeEnumerationByCTime
	// This flag indicates whether we can optimize enumeration by using ctime values. Usually this is set to true
	// when the sync orchestrator is used with XDM Mover and only for source objects that have reliable ctime values.
	// As of the wrting of this comment [06/01/2025], this was true for NFS sources that have ctime posix properties.
	//
	// Check 3: deleteDestination
	// Skipping target traversal is only safe if we are not deleting any destination objects. If we are deleting destination objects,
	// we need to enumerate the destination objects to ensure that we do not miss any objects that need to be deleted.
	// If we are not deleting destination objects, we can use ctime optimization to skip enumeration of
	// destination objects that have not changed since the last successful sync job.
	//
	// Check 4: parentDirCTime
	// We can only use ctime optimization if the parent directory has a valid ctime value
	//
	// Check 5: lastSuccessfulSyncJobStartTime
	// We can only use ctime optimization if the parent directory ctime is before the last successful sync job start time.
	// This ensures that we do not miss any objects that were added after the last successful sync job.
	// If the parent directory ctime is after the last successful sync job start time,
	// we need to enumerate the destination objects to ensure that we do not miss any objects that need to be deleted.

	orchestratorOptions := st.enumerator.orchestratorOptions
	return st.enumerator.manifest == nil && st.enumerator.primaryTraverserTemplate.options.SourceSelection == nil &&
		orchestratorOptions != nil &&
		orchestratorOptions.valid &&
		orchestratorOptions.optimizeEnumerationByCTime &&
		deleteDestination == common.EDeleteDestination.False() &&
		!parentDirCTime.IsZero() &&
		!orchestratorOptions.lastSuccessfulSyncJobStartTime.IsZero() &&
		parentDirCTime.Before(orchestratorOptions.lastSuccessfulSyncJobStartTime)
}

// newSyncTraverser creates a new SyncTraverser instance for processing a specific directory.
// Pre-allocates slices with reasonable capacity to reduce memory allocations.
func newSyncTraverser(enumerator *syncEnumerator, dir string, comparator objectProcessor) *SyncTraverser {
	return &SyncTraverser{
		enumerator: enumerator,
		dir:        dir,
		sub_dirs:   make([]minimalStoredObject, 0, directorySizeBuffer),
		comparator: comparator,
	}
}

func validate(cca *cookedSyncCmdArgs, orchestratorOptions *SyncOrchestratorOptions) error {
	switch cca.fromTo {
	case common.EFromTo.LocalBlob(), common.EFromTo.LocalBlobFS():
		// sync orchestrator is supported for these types
	case common.EFromTo.LocalFile(), common.EFromTo.LocalFileSMB(), common.EFromTo.LocalFileNFS():
		// sync orchestrator is supported for these types
	case common.EFromTo.S3Blob():
		// sync orchestrator is supported for these types
	default:
		return fmt.Errorf(
			"sync orchestrator is only supported for the following source and destination types:\n" +
				"\t- Local->Blob\n" +
				"\t- Local->BlobFS\n" +
				"\t- Local->File\n" +
				"\t- Local->FileSMB\n" +
				"\t- Local->FileNFS\n" +
				"\t- S3->Blob",
		)
	}

	if cca.recursive {
		return errors.New("sync orchestrator does not support recursive traversal. Use --recursive=false.")
	}

	if orchestratorOptions == nil {
		return errors.New("orchestrator options are required for sync orchestrator")
	}

	if orchestratorOptions != nil && orchestratorOptions.valid {
		return orchestratorOptions.validate(cca.fromTo.From())
	}

	return nil
}

// syncOrchestratorHandler is the main entry point for the sync orchestrator.
// It initializes profiling, sets up resource limits, and delegates to runSyncOrchestrator.
func syncOrchestratorHandler(cca *cookedSyncCmdArgs, enumerator *syncEnumerator, ctx context.Context) error {
	if enumerator.manifestEnumerate != nil && enumerator.manifest == nil {
		return enumerator.Enumerate()
	}
	if startGoProfiling {
		// Start the profiling server for performance monitoring
		go func() {
			syncOrchestratorLog(common.LogInfo, "Listening to port 6060..\n")
			http.ListenAndServe("localhost:6060", nil)
		}()
	}

	err := validate(cca, enumerator.orchestratorOptions) // Validate the command arguments for sync orchestrator
	if err != nil {
		syncOrchestratorLog(common.LogPanic, err.Error())
		return err
	}

	return cca.runSyncOrchestrator(enumerator, ctx)
}

// runSyncOrchestrator coordinates the entire sync operation using a sliding window approach.
// It processes directories in parallel while respecting resource limits and handles graceful shutdown.
//
// The algorithm works as follows:
// 1. Create traversers for source and destination
// 2. Process files in current directory
// 3. Discover subdirectories and queue them for processing
// 4. Use semaphores to limit concurrent directory processing
// 5. Schedule transfers after comparison is complete
func (cca *cookedSyncCmdArgs) runSyncOrchestrator(enumerator *syncEnumerator, ctx context.Context) (resultErr error) {
	if enumerator.selection != nil {
		defer func() { resultErr = errors.Join(resultErr, enumerator.selection.close()) }()
	}
	startTime := time.Now()
	mainCtx, cancel := context.WithCancel(ctx) // Use mainCtx for operations, cancel to signal shutdown
	defer cancel()                             // Ensure cancellation happens on exit

	cca.orchestratorCancel = cancel // Store cancel function for later use

	limitInitMu.Lock()
	initializeLimits(enumerator.orchestratorOptions)
	parallelism := int(crawlParallelism)
	var semaphore *ThrottleSemaphore
	if enableThrottling {
		semaphore = NewThrottleSemaphore(mainCtx, cca.jobID)
		defer semaphore.Close()
	}
	limitInitMu.Unlock()

	// Log the orchestrator start with key configuration values
	syncOrchestratorLog(
		common.LogInfo,
		fmt.Sprintf("Starting sync orchestrator - Source: %s, Destination: %s, options: %v",
			cca.source.Value,
			cca.destination.Value,
			enumerator.orchestratorOptions.ToStringMap()))

	// syncOneDir processes a single directory by creating source and destination traversers,
	// enumerating files, comparing them, and scheduling transfers. It also discovers
	// subdirectories and enqueues them for further processing.
	syncOneDir := func(
		mainCtx context.Context, enumerator *syncEnumerator, dir minimalStoredObject,
		enqueueDir func(parallel.Directory)) error {
		// Track that this directory entered the processing queue
		defer totalDirectoriesProcessed.Add(1)

		var err error

		// Acquire semaphore slot to limit concurrent directory processing
		if enableThrottling {
			err = semaphore.AcquireSourceSlot(mainCtx)
			if err != nil {
				syncOrchestratorLog(
					common.LogError,
					fmt.Sprintf("Failed to acquire source slot for dir '%s': %s", dir.relativePath, err))
				return err
			}
		}

		srcDirEnumerating.Add(1) // Increment active directory count
		releaseSource := func() {
			srcDirEnumerating.Add(-1)
			if enableThrottling {
				semaphore.ReleaseSourceSlot()
			}
		}

		dstRelativePath := pathEncodeRules(dir.relativePath, cca.fromTo, false, false)

		// Build source and destination paths for current directory
		sync_src := []string{cca.source.Value, dir.relativePath}
		sync_dst := []string{cca.destination.Value, dstRelativePath}

		pt_src := cca.source
		st_src := cca.destination

		pt_src.Value = strings.Join(sync_src, common.AZCOPY_PATH_SEPARATOR_STRING)
		st_src.Value = strings.Join(sync_dst, common.AZCOPY_PATH_SEPARATOR_STRING)

		// Handle Windows path separators
		if runtime.GOOS == "windows" {
			pt_src.Value = strings.ReplaceAll(pt_src.Value, "/", "\\")
			st_src.Value = strings.ReplaceAll(st_src.Value, "\\", "/")
		}

		// Get traverser templates from enumerator
		ptt := enumerator.primaryTraverserTemplate
		stt := enumerator.secondaryTraverserTemplate

		var errMsg string

		// Create source traverser for current directory
		var pt, st ResourceTraverser
		var window *manifestTraversalState
		var stats *common.ManifestStats
		var stageStart time.Time
		if m := enumerator.manifest; m != nil {
			stats = m.comparison.Stats
			window = &manifestTraversalState{kind: ManifestSubtree, path: dir.relativePath, window: true}
			pt, st, err = m.directoryTraversers(mainCtx, window)
			if err != nil {
				releaseSource()
				return err
			}
		} else if !dir.sourceAbsent {
			pt, err = InitResourceTraverser(pt_src, ptt.location, mainCtx, ptt.options)
		}
		if err != nil {
			releaseSource()
			errMsg = fmt.Sprintf("SyncOrchestrator: Creating source traverser failed for dir %s: %s", pt_src.Value, err)
			syncOrchestratorLog(common.LogError, errMsg)
			writeSyncErrToChannel(ptt.options.ErrorChannel, SyncOrchErrorInfo{
				DirPath:           pt_src.Value,
				DirName:           dir.relativePath,
				ErrorMsg:          errors.New(errMsg),
				TraverserLocation: cca.fromTo.From(),
			})
			cca.IncrementSourceFolderEnumerationFailed()
			return err
		}

		// Create destination traverser for current directory
		if window == nil {
			st, err = InitResourceTraverser(st_src, stt.location, mainCtx, stt.options)
		}
		if err != nil {
			releaseSource()
			errMsg = fmt.Sprintf("SyncOrchestrator: Creating target traverser failed for dir %s: %s\n", st_src.Value, err)
			syncOrchestratorLog(common.LogError, errMsg)
			writeSyncErrToChannel(stt.options.ErrorChannel, SyncOrchErrorInfo{
				DirPath:           st_src.Value,
				DirName:           dir.relativePath,
				ErrorMsg:          errors.New(errMsg),
				TraverserLocation: cca.fromTo.To(),
			})
			cca.IncrementDestinationFolderEnumerationFailed()
			return err
		}

		// Create sync traverser for this directory
		stra := newSyncTraverser(enumerator, dir.relativePath, enumerator.objectComparator)

		sourceFilters := enumerator.filters
		targetFilters := enumerator.filters
		if enumerator.selection != nil {
			sourceFilters = ScopeSelectionFilters(enumerator.filters, stra.dir, true)
			targetFilters = ScopeSelectionFilters(enumerator.filters, stra.dir, false)
		}
		if pt != nil {
			if stats != nil {
				stageStart = time.Now()
			}
			err = pt.Traverse(noPreProccessor, stra.processor, sourceFilters)
			if stats != nil {
				stats.SourceNS.Add(time.Since(stageStart).Nanoseconds())
			}
		}
		if err == nil && enumerator.selection != nil {
			err = enumerator.selection.filter.CheckEnumeration(mainCtx)
		}
		releaseSource()
		if window != nil {
			if failure := errors.Join(err, window.failure(), mainCtx.Err()); failure != nil {
				return failure
			}
		}

		if err != nil {
			errMsg = fmt.Sprintf("SyncOrchestrator: primary traversal failed for dir %s : %s\n", pt_src.Value, err)
			syncOrchestratorLog(common.LogError, errMsg)
			writeSyncErrToChannel(ptt.options.ErrorChannel, SyncOrchErrorInfo{
				DirPath:           pt_src.Value,
				DirName:           dir.relativePath,
				ErrorMsg:          errors.New(errMsg),
				TraverserLocation: cca.fromTo.From(),
			})
			cca.IncrementSourceFolderEnumerationFailed()
			return err
		}

		// Flag to control whether we traverse the destination
		traverseDestination := true

		// Flag to check if destination exists
		// We will use the parent directory flag as the seed value to avoid redundant checks
		isDestinationPresent := dir.isPresentAtDestination
		finalize := true // Flag to control whether we finalize

		// Before proceeding, check if we need to enumerate the destination
		if enumerator.selection == nil && isDestinationPresent &&
			stra.shouldTrySkippingTargetTraversal(dir.changeTime, cca.deleteDestination) {
			// It is safe to use change time comparison to determine if the destination needs enumeration,
			// Enumerate all child objects of this directory in the indexer and check all of their change times.
			// If any of them is after the last successful sync, we need to enumerate the destination.
			// Otherwise, we can skip the destination enumeration and proceed with scheduling transfers.

			// For debugging:
			// fmt.Printf("Checking if destination enumeration for dir %s can be skipped.\n", st_src.Value)

			if changed, fileCount := stra.hasAnyChildChangedSinceLastSync(); !changed {
				err = stra.finalize(false) // false indicates we do not want to schedule transfers yet
				if err != nil {
					errMsg = fmt.Sprintf("SyncOrchestrator: Sync finalize to skip target enumeration failed for source dir %s.\n", pt_src.Value)
					syncOrchestratorLog(common.LogError, errMsg)
					writeSyncErrToChannel(ptt.options.ErrorChannel, SyncOrchErrorInfo{
						DirPath:           pt_src.Value,
						DirName:           dir.relativePath,
						ErrorMsg:          errors.New(errMsg),
						TraverserLocation: cca.fromTo.From(),
					})
					return err
				}

				// For debugging:
				// fmt.Printf("Skipping destination enumeration for dir %s.\n", st_src.Value)
				traverseDestination = false // No need to traverse destination if we are skipping it
				finalize = false            // No need to finalize as we are not scheduling transfers

				for range fileCount {
					// We can increment the count of not transferred files as well
					ptt.options.IncrementNotTransferred(common.EEntityType.File())
				}

				for range stra.sub_dirs {
					ptt.options.IncrementNotTransferred(common.EEntityType.Folder())
				}

				dstDirEnumerationSkippedBasedOnCTime.Add(1) // Increment skipped count based on ctime optimization
			}
		}

		if isDestinationPresent && traverseDestination {
			// Acquire target slot for target traversal
			if enableThrottling {
				if stats != nil {
					stageStart = time.Now()
				}
				err = semaphore.AcquireTargetSlot(mainCtx)
				if stats != nil {
					stats.TargetWaitNS.Add(time.Since(stageStart).Nanoseconds())
				}
				if err != nil {
					errMsg = fmt.Sprintf("Failed to acquire target slot for dir %s: %s", st_src.Value, err)
					syncOrchestratorLog(common.LogError, errMsg)
					return err
				}
			}

			dstDirEnumerating.Add(1) // Increment active destination directory count

			if stats != nil {
				stageStart = time.Now()
			}
			err = st.Traverse(noPreProccessor, stra.customComparator, targetFilters)
			if stats != nil {
				stats.TargetListNS.Add(time.Since(stageStart).Nanoseconds())
			}

			dstDirEnumerating.Add(-1) // Decrement active destination directory count

			// Release target slot after target traversal is complete
			if enableThrottling {
				semaphore.ReleaseTargetSlot()
			}

			if window != nil {
				// A missing directory is handled by the listing itself. Never
				// infer absence from error text or finalize an incomplete listing.
				if failure := errors.Join(err, window.failure(), mainCtx.Err()); failure != nil {
					return failure
				}
				isDestinationPresent = !window.destinationAbsent
			}
			if err != nil {
				errMsg = fmt.Sprintf("SyncOrchestrator: Secondary traversal failed for dir %s = %s\n", st_src.Value, err)
				traversalErr := err
				syncOrchestratorLog(common.LogError, errMsg)
				// Only report unexpected errors (404s are normal for new files)
				if IsDestinationNotFoundDuringSync(err) {
					isDestinationPresent = false // Destination not found
				} else {
					if enumerator.selection != nil {
						enumerator.selection.filter.RecordEnumerationFailure()
					}
					writeSyncErrToChannel(stt.options.ErrorChannel, SyncOrchErrorInfo{
						DirPath:           st_src.Value,
						DirName:           dir.relativePath,
						ErrorMsg:          errors.New(errMsg),
						TraverserLocation: cca.fromTo.To(),
					})

					cca.IncrementDestinationFolderEnumerationFailed()

					err = stra.finalize(false) // false indicates we do not want to schedule transfers yet
					if err != nil {
						errMsg = fmt.Sprintf("SyncOrchestrator: Failed to cleanup indexer object due to target traversal failure - %s. There may be unintended transfers.\n", pt_src.Value)
						syncOrchestratorLog(common.LogError, errMsg)
						writeSyncErrToChannel(ptt.options.ErrorChannel, SyncOrchErrorInfo{
							DirPath:           pt_src.Value,
							DirName:           dir.relativePath,
							ErrorMsg:          errors.New(errMsg),
							TraverserLocation: cca.fromTo.From(),
						})
						if enumerator.selection != nil || ptt.options.SourceSelection != nil {
							return errors.Join(traversalErr, err)
						}
						return err
					}

					if enumerator.selection != nil || ptt.options.SourceSelection != nil {
						return traversalErr
					}
					return err
				}
			}
		} else {
			cca.IncrementDestinationFolderEnumerationSkipped()
		}

		if finalize {

			// Complete processing for this directory and schedule transfers
			if stats != nil {
				stageStart = time.Now()
			}
			err = stra.finalize(true) // true indicates we want to schedule transfers
			if stats != nil {
				stats.ComparePlanNS.Add(time.Since(stageStart).Nanoseconds())
			}

			if err != nil {
				if window != nil {
					return err
				}
				errMsg = fmt.Sprintf("SyncOrchestrator: Sync finalize failed for source dir %s.\n", pt_src.Value)
				syncOrchestratorLog(common.LogError, errMsg)
				writeSyncErrToChannel(ptt.options.ErrorChannel, SyncOrchErrorInfo{
					DirPath:           pt_src.Value,
					DirName:           dir.relativePath,
					ErrorMsg:          errors.New(errMsg),
					TraverserLocation: cca.fromTo.From(),
				})
				return err
			}
		}

		// Enqueue discovered subdirectories for processing
		for _, sub_dir := range stra.sub_dirs {
			enqueueDir(minimalStoredObject{
				relativePath:           sub_dir.relativePath,
				changeTime:             sub_dir.changeTime,
				isPresentAtDestination: isDestinationPresent,
				sourceAbsent:           sub_dir.sourceAbsent,
			})
		}
		return nil
	}

	if enumerator.manifest != nil {
		return enumerator.crawlManifest(mainCtx, syncOneDir, parallelism)
	}

	srcIsDir := false
	var err error

	// verify that the traversers are targeting the same type of resources
	// Sync orchestrator supports only directory to directory sync. The similarity has
	// already been checked in InitEnumerator. Here we check if it is directory or not.
	if cca.fromTo.From() != common.ELocation.S3() {
		srcIsDir, err = enumerator.primaryTraverser.IsDirectory(true)

		if err != nil {
			syncOrchestratorLog(
				common.LogError,
				fmt.Sprintf("Failed to check if source is a directory. Err: %s", err))
			return err
		}
	} else {
		// XDM: s3Traverser.IsDirectory is failing for valid directories, skipping the check for S3
		srcIsDir = true
		syncOrchestratorLog(
			common.LogWarning,
			fmt.Sprintf("Assuming source - %s is a directory for S3", cca.source.Value), true)
	}

	if err != nil {
		syncOrchestratorLog(
			common.LogPanic,
			fmt.Sprintf("Failed to check if source is a directory. Err: %s", err))
		return err
	}

	if !srcIsDir {
		err = fmt.Errorf("source is not recognized as a directory")
		syncOrchestratorLog(common.LogPanic, fmt.Sprintf("Source is not recognized as a directory. Err: %s", err))
		return err
	}

	// Get the root object to start synchronization
	root, err := validateAndGetRootObject(cca.source.Value, cca.fromTo)
	if err != nil {
		syncOrchestratorLog(common.LogPanic, fmt.Sprintf("Root object creation failed: %s", err))
		return err
	}

	// Ensure proper cleanup in ALL scenarios (success, failure, cancellation)
	cleanupFunc := func() {
		// Always shutdown monitoring goroutines
		syncOrchestratorLog(common.LogInfo, fmt.Sprintf("Orchestrator exiting. Execution time: %v.", time.Since(startTime)), true)
	}
	defer cleanupFunc()

	// Start parallel crawling with specified concurrency
	// Draining joins crawler workers, including canceled workers, before callers
	// close the error channel. Never finalize a partially enumerated selection.
	filtered := enumerator.selection != nil || enumerator.primaryTraverserTemplate.options.SourceSelection != nil
	worker := func(dir parallel.Directory, enqueue func(parallel.Directory), _ func(parallel.DirectoryEntry, error)) error {
		return syncOneDir(mainCtx, enumerator, dir.(minimalStoredObject), enqueue)
	}
	for result := range parallel.Crawl(mainCtx, root, worker, parallelism) {
		if _, crawlErr := result.Item(); crawlErr != nil && err == nil && filtered {
			err = crawlErr
			cancel()
		}
	}
	if err != nil || mainCtx.Err() != nil {
		if !filtered && mainCtx.Err() != nil {
			return nil // Preserve the host's existing unfiltered cancellation handling.
		}
		return errors.Join(err, mainCtx.Err())
	}
	if enumerator.selection != nil {
		if err := enumerator.selection.filter.CheckEnumeration(mainCtx); err != nil {
			return err
		}
		if err := enumerator.primaryTraverserTemplate.options.SourceSelection.CheckEnumeration(mainCtx); err != nil {
			return err
		}
		return enumerator.finalize()
	}

	// Always try to finalize the enumerator. This will set cancellation complete and dispatch final part
	syncOrchestratorLog(common.LogInfo, "Finalizing enumerator.")
	finalizeErr := enumerator.finalize()
	if finalizeErr != nil {
		syncOrchestratorLog(common.LogPanic, fmt.Sprintf("Enumerator finalize failed: %v", finalizeErr))
		// If no previous error, use the finalize error
		if err == nil {
			err = finalizeErr
		}
	}

	return err
}

// custom logging function for the sync orchestrator
func syncOrchestratorLog(level common.LogLevel, toLog string, logToConsole ...bool) {
	var prefix string
	switch level {
	case common.LogError:
		prefix = "[ERROR] "
	case common.LogPanic:
		prefix = "[PANIC] "
	case common.LogInfo:
		prefix = "[INFO] "
	case common.LogDebug:
		prefix = "[DEBUG] "
	case common.LogWarning:
		prefix = "[WARNING] "
	default:
		prefix = "[INFO] "
	}
	toLog = prefix + toLog

	shouldLogToConsole := false
	if len(logToConsole) > 0 {
		shouldLogToConsole = logToConsole[0]
	}

	if azcopyScanningLogger != nil {
		// XDM: Log all messages at the error level as that is the log level set by Mover
		azcopyScanningLogger.Log(common.LogError, toLog)
	}

	if azcopyScanningLogger == nil || shouldLogToConsole {
		toLog = "[AzCopy] " + toLog
		switch level {
		case common.LogError, common.LogPanic, common.LogWarning:
			glcm.Warn(toLog)
		case common.LogInfo:
			glcm.Info(toLog)
		default:
			glcm.Info(toLog)
		}
	}
}
