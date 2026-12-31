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

package traverser

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/url"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/service"
	"github.com/Azure/azure-storage-azcopy/v10/common/enum"
	"github.com/Azure/azure-storage-azcopy/v10/common/parallel"
	"github.com/Azure/azure-storage-azcopy/v10/common/ternary"
	"github.com/Azure/azure-storage-azcopy/v10/ste"

	"github.com/pkg/errors"

	"github.com/Azure/azure-storage-azcopy/v10/common"
	"github.com/Azure/azure-storage-azcopy/v10/common/buildmode"
)

// allow us to iterate through a path pointing to the blob endpoint
type BlobTraverser struct {
	RawURL        string
	ServiceClient *service.Client
	ctx           context.Context
	recursive     bool

	// parallel listing employs the hierarchical listing API which is more expensive
	// cx should have the option to disable this optimization for the sake of saving costs
	ParallelListing    bool
	FlatListingEnabled bool

	// a generic function to notify that a new stored object has been enumerated
	incrementEnumerationCounter enumerationCounterFunc

	s2sPreserveSourceTags bool

	cpkOptions common.CpkOptions

	preservePermissions common.PreservePermissionsOption

	include common.BlobTraverserIncludeOption

	isDFS bool

	includeRoot      bool
	destResourceType *common.Location

	errorChannel                chan<- TraverserErrorItemInfo
	incrementEnumerationFailure func(common.EntityType)

	// isSyncDestination indicates this traverser is enumerating the destination side of a sync job.
	isSyncDestination  bool
	suppressCrawlStats bool

	// failOnLookupError: see InitResourceTraverserOptions.failOnSingleBlobLookupError.
	failOnLookupError bool

	// includeDirectoryOrPrefix is used to determine if we should enqueue directories or prefixes
	// in the traversal process. If true, prefixes will be enqueued as well even if location
	// is not folder aware.
	includeDirectoryOrPrefix bool

	// selfOnly stops Traverse after the entity the root URL names, without
	// listing anything under it. Set by TraverseSelf.
	selfOnly bool

	// cacheLookup reuses the first getPropertiesIfSingleBlob result; see
	// InitResourceTraverserOptions.cacheSingleBlobLookup.
	cacheLookup bool
	lookup      *singleBlobLookup
}

var _ selfTraverser = (*BlobTraverser)(nil)

// TraverseSelf enumerates only the entity the traverser's root names: the
// blob, or the directory itself (a folder, when directory stubs are
// included), never the directory's contents. Implements selfTraverser.
func (t *BlobTraverser) TraverseSelf(preprocessor objectMorpher, processor ObjectProcessor, filters []ObjectFilter) error {
	self := *t
	self.selfOnly = true
	return self.Traverse(preprocessor, processor, filters)
}

// ErrorFileInfo holds information about files and folders that failed enumeration.
type ErrorBlobInfo struct {
	BlobPath             string
	BlobSize             int64
	BlobName             string
	BlobLastModifiedTime time.Time
	Error                error
	Dir                  bool
}

// Compile-time check to ensure ErrorFileInfo implements TraverserErrorItemInfo
var _ TraverserErrorItemInfo = (*ErrorBlobInfo)(nil)

// START - Implementing methods defined in TraverserErrorItemInfo

func (e ErrorBlobInfo) FullPath() string {
	return e.BlobPath
}

func (e ErrorBlobInfo) Name() string {
	return e.BlobName
}

func (e ErrorBlobInfo) Size() int64 {
	return e.BlobSize
}

func (e ErrorBlobInfo) LastModifiedTime() time.Time {
	return e.BlobLastModifiedTime
}

func (e ErrorBlobInfo) IsDir() bool {
	return e.Dir
}

func (e ErrorBlobInfo) ErrorMessage() error {
	return e.Error
}

func (e ErrorBlobInfo) Location() common.Location {
	return common.ELocation.Blob()
}

// END - Implementing methods defined in TraverserErrorItemInfo

// destIsBlobFS reports whether the destination is a BlobFS (HNS) endpoint.
// Returns false when destResourceType is nil, since the container-root ACL path
// only succeeds against an explicitly-known HNS destination.
func (t *BlobTraverser) destIsBlobFS() bool {
	return t.destResourceType != nil && *t.destResourceType == common.ELocation.BlobFS()
}

var NonErrorDirectoryStubOverlappable = errors.New("The directory stub exists, and can overlap.")

func (t *BlobTraverser) IsDirectory(isSource bool) (isDirectory bool, err error) {
	isDirDirect := UrlIsContainerOrVirtualDirectory(t.RawURL)

	blobURLParts, err := blob.ParseURL(t.RawURL)
	if err != nil {
		return false, err
	}

	// Skip the single blob check if we're checking a destination.
	// This is an individual exception for blob because blob supports virtual directories and blobs sharing the same name.
	// On HNS accounts, we would still perform this test. The user may have provided directory name without path-separator
	if isDirDirect { // a container or a path ending in '/' is always directory
		if blobURLParts.ContainerName != "" && blobURLParts.BlobName == "" {
			// If it's a container, let's ensure that container exists. Listing is a safe assumption to be valid, because how else would we enumerate?
			containerClient := t.ServiceClient.NewContainerClient(blobURLParts.ContainerName)
			_, err = listBlobsWithRetry(t.ctx, func(ctx context.Context) (container.ListBlobsFlatResponse, error) {
				return containerClient.NewListBlobsFlatPager(nil).NextPage(ctx)
			})

			if bloberror.HasCode(err, bloberror.AuthorizationPermissionMismatch) {
				// Maybe we don't have the ability to list? Can we get container properties as a fallback?
				_, propErr := containerClient.GetProperties(t.ctx, nil)
				err = ternary.Iff(propErr == nil, nil, err)
			}
		}

		return true, err
	}
	if !isSource && !t.isDFS {
		// destination on blob endpoint. If it does not end in '/' it is a file
		return false, nil
	}

	// All sources and DFS-destinations we'll look further
	// This call is fine, because there is no trailing / here-- If there's a trailing /, this is surely referring
	_, _, isDirStub, _, blobErr := t.getPropertiesIfSingleBlob()

	// We know for sure this is a single blob still, let it walk on through to the traverser.
	if bloberror.HasCode(blobErr, bloberror.BlobUsesCustomerSpecifiedEncryption) {
		return false, nil
	}

	if blobErr == nil {
		return isDirStub, nil
	}

	containerClient := t.ServiceClient.NewContainerClient(blobURLParts.ContainerName)
	searchPrefix := strings.TrimSuffix(blobURLParts.BlobName, common.AZCOPY_PATH_SEPARATOR_STRING) + common.AZCOPY_PATH_SEPARATOR_STRING
	maxResults := int32(1)
	resp, err := listBlobsWithRetry(t.ctx, func(ctx context.Context) (container.ListBlobsFlatResponse, error) {
		return containerClient.NewListBlobsFlatPager(&container.ListBlobsFlatOptions{Prefix: &searchPrefix, MaxResults: &maxResults}).NextPage(ctx)
	})
	if err != nil {
		if t.ctx.Err() != nil {
			return false, t.ctx.Err()
		}
		if common.AzcopyScanningLogger != nil {
			msg := fmt.Sprintf("Failed to check if the destination is a folder or a file (Azure Files). Assuming the destination is a file: %s", err)
			common.AzcopyScanningLogger.Log(common.LogError, msg)
		}
		return false, nil
	}

	if len(resp.Segment.BlobItems) == 0 {
		// Not a directory, but there was also no file on site. Therefore, there's nothing.
		return false, errors.New(common.FILE_NOT_FOUND)
	}

	return true, nil
}

// singleBlobLookup is one result of lookupSingleBlob.
type singleBlobLookup struct {
	response  *blob.GetPropertiesResponse
	isBlob    bool
	isDirStub bool
	blobName  string
	err       error
}

// getPropertiesIfSingleBlob reads the properties of the blob the root URL
// names, if there is one. With cacheLookup set the first result is reused,
// so IsDirectory followed by Traverse costs one request instead of two.
func (t *BlobTraverser) getPropertiesIfSingleBlob() (response *blob.GetPropertiesResponse, isBlob bool, isDirStub bool, blobName string, err error) {
	if t.cacheLookup && t.lookup != nil {
		l := t.lookup
		return l.response, l.isBlob, l.isDirStub, l.blobName, l.err
	}
	response, isBlob, isDirStub, blobName, err = t.lookupSingleBlob()
	if t.cacheLookup && t.ctx.Err() == nil {
		t.lookup = &singleBlobLookup{response: response, isBlob: isBlob, isDirStub: isDirStub, blobName: blobName, err: err}
	}
	return response, isBlob, isDirStub, blobName, err
}

func (t *BlobTraverser) lookupSingleBlob() (response *blob.GetPropertiesResponse, isBlob bool, isDirStub bool, blobName string, err error) {
	// trim away the trailing slash before we check whether it's a single blob
	// so that we can detect the directory stub in case there is one
	blobURLParts, err := blob.ParseURL(t.RawURL)
	if err != nil {
		return nil, false, false, "", err
	}

	if blobURLParts.BlobName == "" {
		// This is a container, which needs to be given a proper listing.
		return nil, false, false, "", nil
	}

	/*
		If the user specified a trailing /, they may mean:
		A) `folder/` with `hdi_isfolder`, this is intentional.
		B) `folder` with `hdi_isfolder`
		C) a virtual directory with children, but no stub
	*/

retry:
	blobClient, err := createBlobClientFromServiceClient(blobURLParts, t.ServiceClient)
	if err != nil {
		return nil, false, false, blobURLParts.BlobName, err
	}
	cpkInfo, err := t.cpkOptions.GetCPKInfo()
	if err != nil {
		return nil, false, false, blobURLParts.BlobName, err
	}
	props, err := blobClient.GetProperties(t.ctx, &blob.GetPropertiesOptions{CPKInfo: cpkInfo})

	if err != nil && strings.HasSuffix(blobURLParts.BlobName, common.AZCOPY_PATH_SEPARATOR_STRING) {
		// Trim & retry, maybe the directory stub is DFS style.
		blobURLParts.BlobName = strings.TrimSuffix(blobURLParts.BlobName, common.AZCOPY_PATH_SEPARATOR_STRING)
		goto retry
	} else if err == nil {
		// We found the target blob, great! Let's return the details.
		isDir := DoesBlobRepresentAFolder(props.Metadata)
		return &props, !isDir, isDir, blobURLParts.BlobName, nil
	}

	// We found nothing.
	return nil, false, false, "", err
}

func (t *BlobTraverser) getBlobTags() (common.BlobTags, error) {
	blobURLParts, err := blob.ParseURL(t.RawURL)
	if err != nil {
		return nil, err
	}
	blobURLParts.BlobName = strings.TrimSuffix(blobURLParts.BlobName, common.AZCOPY_PATH_SEPARATOR_STRING)

	// perform the check
	blobClient, err := createBlobClientFromServiceClient(blobURLParts, t.ServiceClient)
	if err != nil {
		return nil, err
	}
	blobTagsMap := make(common.BlobTags)
	blobGetTagsResp, err := blobClient.GetTags(t.ctx, nil)
	if err != nil {
		return blobTagsMap, err
	}

	for _, blobTag := range blobGetTagsResp.BlobTagSet {
		blobTagsMap[url.QueryEscape(*blobTag.Key)] = url.QueryEscape(*blobTag.Value)
	}
	return blobTagsMap, nil
}

func (t *BlobTraverser) Traverse(preprocessor objectMorpher, processor ObjectProcessor, filters []ObjectFilter) (err error) {
	blobURLParts, err := blob.ParseURL(t.RawURL)
	if err != nil {
		return err
	}

	// check if the url points to a single blob
	blobProperties, isBlob, isDirStub, blobName, err := t.getPropertiesIfSingleBlob()

	var respErr *azcore.ResponseError
	if err != nil && t.failOnLookupError &&
		!(errors.As(err, &respErr) && respErr.StatusCode == http.StatusNotFound) {
		return fmt.Errorf("cannot get properties of blob %s: %w", blobURLParts.BlobName, err)
	}

	if errors.As(err, &respErr) {
		errorBlobInfo := ErrorBlobInfo{
			BlobPath: blobURLParts.BlobName,
			Error:    err,
		}

		// Don't error out unless it's a CPK error just yet
		// If it's a CPK error, we know it's a single blob and that we can't get the properties on it anyway.
		if respErr.ErrorCode == string(bloberror.BlobUsesCustomerSpecifiedEncryption) {
			countScanErrorAndSendToErrorChannel(t.ctx, t.errorChannel, t.incrementEnumerationFailure, errorBlobInfo)
			return errors.New("this blob uses customer provided encryption keys (CPK). At the moment, AzCopy does not support CPK-encrypted blobs. " +
				"If you wish to make use of this blob, we recommend using one of the Azure Storage SDKs")
		}
		if respErr.RawResponse == nil {
			countScanErrorAndSendToErrorChannel(t.ctx, t.errorChannel, t.incrementEnumerationFailure, errorBlobInfo)
			return fmt.Errorf("cannot list files due to reason %w", respErr)
		} else if respErr.StatusCode == 403 { // Some nature of auth error-- Whatever the user is pointing at, they don't have access to, regardless of whether it's a file or a dir stub.
			countScanErrorAndSendToErrorChannel(t.ctx, t.errorChannel, t.incrementEnumerationFailure, errorBlobInfo)
			return fmt.Errorf("cannot list files due to reason %w", respErr)
		} else if t.isSyncDestination && t.isDFS && respErr.StatusCode == 404 {
			// If this is a sync destination traversal and we get a 404, it means the blob doesn't exist
			// in the destination. We need to explicitly return the error so the sync orchestrator
			// can handle it gracefully (e.g. set isDestinationPresent = false).
			return fmt.Errorf("blob %s not found in destination. Err %s", blobName, respErr)
		}
	}

	// schedule the blob in two cases:
	// 	1. either we are targeting a single blob and the URL wasn't explicitly pointed to a virtual dir
	//	2. either we are scanning recursively with includeDirectoryStubs set to true,
	//	   then we add the stub blob that represents the directory
	if (isBlob && !strings.HasSuffix(blobURLParts.BlobName, common.AZCOPY_PATH_SEPARATOR_STRING)) ||
		(t.include.DirStubs() && isDirStub && t.recursive) {
		// sanity checking so highlighting doesn't highlight things we're not worried about.
		if blobProperties == nil {
			panic("isBlob should never be set if getting properties is an error")
		}

		if common.AzcopyScanningLogger != nil {
			common.AzcopyScanningLogger.Log(common.LogDebug, "Detected the root as a blob.")
			common.AzcopyScanningLogger.Log(common.LogDebug, fmt.Sprintf("Root entity type: %s", GetEntityType(blobProperties.Metadata)))
		}

		relPath := ""
		if strings.HasSuffix(blobName, "/") {
			relPath = "\x00" // Because the ste will trim the / suffix from our source, or we may not already have it.
		}

		blobPropsAdapter := BlobPropertiesResponseAdapter{blobProperties}
		storedObject := NewStoredObject(
			preprocessor,
			getObjectNameOnly(blobName),
			relPath,
			GetEntityType(blobPropsAdapter.Metadata),
			blobPropsAdapter.LastModified(),
			blobPropsAdapter.ContentLength(),
			blobPropsAdapter,
			blobPropsAdapter,
			blobPropsAdapter.Metadata,
			blobURLParts.ContainerName,
		)
		storedObject.tryUpdateTimestampsFromMetadata(blobPropsAdapter.Metadata)

		if t.s2sPreserveSourceTags {
			blobTagsMap, err := t.getBlobTags()
			if err != nil {
				// An error, not a panic: a canceled job, throttling or a missing
				// tag-read permission is an ordinary enumeration failure.
				return fmt.Errorf("cannot get tags of blob %s: %w", blobURLParts.BlobName, err)
			}
			if len(blobTagsMap) > 0 {
				storedObject.BlobTags = blobTagsMap
			}
		}

		err := ProcessIfPassedFilters(filters, storedObject, processor)
		_, err = getProcessingError(err)
		t.countProcessedObject(storedObject, storedObject.EntityType, err)

		// short-circuit if we don't have anything else to scan and permanent delete is not on
		if !t.include.Deleted() && (isBlob || err != nil) {
			return err
		}
	} else if blobURLParts.BlobName == "" && (t.preservePermissions.IsTruthy() || (t.isDFS && t.destIsBlobFS())) {
		// If the root is a container and we're copying "folders", we should persist the ACLs there too.
		// For DFS, include the container root only when the destination is BlobFS — the container-root
		// ACL path (blobFolderSender.SetContainerACL) hardcodes the DFS endpoint, so only HNS→HNS can
		// actually land the ACL
		if common.AzcopyScanningLogger != nil {
			common.AzcopyScanningLogger.Log(common.LogDebug, "Detected the root as a container.")
		}

		storedObject := NewStoredObject(
			preprocessor,
			"",
			"",
			common.EEntityType.Folder(),
			time.Now(),
			0,
			NoContentProps,
			NoBlobProps,
			common.Metadata{},
			blobURLParts.ContainerName,
		)

		err := ProcessIfPassedFilters(filters, storedObject, processor)
		_, err = getProcessingError(err)
		t.countProcessedObject(storedObject, common.EEntityType.Folder(), err)
		if err != nil {
			return err
		}
	} else if blobURLParts.BlobName != "" && isDirStub && t.isDFS && t.includeRoot {
		// Handle enumerating folder roots for BlobFS (HNS enabled only)
		var dirName string
		if strings.HasSuffix(blobURLParts.BlobName, common.AZCOPY_PATH_SEPARATOR_STRING) {
			dirName = strings.TrimSuffix(blobURLParts.BlobName, common.AZCOPY_PATH_SEPARATOR_STRING)
		}
		if common.AzcopyScanningLogger != nil {
			common.AzcopyScanningLogger.Log(common.LogDebug, fmt.Sprintf("Detected the root as a folder %s.", dirName))
		}

		// Use props from previous call to create the root object
		if blobProperties != nil && DoesBlobRepresentAFolder(blobProperties.Metadata) {
			dirPropsAdapter := BlobPropertiesResponseAdapter{blobProperties}
			storedObject := NewStoredObject(
				preprocessor,
				"", // empty for root
				"", // empty for root
				common.EEntityType.Folder(),
				dirPropsAdapter.LastModified(),
				0, // folders have no size
				dirPropsAdapter,
				dirPropsAdapter,
				dirPropsAdapter.Metadata,
				blobURLParts.ContainerName,
			)

			err = ProcessIfPassedFilters(filters, storedObject, processor)
			_, err = getProcessingError(err)
			t.countProcessedObject(storedObject, common.EEntityType.Folder(), err)
			if err != nil {
				return err
			}
		}
	}

	if t.selfOnly {
		return nil
	}

	// get the container URL so that we can list the blobs
	containerClient := t.ServiceClient.NewContainerClient(blobURLParts.ContainerName)

	// get the search prefix to aid in the listing
	// example: for a url like https://test.blob.core.windows.net/test/foo/bar/bla
	// the search prefix would be foo/bar/bla
	searchPrefix := blobURLParts.BlobName

	// append a slash if it is not already present
	// example: foo/bar/bla becomes foo/bar/bla/ so that we only list children of the virtual directory
	if searchPrefix != "" && !strings.HasSuffix(searchPrefix, common.AZCOPY_PATH_SEPARATOR_STRING) && !t.include.Snapshots() && !t.include.Deleted() {
		searchPrefix += common.AZCOPY_PATH_SEPARATOR_STRING
	}

	// as a performance optimization, get an extra prefix to do pre-filtering. It's typically the start portion of a blob name.
	extraSearchPrefix := FilterSet(filters).GetEnumerationPreFilter(t.recursive)

	if t.ParallelListing {
		return t.ParallelList(containerClient, blobURLParts.ContainerName, searchPrefix, extraSearchPrefix, preprocessor, processor, filters)
	}

	return t.serialList(containerClient, blobURLParts.ContainerName, searchPrefix, extraSearchPrefix, preprocessor, processor, filters)
}

// countProcessedObject counts a successfully processed object as scanned. A failed one is counted as a failure,
// which also counts it as scanned, and is sent to the error channel.
func (t *BlobTraverser) countProcessedObject(object StoredObject, entityType common.EntityType, processErr error) {
	if processErr != nil {
		countScanErrorAndSendToErrorChannel(t.ctx, t.errorChannel, t.incrementEnumerationFailure, ErrorBlobInfo{
			BlobName:             object.Name,
			BlobPath:             object.RelativePath,
			BlobLastModifiedTime: object.LastModifiedTime,
			Dir:                  entityType == common.EEntityType.Folder(),
			Error:                processErr})
		return
	}
	if t.incrementEnumerationCounter != nil {
		t.incrementEnumerationCounter(entityType, common.SymlinkHandlingType(0), common.DefaultHardlinkHandlingType)
	}
}

func (t *BlobTraverser) ParallelList(containerClient *container.Client, containerName string, searchPrefix string,
	extraSearchPrefix string, preprocessor objectMorpher, processor ObjectProcessor, filters []ObjectFilter) error {
	emptyPrefix := true
	workerContext, cancelWorkers := context.WithCancel(t.ctx)
	defer cancelWorkers()

	// Define how to enumerate its contents
	// This func must be thread safe/goroutine safe
	enumerateOneDir := func(dir parallel.Directory, enqueueDir func(parallel.Directory), enqueueOutput func(parallel.DirectoryEntry, error)) error {
		currentDirPath := dir.(string)

		options := &container.ListBlobsHierarchyOptions{
			Prefix:  &currentDirPath,
			Include: container.ListBlobsInclude{Metadata: true, Tags: t.s2sPreserveSourceTags, Deleted: t.include.Deleted(), Snapshots: t.include.Snapshots(), Versions: t.include.Versions()},
		}
		var marker *string

		// The traverser emits objects in raw service order (files and sub-dirs as the hierarchy
		// listing returns them) via enqueueOutput. Any ordering the streaming merge-join needs is
		// done in its own producer (folders-only heap), so the traverser does no per-page sorting.

		for {
			options.Marker = marker
			lResp, err := listBlobsWithRetry(workerContext, func(ctx context.Context) (container.ListBlobsHierarchyResponse, error) {
				return containerClient.NewListBlobsHierarchyPager("/", options).NextPage(ctx)
			})
			if err != nil {
				return fmt.Errorf("cannot list files due to reason %w", err)
			}
			emptyPrefix = emptyPrefix && len(lResp.Segment.BlobPrefixes) == 0 && len(lResp.Segment.BlobItems) == 0
			// queue up the sub virtual directories if recursive is true or if enqueueDirorPrefix is true
			if t.recursive || t.includeDirectoryOrPrefix {
				for _, virtualDir := range lResp.Segment.BlobPrefixes {
					if t.recursive {
						enqueueDir(*virtualDir.Name)
						if common.AzcopyScanningLogger != nil {
							common.AzcopyScanningLogger.Log(common.LogDebug, fmt.Sprintf("Enqueuing sub-directory %s for enumeration.", *virtualDir.Name))
						}
					}

					enqueuedDirAsOutput := false // Reset the flag for each directory processed

					// TODO: shnayak to check the impact of removing t.includeDirectoryOrPrefix for OnPrem scenario.
					if t.include.DirStubs() {
						// try to get properties on the directory itself, since it's not listed in BlobItems
						dName := strings.TrimSuffix(*virtualDir.Name, common.AZCOPY_PATH_SEPARATOR_STRING)
						blobClient := containerClient.NewBlobClient(dName)
					altNameCheck:
						pResp, err := blobClient.GetProperties(t.ctx, nil)
						if err == nil {
							if !DoesBlobRepresentAFolder(pResp.Metadata) { // We've picked up on a file *named* the folder, not the folder itself. Does folder/ exist?
								if !strings.HasSuffix(dName, "/") {
									blobClient = containerClient.NewBlobClient(dName + common.AZCOPY_PATH_SEPARATOR_STRING) // Tack on the path separator, check.
									dName += common.AZCOPY_PATH_SEPARATOR_STRING
									goto altNameCheck // "foo" is a file, what about "foo/"?
								}

								goto skipDirAdd // We shouldn't add a blob that isn't a folder as a folder. You either have the folder metadata, or you don't.
							}

							pbPropAdapter := BlobPropertiesResponseAdapter{&pResp}
							folderRelativePath := strings.TrimPrefix(dName, searchPrefix)

							storedObject := NewStoredObject(
								preprocessor,
								getObjectNameOnly(dName),
								folderRelativePath,
								common.EEntityType.Folder(),
								pbPropAdapter.LastModified(),
								pbPropAdapter.ContentLength(),
								pbPropAdapter,
								pbPropAdapter,
								pbPropAdapter.Metadata,
								containerName,
							)
							storedObject.tryUpdateTimestampsFromMetadata(pbPropAdapter.Metadata)

							if t.s2sPreserveSourceTags {
								tResp, err := blobClient.GetTags(t.ctx, nil)

								if err == nil {
									blobTagsMap := common.BlobTags{}
									for _, blobTag := range tResp.BlobTagSet {
										blobTagsMap[url.QueryEscape(*blobTag.Key)] = url.QueryEscape(*blobTag.Value)
									}
									storedObject.BlobTags = blobTagsMap
								}
							}

							enqueueOutput(storedObject, err)
							enqueuedDirAsOutput = true
						} else {
							// There was nothing there, but is there folder/?
							if !strings.HasSuffix(dName, "/") {
								blobClient = containerClient.NewBlobClient(dName + common.AZCOPY_PATH_SEPARATOR_STRING) // Tack on the path separator, check.
								dName += common.AZCOPY_PATH_SEPARATOR_STRING
								goto altNameCheck // "foo" is a file, what about "foo/"?
							}
						}
					skipDirAdd:
					}

					if t.includeDirectoryOrPrefix && !enqueuedDirAsOutput {
						// For HNS accounts, we will include the virtual directory as a stub if it does not have a blob with the folder metadata in the above section.
						// However, for non-HNS accounts, we will not enqueue the virtual directory as a stub if it does not have a blob with the folder metadata.
						//
						// If we didn't enqueue the directory, it means that it is a non-HNS account and we didn't find a blob with the folder metadata.
						// We still want to enqueue the virtual directory as a stub, so that we can compare it with the source during local -> blob sync.
						// This blob prefix enqueue is necessary to track extra objects in target during mirror sync
						// operations, so that we can delete them if they are not present in source.
						// Note: We can skip this if deleteDestination is set to false but we don't have that option for blob traverser.
						dName := strings.TrimSuffix(*virtualDir.Name, common.AZCOPY_PATH_SEPARATOR_STRING)
						folderRelativePath := strings.TrimPrefix(dName, searchPrefix)
						storedObject := NewStoredObject(
							preprocessor,
							getObjectNameOnly(dName),
							folderRelativePath,
							common.EEntityType.Folder(),
							time.Time{},
							0,
							NoContentProps,
							NoBlobProps,
							NoMetadata,
							containerName,
						)
						storedObject.IsVirtualPrefix = true
						enqueueOutput(storedObject, err)
					}
				}
			}

			// process the blobs returned in this result segment
			for _, blobInfo := range lResp.Segment.BlobItems {
				// if the blob represents a hdi folder, then skip it
				if DoesBlobRepresentAFolder(blobInfo.Metadata) {
					continue
				}

				storedObject := t.createStoredObjectForBlob(preprocessor, blobInfo, strings.TrimPrefix(*blobInfo.Name, searchPrefix), containerName)

				// edge case, blob name happens to be the same as root and ends in /
				if storedObject.RelativePath == "" && strings.HasSuffix(storedObject.Name, "/") {
					storedObject.RelativePath = "\x00" // Short circuit, letting the backend know we *really* meant root/.
				}

				if t.s2sPreserveSourceTags && blobInfo.BlobTags != nil {
					blobTagsMap := common.BlobTags{}
					for _, blobTag := range blobInfo.BlobTags.BlobTagSet {
						blobTagsMap[url.QueryEscape(*blobTag.Key)] = url.QueryEscape(*blobTag.Value)
					}
					storedObject.BlobTags = blobTagsMap
				}

				enqueueOutput(storedObject, nil)
			}

			// if debug mode is on, note down the result, this is not going to be fast
			if common.AzcopyScanningLogger != nil && common.AzcopyScanningLogger.ShouldLog(common.LogDebug) {
				tokenValue := "NONE"
				if marker != nil {
					tokenValue = *marker
				}

				var vdirListBuilder strings.Builder
				for _, virtualDir := range lResp.Segment.BlobPrefixes {
					fmt.Fprintf(&vdirListBuilder, " %s,", *virtualDir.Name)
				}
				var fileListBuilder strings.Builder
				for _, blobInfo := range lResp.Segment.BlobItems {
					fmt.Fprintf(&fileListBuilder, " %s,", *blobInfo.Name)
				}
				msg := fmt.Sprintf("Enumerating %s with token %s. Sub-dirs:%s Files:%s", currentDirPath,
					tokenValue, vdirListBuilder.String(), fileListBuilder.String())
				common.AzcopyScanningLogger.Log(common.LogDebug, msg)
			}
			marker = lResp.NextMarker
			if marker == nil || *marker == "" {
				break
			}
		}
		return nil
	}

	// initiate parallel scanning, starting at the root path
	// Random dequeue is only used for mover-high-perf Blob/BlobFS<->Blob/BlobFS transfers: it helps
	// avoid partition hotspotting when writing to Azure Blob Storage. The source side here is always
	// Blob or BlobFS (this is the blob traverser); check the destination side too so we don't affect
	// Blob/BlobFS -> Local, File, S3, etc.
	randomDequeue := buildmode.HighPerf() && t.destResourceType != nil &&
		(*t.destResourceType == common.ELocation.Blob() || *t.destResourceType == common.ELocation.BlobFS())
	cCrawled, crawlStats := parallel.CrawlWithStats(workerContext, searchPrefix+extraSearchPrefix, enumerateOneDir, EnumerationParallelism,
		parallel.CrawlOptions{RandomDequeue: randomDequeue, MaxQueueDirectories: ResolveHighPerfMaxQueueDirs()})
	if !t.suppressCrawlStats {
		stopStats := StartBlobCrawlStats(workerContext, crawlStats, EnumerationParallelism, randomDequeue)
		defer stopStats()
	}
	for x := range cCrawled {
		item, workerError := x.Item()
		if workerError != nil {
			// The sync orchestrator treats a destination path whose name the target rejects as not present
			// and lets its transfers fail individually, so it is not reported as a scan failure here.
			if t.isSyncDestination && !t.recursive && bloberror.HasCode(workerError, bloberror.InvalidResourceName) {
				if common.AzcopyScanningLogger != nil {
					common.AzcopyScanningLogger.Log(common.LogInfo,
						fmt.Sprintf("Sync destination path %s is not a valid name on the target; treating it as not present: %v", searchPrefix, workerError))
				}
				return workerError
			}
			countScanErrorAndSendToErrorChannel(t.ctx, t.errorChannel, t.incrementEnumerationFailure, ErrorBlobInfo{Error: workerError, Dir: true})
			return workerError
		}

		object := item.(StoredObject)

		processErr := ProcessIfPassedFilters(filters, object, processor)
		_, processErr = getProcessingError(processErr)
		if processErr != nil {
			countScanErrorAndSendToErrorChannel(t.ctx, t.errorChannel, t.incrementEnumerationFailure, ErrorBlobInfo{
				BlobName:             object.Name,
				BlobPath:             object.RelativePath,
				BlobLastModifiedTime: object.LastModifiedTime,
				Dir:                  object.EntityType == common.EEntityType.Folder(),
				Error:                processErr})
			return processErr
		}

		// A failed entity is counted as scanned by the failure callback, so only successes are counted here.
		if t.incrementEnumerationCounter != nil {
			if UseSyncOrchestrator && !object.IsVirtualPrefix {
				t.incrementEnumerationCounter(object.EntityType, common.SymlinkHandlingType(0), common.DefaultHardlinkHandlingType)
			} else if !UseSyncOrchestrator {
				// XDM: Retaining the old behavior but this seems like a bug.
				t.incrementEnumerationCounter(common.EEntityType.File(), common.SymlinkHandlingType(0), common.DefaultHardlinkHandlingType)
			}
		}
	}

	if t.isSyncDestination && !t.isDFS && emptyPrefix {
		// In case of sync destination traversal, we want to let the orchestrator know that the prefix was not found
		// for a flat blob destination. This will help in optimizing the sync process by avoiding redundant
		// target traversals.
		return fmt.Errorf("blob %s not found in destination. Err %s", t.RawURL, bloberror.BlobNotFound)
	}

	return nil
}

func logBlobCrawlStats(message string) {
	common.GetLifecycleMgr().Info("[AzCopy] [INFO] " + message)
}

func StartBlobCrawlStats(ctx context.Context, stats *parallel.CrawlStats, parallelism int, randomDequeue bool) func() {
	if !buildmode.HighPerf() {
		return func() {}
	}
	logBlobCrawlStats(fmt.Sprintf(
		"[CrawlConfig] mode=blob-parallel, crawlParallelism=%d, maxQueueDirectories=%d, randomDequeue=%t; queue limit is a worker-shedding threshold, not a hard queue or memory cap",
		parallelism, stats.MaxQueueDirectories, randomDequeue))
	statsCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(time.Minute)
		defer ticker.Stop()
		logStats := func(final bool) {
			logBlobCrawlStats(fmt.Sprintf(
				"[CrawlStats] mode=blob-parallel, activeWorkers=%d/%d, queuedDirs=%d, goroutines=%d, maxQueueDirectories=%d, peakQueuedDirs=%d, final=%t",
				atomic.LoadInt64(&stats.ActiveWorkers), parallelism, atomic.LoadInt64(&stats.QueuedDirs),
				runtime.NumGoroutine(), stats.MaxQueueDirectories, atomic.LoadInt64(&stats.PeakQueuedDirs), final))
		}
		for {
			select {
			case <-statsCtx.Done():
				logStats(true)
				return
			case <-ticker.C:
				logStats(false)
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}
}

func GetEntityType(metadata map[string]*string) common.EntityType {
	// Note: We are just checking keys here, not their corresponding values. Is that safe?
	safeMetadata := &common.SafeMetadata{
		Metadata: metadata,
	}
	if folderValue, isFolder := safeMetadata.TryRead(common.POSIXFolderMeta); isFolder && folderValue != nil && strings.ToLower(*folderValue) == "true" {
		return common.EEntityType.Folder()
	} else if symlinkValue, isSymlink := safeMetadata.TryRead(common.POSIXSymlinkMeta); isSymlink && symlinkValue != nil && strings.ToLower(*symlinkValue) == "true" {
		return common.EEntityType.Symlink()
	}
	return common.EEntityType.File()
}

func (t *BlobTraverser) createStoredObjectForBlob(preprocessor objectMorpher, blobInfo *container.BlobItem, relativePath string, containerName string) StoredObject {
	adapter := blobPropertiesAdapter{blobInfo.Properties}

	if common.AzcopyScanningLogger != nil {
		common.AzcopyScanningLogger.Log(common.LogDebug, fmt.Sprintf("Blob %s entity type: %s", relativePath, GetEntityType(blobInfo.Metadata)))
	}

	object := NewStoredObject(
		preprocessor,
		getObjectNameOnly(*blobInfo.Name),
		relativePath,
		GetEntityType(blobInfo.Metadata),
		adapter.LastModified(),
		*adapter.BlobProperties.ContentLength,
		adapter,
		adapter, // adapter satisfies both interfaces
		blobInfo.Metadata,
		containerName,
	)
	object.tryUpdateTimestampsFromMetadata(blobInfo.Metadata)

	object.blobDeleted = ternary.IffNotNil(blobInfo.Deleted, false)
	if t.include.Deleted() && t.include.Snapshots() {
		object.BlobSnapshotID = ternary.IffNotNil(blobInfo.Snapshot, "")
	} else if t.include.Versions() && blobInfo.VersionID != nil {
		object.BlobVersionID = ternary.IffNotNil(blobInfo.VersionID, "")
	}
	return object
}

type flatListPoolKey struct{}

// Only requests carrying a flat-page context use the isolated pool; STE and other calls keep theirs.
type flatListPoolTransport struct {
	shared  *http.Client
	once    sync.Once
	listing *http.Client
	err     error
}

func (t *flatListPoolTransport) Do(req *http.Request) (*http.Response, error) {
	if req.Context().Value(flatListPoolKey{}) == nil {
		return t.shared.Do(req)
	}
	t.once.Do(func() {
		workers, err := flatListParallelism()
		if err != nil {
			t.err = err
			return
		}
		connections := 4
		if workers > 1 {
			connections = 2 * workers
		}
		t.listing, t.err = common.NewIsolatedHTTPClient(t.shared, connections)
		if t.err == nil {
			logFlatListing(common.LogInfo, fmt.Sprintf("[FlatListPool] mode=dedicated pools=1 max_connections_per_host=%d", connections))
		}
	})
	if t.err != nil {
		return nil, t.err
	}
	return t.listing.Do(req)
}

type flatListPage struct {
	response container.ListBlobsFlatResponse
	err      error
}

func isRetryableArrowReadError(err error) bool {
	if err == nil {
		return false
	}
	// azblob v1.8.1 stringifies the I/O cause instead of wrapping it. Keep this
	// compatibility check limited to Arrow reads, not schema/record validation.
	message := err.Error()
	if !strings.HasPrefix(message, "failed to parse Arrow IPC response: ") ||
		(!strings.Contains(message, "error reading Arrow record batches: ") &&
			!strings.Contains(message, "failed to create Arrow IPC reader: ")) {
		return false
	}
	return strings.HasSuffix(message, "connection reset by peer") ||
		strings.HasSuffix(message, "unexpected EOF") ||
		strings.HasSuffix(message, "i/o timeout") ||
		strings.HasSuffix(message, "An existing connection was forcibly closed by the remote host.")
}

// fetch must create a fresh pager at the same marker: SDK pagers cache failed fetches permanently.
// Arrow read retries are bounded in both profiles; high-perf page fetches have a 30-minute budget.
func listBlobsWithRetry[T any](ctx context.Context, fetch func(context.Context) (T, error)) (T, error) {
	const maxArrowReadRetries = 5
	const pageRetryBudget = 30 * time.Minute
	pageCtx := ctx
	if buildmode.HighPerf() {
		var cancel context.CancelFunc
		pageCtx, cancel = context.WithTimeout(ctx, pageRetryBudget)
		defer cancel()
	}
	started := time.Now()
	attempt := 0
	var lastHTTPResponse *http.Response
	contextError := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := pageCtx.Err(); err != nil {
			WarnStdoutAndScanningLog(fmt.Sprintf("[ListBlobsFailure] reason=page-retry-budget-exhausted budget=%s elapsed=%s attempts=%d %s; returning page error",
				pageRetryBudget, time.Since(started), attempt, listBlobsResponseDiagnostics(lastHTTPResponse)))
			return fmt.Errorf("listing page retry budget exhausted after %s: %w", pageRetryBudget, err)
		}
		return nil
	}
	var zero T
	arrowReadRetries := 0
	backoff := 2 * time.Second
	for {
		if err := contextError(); err != nil {
			return zero, err
		}
		attempt++
		// Capture headers even when the SDK fails while decoding a successful response body.
		var httpResponse *http.Response
		response, err := fetch(policy.WithCaptureResponse(pageCtx, &httpResponse))
		if httpResponse != nil {
			lastHTTPResponse = httpResponse
		}
		if ctxErr := contextError(); ctxErr != nil {
			return zero, ctxErr
		}
		var responseErr *azcore.ResponseError
		reason := "status=503"
		if isRetryableArrowReadError(err) {
			if arrowReadRetries >= maxArrowReadRetries {
				WarnStdoutAndScanningLog(fmt.Sprintf("[ListBlobsRetry] reason=arrow-body-read retries_exhausted=%d %s; returning page error",
					maxArrowReadRetries, listBlobsResponseDiagnostics(httpResponse)))
				return response, err
			}
			arrowReadRetries++
			reason = "reason=arrow-body-read"
		} else if !buildmode.HighPerf() || !errors.As(err, &responseErr) || responseErr.StatusCode != http.StatusServiceUnavailable {
			if err != nil && strings.HasPrefix(err.Error(), "failed to parse Arrow IPC response: ") {
				WarnStdoutAndScanningLog(fmt.Sprintf("[ListBlobsFailure] reason=arrow-parse non_retryable=true attempt=%d %s; returning page error",
					attempt, listBlobsResponseDiagnostics(httpResponse)))
			}
			return response, err
		}
		delay := backoff/2 + time.Duration(rand.Int64N(int64(backoff/2)))
		WarnStdoutAndScanningLog(fmt.Sprintf("[ListBlobsRetry] %s retry=%d delay=%s %s; retrying the same page",
			reason, attempt, delay, listBlobsResponseDiagnostics(httpResponse)))
		timer := time.NewTimer(delay)
		select {
		case <-pageCtx.Done():
			timer.Stop()
			return zero, contextError()
		case <-timer.C:
		}
		backoff = min(2*backoff, time.Minute)
	}
}

func listBlobsResponseDiagnostics(response *http.Response) string {
	requestID, clientRequestID, status := "unavailable", "unavailable", 0
	if response != nil {
		status = response.StatusCode
		if id := response.Header.Get("x-ms-request-id"); id != "" {
			requestID = id
		}
		clientRequestID = response.Header.Get("x-ms-client-request-id")
		if clientRequestID == "" && response.Request != nil {
			clientRequestID = response.Request.Header.Get("x-ms-client-request-id")
		}
		if clientRequestID == "" {
			clientRequestID = "unavailable"
		}
	}
	return fmt.Sprintf("time=%s http_status=%d x-ms-request-id=%q x-ms-client-request-id=%q",
		time.Now().UTC().Format(time.RFC3339Nano), status, requestID, clientRequestID)
}

func (t *BlobTraverser) serialList(containerClient *container.Client, containerName string, searchPrefix string,
	extraSearchPrefix string, preprocessor objectMorpher, processor ObjectProcessor, filters []ObjectFilter) error {
	if t.FlatListingEnabled {
		workers, err := flatListParallelism()
		if err != nil {
			return err
		}
		if workers > 1 {
			if err := t.validateFlatRanges(); err != nil {
				return err
			}
			var countMu, processMu sync.Mutex
			return runFlatListRanges(t.ctx, workers, t.reportFlatRangeError, func(ctx context.Context, bounds flatListRange) error {
				clone := t.rangeClone(ctx, &countMu)
				processingFailed := false
				err := clone.serialListRange(containerClient, containerName, searchPrefix, extraSearchPrefix, nil,
					func(object StoredObject) error {
						processMu.Lock()
						defer processMu.Unlock()
						if preprocessor != nil {
							preprocessor(&object)
						}
						_, err := getProcessingError(ProcessIfPassedFilters(filters, object, processor))
						if err != nil {
							processingFailed = true
						}
						return err
					}, nil, &bounds)
				if err != nil && !processingFailed {
					return clone.flatRangeError(bounds, err)
				}
				return err
			})
		}
	}
	return t.serialListRange(containerClient, containerName, searchPrefix, extraSearchPrefix, preprocessor, processor, filters, nil)
}

func (t *BlobTraverser) serialListRange(containerClient *container.Client, containerName string, searchPrefix string,
	extraSearchPrefix string, preprocessor objectMorpher, processor ObjectProcessor, filters []ObjectFilter, bounds *flatListRange) error {
	prefetch := t.FlatListingEnabled
	// see the TO DO in GetEnumerationPreFilter if/when we make this more directory-aware
	// TODO optimize for the case where recursive is off
	prefix := searchPrefix + extraSearchPrefix
	responseFormat := container.StorageResponseFormatAuto
	listCtx := t.ctx
	if buildmode.HighPerf() {
		listCtx = context.WithValue(listCtx, flatListPoolKey{}, struct{}{})
	}
	if t.FlatListingEnabled {
		responseFormat = container.StorageResponseFormatArrow
		// Scope the newer contract to listing; the shared client and transfer context stay unchanged.
		listCtx = context.WithValue(listCtx, ste.ServiceAPIVersionOverride, "2026-06-06")
	}
	options := &container.ListBlobsFlatOptions{
		Prefix:         &prefix,
		Include:        container.ListBlobsInclude{Metadata: true, Tags: t.s2sPreserveSourceTags, Deleted: t.include.Deleted(), Snapshots: t.include.Snapshots(), Versions: t.include.Versions()},
		ResponseFormat: responseFormat,
	}
	if bounds != nil {
		start, end, empty := flatListRequestBounds(searchPrefix, prefix, *bounds)
		if empty {
			return nil
		}
		if start != "" {
			options.StartFrom = &start
		}
		if end != "" {
			options.EndBefore = &end
		}
	}
	exhausted := false
	fetchPage := func(ctx context.Context) (flatListPage, bool) {
		if exhausted {
			return flatListPage{}, false
		}
		page := flatListPage{}
		page.response, page.err = listBlobsWithRetry(ctx, func(ctx context.Context) (container.ListBlobsFlatResponse, error) {
			return containerClient.NewListBlobsFlatPager(options).NextPage(ctx)
		})
		if page.err == nil {
			options.Marker = page.response.NextMarker
			exhausted = options.Marker == nil || *options.Marker == ""
		}
		return page, true
	}
	nextPage := func() (flatListPage, bool) { return fetchPage(listCtx) }
	if prefetch {
		ctx, cancel := context.WithCancel(listCtx)
		pages := make(chan flatListPage)
		// The unbuffered handoff permits only one page ahead, including in-flight work.
		// Only this goroutine advances the marker; the consumer retains ordered processing.
		go func() {
			defer close(pages)
			for ctx.Err() == nil {
				page, more := fetchPage(ctx)
				if !more {
					return
				}
				pages <- page
				if page.err != nil {
					return
				}
			}
		}()
		nextPage = func() (flatListPage, bool) {
			page, more := <-pages
			return page, more
		}
		defer func() {
			cancel()
			// Drain and join so no prefetch request outlives traversal, even on processor failure.
			for range pages {
			}
		}()
	}
	for {
		if prefetch && t.ctx.Err() != nil {
			return t.ctx.Err()
		}
		page, more := nextPage()
		if !more {
			break
		}
		resp, err := page.response, page.err
		if err != nil {
			if bounds == nil { // a failed range is reported through reportFlatRangeError instead
				countScanErrorAndSendToErrorChannel(t.ctx, t.errorChannel, t.incrementEnumerationFailure, ErrorBlobInfo{Error: err, Dir: true})
			}
			return fmt.Errorf("cannot list blobs. Failed with error %w", err)
		}
		contentType := ternary.DerefOrZero(resp.ContentType)
		if bounds != nil {
			if !strings.HasPrefix(contentType, "application/vnd.apache.arrow.stream") {
				return fmt.Errorf("static range listing requires Arrow; received %q (no partial-result fallback)", contentType)
			}
			if resp.Segment == nil {
				return fmt.Errorf("static range listing returned a nil segment")
			}
			// Trust service pagination; validate this page's boundary records before emission.
			items := resp.Segment.BlobItems
			if len(items) > 0 {
				first, last := items[0], items[len(items)-1]
				if first == nil || last == nil || first.Name == nil || last.Name == nil ||
					!strings.HasPrefix(*first.Name, prefix) || !strings.HasPrefix(*last.Name, prefix) {
					return fmt.Errorf("static range listing returned a name outside prefix %q", prefix)
				}
				firstKey := strings.TrimPrefix(*first.Name, searchPrefix)
				lastKey := strings.TrimPrefix(*last.Name, searchPrefix)
				if compareFNSNames(firstKey, bounds.start) < 0 || (bounds.end != "" && compareFNSNames(lastKey, bounds.end) >= 0) ||
					compareFNSNames(firstKey, lastKey) > 0 || (len(items) > 1 && firstKey == lastKey) {
					return fmt.Errorf("static range bounds/order violation: first=%q last=%q range=[%q,%q)", firstKey, lastKey, bounds.start, bounds.end)
				}
			}
		}
		// process the blobs returned in this result segment
		for _, blobInfo := range resp.Segment.BlobItems {
			if prefetch && t.ctx.Err() != nil {
				return t.ctx.Err()
			}
			// if the blob represents a hdi folder, then skip it
			if DoesBlobRepresentAFolder(blobInfo.Metadata) {
				continue
			}

			relativePath := strings.TrimPrefix(*blobInfo.Name, searchPrefix)
			// if recursive
			if !t.recursive && strings.Contains(relativePath, common.AZCOPY_PATH_SEPARATOR_STRING) {
				continue
			}

			storedObject := t.createStoredObjectForBlob(preprocessor, blobInfo, relativePath, containerName)

			// edge case, blob name happens to be the same as root and ends in /
			if storedObject.RelativePath == "" && strings.HasSuffix(storedObject.Name, "/") {
				storedObject.RelativePath = "\x00" // Short circuit, letting the backend know we *really* meant root/.
			}

			// Setting blob tags
			if t.s2sPreserveSourceTags && blobInfo.BlobTags != nil {
				blobTagsMap := common.BlobTags{}
				for _, blobTag := range blobInfo.BlobTags.BlobTagSet {
					blobTagsMap[url.QueryEscape(*blobTag.Key)] = url.QueryEscape(*blobTag.Value)
				}
				storedObject.BlobTags = blobTagsMap
			}

			processErr := ProcessIfPassedFilters(filters, storedObject, processor)
			_, processErr = getProcessingError(processErr)
			t.countProcessedObject(storedObject, common.EEntityType.File(), processErr)
			if processErr != nil {
				return processErr
			}
		}
	}

	if prefetch {
		return t.ctx.Err()
	}
	return nil
}

type BlobTraverserOptions struct {
	IsDFS *bool
}

func NewBlobTraverser(rawURL string, serviceClient *service.Client, ctx context.Context, opts InitResourceTraverserOptions, blobOpts ...BlobTraverserOptions) (t *BlobTraverser) {
	t = &BlobTraverser{
		RawURL:                      rawURL,
		ServiceClient:               serviceClient,
		ctx:                         ctx,
		recursive:                   opts.Recursive,
		include:                     common.EBlobTraverserIncludeOption.FromInputs(opts.PermanentDelete, opts.ListVersions, opts.IncludeDirectoryStubs),
		incrementEnumerationCounter: opts.IncrementEnumeration,
		ParallelListing:             true,
		s2sPreserveSourceTags:       opts.PreserveBlobTags,
		cpkOptions:                  opts.CpkOptions,
		preservePermissions:         opts.PreservePermissions,
		includeRoot:                 opts.IncludeRoot,
		isDFS:                       ternary.DerefOrZero(ternary.FirstOrZero(blobOpts).IsDFS),
		destResourceType:            opts.DestResourceType,
		errorChannel:                opts.ErrorChannel,
		incrementEnumerationFailure: opts.IncrementEnumerationFailure,
		isSyncDestination:           opts.IsSyncDestination,
		suppressCrawlStats:          opts.SuppressCrawlStats,
		failOnLookupError:           opts.failOnSingleBlobLookupError,
		cacheLookup:                 opts.cacheSingleBlobLookup,
	}

	t.includeDirectoryOrPrefix = UseSyncOrchestrator && !t.recursive

	disableHierarchicalScanning := strings.ToLower(enum.EEnvironmentVariable.DisableHierarchicalScanning().Get())

	// disableHierarchicalScanning should be true for permanent delete
	if (disableHierarchicalScanning == "false" || disableHierarchicalScanning == "") && t.include.Deleted() && (t.include.Snapshots() || t.include.Versions()) {
		t.ParallelListing = false
		fmt.Println("AZCOPY_DISABLE_HIERARCHICAL_SCAN has been set to true to permanently delete soft-deleted snapshots/versions.")
	}

	if disableHierarchicalScanning == "true" {
		// TODO log to frontend log that parallel listing was disabled, once the frontend log PR is merged
		t.ParallelListing = false
	}
	if opts.FlatListing && !t.isDFS && opts.DestResourceType != nil && *opts.DestResourceType == common.ELocation.Blob() {
		t.ParallelListing = false
		t.FlatListingEnabled = true
	}
	return
}

func createBlobClientFromServiceClient(blobURLParts blob.URLParts, client *service.Client) (*blob.Client, error) {
	containerClient := client.NewContainerClient(blobURLParts.ContainerName)
	blobClient := containerClient.NewBlobClient(blobURLParts.BlobName)
	if blobURLParts.Snapshot != "" {
		return blobClient.WithSnapshot(blobURLParts.Snapshot)
	}
	if blobURLParts.VersionID != "" {
		return blobClient.WithVersionID(blobURLParts.VersionID)
	}
	return blobClient, nil
}
