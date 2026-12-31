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
	"runtime"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azfile/directory"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azfile/file"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azfile/fileerror"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azfile/service"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azfile/share"
	"github.com/Azure/azure-storage-azcopy/v10/common/buildmode"
	"github.com/Azure/azure-storage-azcopy/v10/common/parallel"

	"github.com/Azure/azure-storage-azcopy/v10/common"
	"github.com/Azure/azure-storage-azcopy/v10/common/enum"
)

const trailingDotErrMsg = "File share contains file/directory: %s with a trailing dot. But the trailing dot parameter was set to Disable, meaning these files could be potentially treated in an unsafe manner." +
	"To avoid this, use --trailing-dot=Enable"
const invalidNameErrorMsg = "Skipping File share path %s, as it is not a valid Blob or Windows name. Rename the object and retry the transfer"
const allDotsErrorMsg = "File/ Directory name: %s consists of only dots. Using --trailing-dot=Disable is dangerous here. " +
	"Retry remove command with default --trailing-dot=Enable"

// allow us to iterate through a path pointing to the file endpoint
type fileTraverser struct {
	rawURL        string
	serviceClient *service.Client
	ctx           context.Context
	recursive     bool
	getProperties bool

	// a generic function to notify that a new stored object has been enumerated
	incrementEnumerationCounter enumerationCounterFunc
	trailingDot                 common.TrailingDotOption
	destination                 *common.Location
	hardlinkHandling            common.HardlinkHandlingType
	symlinkHandling             common.SymlinkHandlingType
	stripTopDir                 bool
	fromTo                      common.FromTo

	errorChannel                chan<- TraverserErrorItemInfo
	incrementEnumerationFailure func(common.EntityType)

	// isSyncDestination indicates this traverser is enumerating the destination side of a sync job.
	isSyncDestination bool

	// skipRootProperties bool // if true, we skip properties of the root directory/file
	skipRootProperties bool

	// As per https://learn.microsoft.com/en-us/rest/api/storageservices/list-directories-and-files,
	// the listing of files and directories does not include extended info by default.
	// To retrieve current property values, use x-ms-file-extended-info: true for a directory
	// located on a File Share with SMB protocol enabled, or call Get File Properties against the specific file.
	includeExtendedInfo bool // whether to include extended info in the listing, such as SMB properties

	// scanPacer, when non-nil, meters the IOPS consumed by enumeration metadata
	// operations (List, GetProperties) so scanning respects the same storage IOPS
	// budget as the transfer phase. nil means uncapped scanning.
	scanPacer common.IOPSPacer
}

// ErrorFileInfo holds information about files and folders that failed enumeration.
type ErrorAzFileInfo struct {
	FilePath             string
	FileSize             int64
	FileName             string
	FileLastModifiedTime time.Time
	Error                error
	Dir                  bool
}

// Compile-time check to ensure ErrorFileInfo implements TraverserErrorItemInfo
var _ TraverserErrorItemInfo = (*ErrorAzFileInfo)(nil)

// START - Implementing methods defined in TraverserErrorItemInfo

func (e ErrorAzFileInfo) FullPath() string {
	return e.FilePath
}

func (e ErrorAzFileInfo) Name() string {
	return e.FileName
}

func (e ErrorAzFileInfo) Size() int64 {
	return e.FileSize
}

func (e ErrorAzFileInfo) LastModifiedTime() time.Time {
	return e.FileLastModifiedTime
}

func (e ErrorAzFileInfo) IsDir() bool {
	return e.Dir
}

func (e ErrorAzFileInfo) ErrorMessage() error {
	return e.Error
}

func (e ErrorAzFileInfo) Location() common.Location {
	return common.ELocation.File()
}

// END - Implementing methods defined in TraverserErrorItemInfo

func createShareClientFromServiceClient(fileURLParts file.URLParts, client *service.Client) (*share.Client, error) {
	shareClient := client.NewShareClient(fileURLParts.ShareName)
	if fileURLParts.ShareSnapshot != "" {
		return shareClient.WithSnapshot(fileURLParts.ShareSnapshot)
	}
	return shareClient, nil
}

func createDirectoryClientFromServiceClient(fileURLParts file.URLParts, client *service.Client) (*directory.Client, error) {
	shareClient, err := createShareClientFromServiceClient(fileURLParts, client)
	if err != nil {
		return nil, err
	}
	directoryClient := shareClient.NewDirectoryClient(fileURLParts.DirectoryOrFilePath)
	return directoryClient, err
}

func createFileClientFromServiceClient(fileURLParts file.URLParts, client *service.Client) (*file.Client, error) {
	shareClient, err := createShareClientFromServiceClient(fileURLParts, client)
	if err != nil {
		return nil, err
	}
	fileClient := shareClient.NewRootDirectoryClient().NewFileClient(fileURLParts.DirectoryOrFilePath)
	return fileClient, err
}

func (t *fileTraverser) IsDirectory(bool) (bool, error) {
	// Azure file share case
	if UrlIsContainerOrVirtualDirectory(t.rawURL) {
		// Let's at least test if it exists, that way we toss an error.
		fileURLParts, err := file.ParseURL(t.rawURL)
		if err != nil {
			return true, err
		}
		// Probe the same share snapshot that will be enumerated, not the live share.
		shareClient, err := createShareClientFromServiceClient(fileURLParts, t.serviceClient)
		if err != nil {
			return true, err
		}
		p := shareClient.NewRootDirectoryClient().NewListFilesAndDirectoriesPager(nil)
		_, err = p.NextPage(t.ctx)

		return true, err
	}

	// Need make request to ensure if it's directory
	fileURLParts, err := file.ParseURL(t.rawURL)
	if err != nil {
		return false, err
	}
	directoryClient, err := createDirectoryClientFromServiceClient(fileURLParts, t.serviceClient)
	if err != nil {
		return false, err
	}
	_, err = directoryClient.GetProperties(t.ctx, nil)
	if err != nil {
		if common.AzcopyScanningLogger != nil {
			common.AzcopyScanningLogger.Log(common.LogWarning, fmt.Sprintf("Failed to check if the destination is a folder or a file (Azure Files). Assuming the destination is a file: %s", err))
		}
		return false, err
	}

	return true, nil
}

func (t *fileTraverser) getPropertiesIfSingleFile() (*file.GetPropertiesResponse, bool, error) {
	fileURLParts, err := file.ParseURL(t.rawURL)
	if err != nil {
		return nil, false, fmt.Errorf("error parsing URL %w", err)
	}

	fileClient, err := createFileClientFromServiceClient(fileURLParts, t.serviceClient)
	if err != nil {
		return nil, false, fmt.Errorf("error creating file client %w", err)
	}

	fileProps, filePropertiesErr := fileClient.GetProperties(t.ctx, nil)
	if filePropertiesErr == nil {
		// if there was no problem getting the properties, it means that we are looking at a single file
		return &fileProps, true, nil
	}

	return nil, false, nil
}

func (t *fileTraverser) Traverse(preprocessor objectMorpher, processor ObjectProcessor, filters []ObjectFilter) (err error) {
	invalidBlobOrWindowsName := func(path string) bool {
		if t.destination != nil {
			if t.trailingDot == common.ETrailingDotOption.AllowToUnsafeDestination() && (*t.destination != common.ELocation.Blob() || *t.destination != common.ELocation.BlobFS()) { // Allow only Local, Trailing dot files not supported in Blob
				return false // Please let me shoot myself in the foot!
			}

			if (t.destination.IsLocal() && runtime.GOOS == "windows") || *t.destination == common.ELocation.Blob() || *t.destination == common.ELocation.BlobFS() {
				/* Blob or Windows object name is invalid if it ends with period or
				   one of (virtual) directories in path ends with period.
				   This list is not exhaustive
				*/
				return strings.HasSuffix(path, ".") ||
					strings.Contains(path, "./")
			}
		}
		return false
	}
	targetURLParts, err := file.ParseURL(t.rawURL)
	if err != nil {
		countScanErrorAndSendToErrorChannel(t.ctx, t.errorChannel, t.incrementEnumerationFailure, ErrorAzFileInfo{
			FilePath: t.rawURL,
			Error:    err,
		})
		return err
	}

	// We stop remove operations if file/dir name is only dots
	checkAllDots := func(path string) bool {
		return path != "" && strings.Trim(path, ".") == ""
	}
	// if not pointing to a share, check if we are pointing to a single file.
	// Only mover builds route single files through directory-level orchestration; every other build
	// (including plain smslidingwindow builds) keeps the nominal single-file detection.
	if (!buildmode.IsMover || !UseSyncOrchestrator) && targetURLParts.DirectoryOrFilePath != "" {
		if invalidBlobOrWindowsName(targetURLParts.DirectoryOrFilePath) {
			countScanErrorAndSendToErrorChannel(t.ctx, t.errorChannel, t.incrementEnumerationFailure, ErrorAzFileInfo{
				FilePath: targetURLParts.DirectoryOrFilePath,
				FileName: getObjectNameOnly(targetURLParts.DirectoryOrFilePath),
				Error:    err,
			})
			WarnStdoutAndScanningLog(fmt.Sprintf(invalidNameErrorMsg, targetURLParts.DirectoryOrFilePath))
			return common.EAzError.InvalidBlobOrWindowsName()
		}
		if !t.trailingDot.IsEnabled() && strings.HasSuffix(targetURLParts.DirectoryOrFilePath, ".") {
			common.AzcopyScanningLogger.Log(common.LogWarning, fmt.Sprintf(trailingDotErrMsg, getObjectNameOnly(targetURLParts.DirectoryOrFilePath)))
		}

		// Abort remove operation for files with only dots. i.e  a file named "dir/..." with trailing dot flag Disabled.
		// The dot is stripped and the file is seen as a directory; incorrectly removing all other files within the parent dir/
		// with Disable, "..." is seen as "dir/..." folder and other child files of dir would be wrongly deleted.
		if !t.trailingDot.IsEnabled() && checkAllDots(getObjectNameOnly(targetURLParts.DirectoryOrFilePath)) {
			return fmt.Errorf(allDotsErrorMsg, getObjectNameOnly(targetURLParts.DirectoryOrFilePath))

		}

		// check if the url points to a single file
		fileProperties, isFile, err := t.getPropertiesIfSingleFile()
		if err != nil {
			countScanErrorAndSendToErrorChannel(t.ctx, t.errorChannel, t.incrementEnumerationFailure, ErrorAzFileInfo{
				FilePath: targetURLParts.DirectoryOrFilePath,
				FileName: getObjectNameOnly(targetURLParts.DirectoryOrFilePath),
				Error:    err,
			})
			return err
		}
		if isFile {
			if common.AzcopyScanningLogger != nil {
				common.AzcopyScanningLogger.Log(common.LogDebug, "Detected the root as a file.")
			}

			storedObject := NewStoredObject(
				preprocessor,
				getObjectNameOnly(targetURLParts.DirectoryOrFilePath),
				"",
				common.EEntityType.File(),
				*fileProperties.LastModified,
				*fileProperties.ContentLength,
				shareFilePropertiesAdapter{fileProperties},
				NoBlobProps,
				fileProperties.Metadata,
				targetURLParts.ShareName,
			)
			// NFS handling for different file types
			// If the source provided is of NFS type we will check for NFSFileType value and process accordingly
			// If NFSFileType is nil it means that the source is not NFS type and we can consider it as SMB type
			if fileProperties.NFSFileType != nil {
				if skip, err := evaluateAndLogNFSFileType(t.ctx, NFSFileMeta{
					Name:             storedObject.Name,
					NFSFileType:      *fileProperties.NFSFileType,
					LinkCount:        *fileProperties.LinkCount,
					FileID:           *fileProperties.ID,
					hardlinkHandling: t.hardlinkHandling,
					symlinkHandling:  t.symlinkHandling,
				}, t.incrementEnumerationCounter); err == nil && skip {

					return nil
				}
				if *fileProperties.NFSFileType == file.NFSFileTypeSymlink {
					storedObject.EntityType = common.EEntityType.Symlink()
				} else if *fileProperties.LinkCount > int64(1) {
					storedObject.EntityType = common.EEntityType.Hardlink()
				}
			}
			storedObject.updateTimestamps(*fileProperties.FileLastWriteTime, *fileProperties.FileChangeTime)

			err := ProcessIfPassedFilters(filters, storedObject, processor)
			_, err = getProcessingError(err)
			if err != nil {
				countScanErrorAndSendToErrorChannel(t.ctx, t.errorChannel, t.incrementEnumerationFailure, ErrorAzFileInfo{
					FileName:             storedObject.Name,
					FilePath:             targetURLParts.DirectoryOrFilePath,
					FileLastModifiedTime: storedObject.LastModifiedTime,
					Error:                err})
			} else if t.incrementEnumerationCounter != nil {
				// A failed entity is counted as scanned by the failure callback, so only successes are counted here.
				t.incrementEnumerationCounter(storedObject.EntityType, t.symlinkHandling, t.hardlinkHandling)
			}

			return err
		}
	}

	// else, its not just one file

	// This func must be threadsafe/goroutine safe
	convertToStoredObject := func(input parallel.InputObject) (parallel.OutputObject, error) {
		f := input.(azfileEntity)
		// compute the relative path of the file with respect to the target directory
		fileURLParts, err := file.ParseURL(f.url)
		if err != nil {
			return nil, err
		}
		targetPath := strings.TrimSuffix(targetURLParts.DirectoryOrFilePath, common.AZCOPY_PATH_SEPARATOR_STRING)
		relativePath := strings.TrimPrefix(fileURLParts.DirectoryOrFilePath, targetPath)
		relativePath = strings.TrimPrefix(relativePath, common.AZCOPY_PATH_SEPARATOR_STRING)

		size := f.contentLength
		// We need to omit some properties if we don't get properties
		var lmt, lwt, ct time.Time
		var contentProps contentPropsProvider = NoContentProps
		var metadata common.Metadata

		// When includeExtendedInfo is true, we already have the properties from the listing API
		// so we don't need to fetch full properties (which would make individual API calls)
		needsFullPropertiesFetch := !t.includeExtendedInfo && t.getProperties
		fullProperties, err := f.propertyGetter(t.ctx, needsFullPropertiesFetch, t.scanPacer)
		if err != nil {
			return StoredObject{
				RelativePath: relativePath,
			}, err
		}

		// NFS handling
		// Check if the file is a symlink and should be skipped in case of NFS
		// We don't want to skip the file if we are not using NFS
		// Check if the file is a hard link and should be logged with proper message in case of NFS
		if fullProperties.NFSFileType() != "" {
			if skip, err := evaluateAndLogNFSFileType(t.ctx, NFSFileMeta{
				Name:             f.name,
				NFSFileType:      file.NFSFileType(fullProperties.NFSFileType()),
				LinkCount:        fullProperties.LinkCount(),
				FileID:           fullProperties.FileID(),
				hardlinkHandling: t.hardlinkHandling,
				symlinkHandling:  t.symlinkHandling}, t.incrementEnumerationCounter); err == nil && skip {
				return nil, nil
			}
			//set entity tile to symlink
			if fullProperties.NFSFileType() == string(file.NFSFileTypeSymlink) {
				f.entityType = common.EEntityType.Symlink()
			} else if fullProperties.LinkCount() > int64(1) {
				f.entityType = common.EEntityType.Hardlink()
			}
		}

		// Only get the properties if we're told to
		if t.getProperties {
			lmt = fullProperties.LastModified()
			lwt = fullProperties.FileLastWriteTime()
			ct = fullProperties.FileChangeTime()
			contentProps = fullProperties
			// Get an up-to-date size, because it's documented that the size returned by the listing might not be up-to-date,
			// if an SMB client has modified by not yet closed the file. (See https://docs.microsoft.com/en-us/rest/api/storageservices/list-directories-and-files)
			// Doing this here makes sure that our size is just as up-to-date as our LMT .
			// (If s2s-detect-source-changed is false, then this code won't run.  If if its false, we don't check for modifications anyway,
			// so it's fair to assume that the size will stay equal to that returned at by the listing operation)
			size = fullProperties.ContentLength()
			metadata = fullProperties.Metadata()
		}
		obj := NewStoredObject(
			preprocessor,
			getObjectNameOnly(f.name),
			relativePath,
			f.entityType,
			lmt,
			size,
			contentProps,
			NoBlobProps,
			metadata,
			targetURLParts.ShareName,
		)

		obj.updateTimestamps(lwt, ct)

		return obj, nil
	}

	processStoredObject := func(s StoredObject) error {
		err := ProcessIfPassedFilters(filters, s, processor)
		_, err = getProcessingError(err)
		// A failed entity is counted as scanned by the failure callback, so only successes are counted here.
		// The root is not part of the transfer when StripTopDir is set, so it isn't counted either.
		if err == nil && t.incrementEnumerationCounter != nil && !(t.stripTopDir && s.IsSourceRootFolder()) {
			t.incrementEnumerationCounter(s.EntityType, t.symlinkHandling, t.hardlinkHandling)
		}
		return err
	}

	// get the directory URL so that we can list the files
	directoryClient, err := createDirectoryClientFromServiceClient(targetURLParts, t.serviceClient)
	if err != nil {
		countScanErrorAndSendToErrorChannel(t.ctx, t.errorChannel, t.incrementEnumerationFailure, ErrorAzFileInfo{
			FilePath: targetURLParts.DirectoryOrFilePath,
			Error:    err,
			Dir:      true,
		})
		return err
	}

	if !t.skipRootProperties {

		// Our rule is that enumerators of folder-aware sources should include the root folder's properties.
		// So include the root dir/share in the enumeration results, if it exists or is just the share root.
		// XDM: We are breaking this rule in the case of SyncOrchestrator, because of directory level processing.
		_, err = common.WithNetworkRetry(
			t.ctx,
			common.AzcopyScanningLogger,
			"directory properties",
			func() (directory.GetPropertiesResponse, error) {
				// Charged per attempt: a retry is another real request against the share's IOPS budget.
				if err := common.ScanPacerAcquire(t.ctx, t.scanPacer, 1); err != nil {
					return directory.GetPropertiesResponse{}, err
				}
				return directoryClient.GetProperties(t.ctx, nil)
			})
		if err == nil || targetURLParts.DirectoryOrFilePath == "" {
			s, err := convertToStoredObject(newAzFileRootDirectoryEntity(directoryClient, nil))
			if err != nil {
				countScanErrorAndSendToErrorChannel(t.ctx, t.errorChannel, t.incrementEnumerationFailure, ErrorAzFileInfo{
					FilePath: targetURLParts.DirectoryOrFilePath,
					Error:    err,
					Dir:      true,
				})
				return err
			}
			if s != nil {
				root := s.(StoredObject)
				err = processStoredObject(root)
				if err != nil {
					countScanErrorAndSendToErrorChannel(t.ctx, t.errorChannel, t.incrementEnumerationFailure, ErrorAzFileInfo{
						FileName:             root.Name,
						FilePath:             root.RelativePath,
						FileLastModifiedTime: root.LastModifiedTime,
						Dir:                  true,
						Error:                err,
					})
					return err
				}
			}
		}
	}

	listErrPrefix := "cannot list files due to reason"
	// Directory-level orchestration still needs child directories that do not
	// match the file-name filter, even though this traverser is nonrecursive.
	filterPfx := FilterSet(filters).GetEnumerationPreFilter(t.recursive || t.skipRootProperties)

	// Define how to enumerate its contents
	// This func must be threadsafe/goroutine safe
	enumerateOneDir := func(dir parallel.Directory, enqueueDir func(parallel.Directory), enqueueOutput func(parallel.DirectoryEntry, error)) error {
		currentDirectoryClient := dir.(*directory.Client)
		dirListOptions := &directory.ListFilesAndDirectoriesOptions{}
		if filterPfx != "" {
			dirListOptions.Prefix = &filterPfx
		}
		if t.includeExtendedInfo {
			dirListOptions.Include = directory.ListFilesInclude{Timestamps: true}
			dirListOptions.IncludeExtendedInfo = &t.includeExtendedInfo
		}
		pager := currentDirectoryClient.NewListFilesAndDirectoriesPager(dirListOptions)
		var marker *string
		for pager.More() {
			lResp, err := common.WithNetworkRetry(
				t.ctx,
				common.AzcopyScanningLogger,
				"directory enumeration",
				func() (directory.ListFilesAndDirectoriesResponse, error) {
					// Charged per attempt: a retry is another real request against the share's IOPS budget.
					if err := common.ScanPacerAcquire(t.ctx, t.scanPacer, 1); err != nil {
						return directory.ListFilesAndDirectoriesResponse{}, err
					}
					return pager.NextPage(t.ctx)
				})

			if err != nil {
				return fmt.Errorf("%s %w", listErrPrefix, err)
			}
			for _, fileInfo := range lResp.Segment.Files {
				if fileInfo.Name == nil || fileInfo.Properties == nil || fileInfo.Properties.ContentLength == nil {
					skipped := "a file (missing name)"
					if fileInfo.Name != nil {
						skipped = fmt.Sprintf("file %q", *fileInfo.Name)
					}
					parts, err := file.ParseURL(currentDirectoryClient.URL())
					directoryLocation := "a directory (missing name)"
					if err == nil {
						directoryLocation = parts.ShareName + common.AZCOPY_PATH_SEPARATOR_STRING + parts.DirectoryOrFilePath
					}

					enqueueOutput(nil, fmt.Errorf("skipped %s in the Azure Files listing of %s: the response omitted its name and/or size, possibly altered by a proxy",
						skipped, directoryLocation))
					continue
				}
				if invalidBlobOrWindowsName(*fileInfo.Name) {
					//Throw a warning on console and continue
					WarnStdoutAndScanningLog(fmt.Sprintf(invalidNameErrorMsg, *fileInfo.Name))
					continue
				} else {
					if !t.trailingDot.IsEnabled() && strings.HasSuffix(*fileInfo.Name, ".") {
						common.AzcopyScanningLogger.Log(common.LogWarning, fmt.Sprintf(trailingDotErrMsg, *fileInfo.Name))
					}
					if !t.trailingDot.IsEnabled() && checkAllDots(*fileInfo.Name) {
						return fmt.Errorf(allDotsErrorMsg, *fileInfo.Name)
					}
				}
				enqueueOutput(newAzFileFileEntity(currentDirectoryClient, fileInfo), nil)

			}
			for _, dirInfo := range lResp.Segment.Directories {
				if invalidBlobOrWindowsName(*dirInfo.Name) {
					//Throw a warning on console and continue
					WarnStdoutAndScanningLog(fmt.Sprintf(invalidNameErrorMsg, *dirInfo.Name))
					continue
				} else {
					if !t.trailingDot.IsEnabled() && strings.HasSuffix(*dirInfo.Name, ".") {
						common.AzcopyScanningLogger.Log(common.LogWarning, fmt.Sprintf(trailingDotErrMsg, *dirInfo.Name))
					}
				}
				enqueueOutput(newAzFileSubdirectoryEntity(currentDirectoryClient, dirInfo), nil)
				if t.recursive {
					// If recursive is turned on, add sub directories to be processed
					enqueueDir(currentDirectoryClient.NewSubdirectoryClient(*dirInfo.Name))
				}

			}

			// if debug mode is on, note down the result, this is not going to be fast
			if common.AzcopyScanningLogger != nil && common.AzcopyScanningLogger.ShouldLog(common.LogDebug) {
				tokenValue := "NONE"
				if marker != nil {
					tokenValue = *marker
				}

				var dirListBuilder strings.Builder
				for _, dir := range lResp.Segment.Directories {
					fmt.Fprintf(&dirListBuilder, " %s,", *dir.Name)
				}
				var fileListBuilder strings.Builder
				for _, fileInfo := range lResp.Segment.Files {
					if fileInfo.Name == nil {
						continue
					}
					fmt.Fprintf(&fileListBuilder, " %s,", *fileInfo.Name)
				}

				fileURLParts, err := file.ParseURL(currentDirectoryClient.URL())
				if err != nil {
					return err
				}
				directoryName := fileURLParts.DirectoryOrFilePath
				msg := fmt.Sprintf("Enumerating %s with token %s. Sub-dirs:%s Files:%s", directoryName,
					tokenValue, dirListBuilder.String(), fileListBuilder.String())
				common.AzcopyScanningLogger.Log(common.LogDebug, msg)
			}

			marker = lResp.NextMarker
		}
		return nil
	}

	// run the actual enumeration.
	// First part is a parallel directory crawl
	// Second part is parallel conversion of the directories and files to stored objects. This is necessary because the conversion to stored object may hit the network and therefore be slow if not parallelized
	parallelism := EnumerationParallelism // for Azure Files we'll run two pools of this size, one for crawl and one for transform

	workerContext, cancelWorkers := context.WithCancel(t.ctx)
	defer cancelWorkers()

	cCrawled := parallel.Crawl(workerContext, directoryClient, enumerateOneDir, parallelism)

	cTransformed := parallel.Transform(workerContext, cCrawled, convertToStoredObject, parallelism)

	for x := range cTransformed {
		item, workerError := x.Item()
		if workerError != nil {
			relativePath := ""
			if item != nil {
				relativePath = item.(StoredObject).RelativePath
			}
			if !t.trailingDot.IsEnabled() && checkAllDots(relativePath) {
				cancelWorkers()
				allDotsErr := fmt.Errorf(allDotsErrorMsg, relativePath)
				countScanErrorAndSendToErrorChannel(t.ctx, t.errorChannel, t.incrementEnumerationFailure, ErrorAzFileInfo{
					FileName: getObjectNameOnly(relativePath),
					FilePath: relativePath,
					Dir:      item.(StoredObject).EntityType == common.EEntityType.Folder(),
					Error:    allDotsErr,
				})
				return allDotsErr
			}
			// A non-recursive sync destination lists only the directory being synced, so a not-found
			// listing means that directory does not exist on the target yet, and InvalidResourceName means
			// its name cannot exist there. The sync orchestrator treats both as "destination not present" and
			// schedules the transfers, which then fail individually if the name is unsupported. So this is not
			// an enumeration failure and must not be reported to the error channel (where Mover would fail the job on it).
			if t.isSyncDestination && !t.recursive && strings.Contains(workerError.Error(), listErrPrefix) &&
				fileerror.HasCode(workerError, fileerror.ResourceNotFound, fileerror.ParentNotFound, fileerror.InvalidResourceName) {
				if common.AzcopyScanningLogger != nil {
					common.AzcopyScanningLogger.Log(common.LogInfo,
						fmt.Sprintf("Sync destination directory %s does not exist or its name is not valid on the target; treating it as not present: %v",
							targetURLParts.DirectoryOrFilePath, workerError))
				}
				return workerError
			}
			if !buildmode.IsMover {
				common.GetLifecycleMgr().Info("Failed to scan Directory/File " + relativePath + ". Logging errors in scanning logs.")
			}

			if common.AzcopyScanningLogger != nil {
				common.AzcopyScanningLogger.Log(common.LogError, workerError.Error())
			}
			countScanErrorAndSendToErrorChannel(t.ctx, t.errorChannel, t.incrementEnumerationFailure, ErrorAzFileInfo{Error: workerError, Dir: true})

			// In non-recursive mode, only fail on directory enumeration errors, not property errors
			if !t.recursive && strings.Contains(workerError.Error(), listErrPrefix) {
				return workerError
			}
			continue
		}

		if item == nil {
			continue
		}
		object := item.(StoredObject)
		processErr := processStoredObject(object)
		if processErr != nil {
			cancelWorkers()
			countScanErrorAndSendToErrorChannel(t.ctx, t.errorChannel, t.incrementEnumerationFailure, ErrorAzFileInfo{
				FileName:             object.Name,
				FilePath:             object.RelativePath,
				FileLastModifiedTime: object.LastModifiedTime,
				Dir:                  object.EntityType == common.EEntityType.Folder(),
				Error:                processErr})
			return processErr
		}
	}

	return
}

func NewFileTraverser(rawURL string, serviceClient *service.Client, ctx context.Context, opts InitResourceTraverserOptions) (t *fileTraverser) {
	t = &fileTraverser{
		rawURL:                      rawURL,
		serviceClient:               serviceClient,
		ctx:                         ctx,
		recursive:                   opts.Recursive,
		getProperties:               opts.GetPropertiesInFrontend,
		incrementEnumerationCounter: opts.IncrementEnumeration,
		trailingDot:                 opts.TrailingDotOption,
		destination:                 opts.DestResourceType,
		hardlinkHandling:            opts.HardlinkHandling,
		scanPacer:                   opts.ScanPacer,
		symlinkHandling:             opts.SymlinkHandling,
		stripTopDir:                 opts.StripTopDir,
		fromTo:                      opts.FromTo,
		errorChannel:                opts.ErrorChannel,
		incrementEnumerationFailure: opts.IncrementEnumerationFailure,
		isSyncDestination:           opts.IsSyncDestination,
	}

	// Meter enumeration (metadata) IOPS against the source share's per-share
	// rate-limit budget, unless a caller supplied an explicit ScanPacer.
	// GetShareScanPacer returns nil for non-Files URLs, leaving scanning unmetered.
	// Stats polling only for the source fileshare.
	statsPoll := enum.EEnvironmentVariable.EnableAzFilesProactiveStats().Get()
	switch {
	case statsPoll != "true":
		common.TraceShareOnce("scan:envoff", common.LogInfo,
			"enumeration not metered: AZCOPY_AZFILES_STATS_POLL=%q (exact string \"true\" required)", statsPoll)
	case opts.IsSyncDestination:
		common.TraceShareOnce("scan:syncdest", common.LogInfo,
			"enumeration not metered: resource is the sync destination (polling is source-only by design)")
	case t.scanPacer != nil:
		common.TraceShareOnce("scan:explicit", common.LogInfo,
			"enumeration not metered: caller supplied an explicit ScanPacer")
	default:
		// Not logged here: a traverser is built per directory, and the share controller
		// already traces whether the control was created or reused.
		t.scanPacer = common.GetShareScanPacer(rawURL)
	}

	// Only mover builds skip the root properties on non-recursive traversal. Non-mover builds keep
	// emitting the root; the sync orchestrator's self-entry handling prevents it from re-enqueueing.
	t.skipRootProperties = buildmode.IsMover && UseSyncOrchestrator && !t.recursive

	// Set this to true if we are using SyncOrchestrator and getProperties is true
	// We are disabling it for NFS copy as it needs few properties like LinkCount, FileID
	// which are not available in the listing operation.
	t.includeExtendedInfo = UseSyncOrchestrator && t.getProperties && !t.fromTo.IsNFS()

	return
}

// allows polymorphic treatment of folders and files
type azfileEntity struct {
	name           string
	contentLength  int64
	url            string
	propertyGetter func(ctx context.Context, fetchFullProperties bool, scanPacer common.IOPSPacer) (filePropsProvider, error)
	entityType     common.EntityType
}

func newAzFileFileEntity(parentDirectoryClient *directory.Client, fileInfo *directory.File) azfileEntity {
	fileClient := parentDirectoryClient.NewFileClient(*fileInfo.Name)
	return azfileEntity{
		*fileInfo.Name,
		*fileInfo.Properties.ContentLength,
		fileClient.URL(),
		func(ctx context.Context, fetchFullProperties bool, scanPacer common.IOPSPacer) (filePropsProvider, error) {
			if fetchFullProperties {
				fileProperties, err := common.WithNetworkRetry(
					ctx,
					common.AzcopyScanningLogger,
					"file properties",
					func() (file.GetPropertiesResponse, error) {
						// Charged per attempt: a retry is another real request against the share's IOPS budget.
						if err := common.ScanPacerAcquire(ctx, scanPacer, 1); err != nil {
							return file.GetPropertiesResponse{}, err
						}
						return fileClient.GetProperties(ctx, nil)
					})
				if err != nil {
					return nil, err
				}
				return shareFilePropertiesAdapter{&fileProperties}, nil
			} else {
				// if we are not fetching full properties, we can just return the properties from the listing
				return shareDirectoryFilePropertiesAdapter{fileInfo.Properties}, nil
			}
		},
		common.EEntityType.File(),
	}
}

func newAzFileSubdirectoryEntity(parentDirectoryClient *directory.Client, dirInfo *directory.Directory) azfileEntity {
	dirName := "" // if dirInfo is nil, it means we are at the root directory
	if dirInfo != nil {
		dirName = *dirInfo.Name
	}
	directoryClient := parentDirectoryClient.NewSubdirectoryClient(dirName)
	return newAzFileRootDirectoryEntity(directoryClient, dirInfo) // now that we have directoryClient, the logic is same as if it was the root
}

func newAzFileRootDirectoryEntity(directoryClient *directory.Client, dirInfo *directory.Directory) azfileEntity {
	dirName := "" // if dirInfo is nil, it means we are at the root directory
	var dirProperties *directory.FileProperty = nil
	if dirInfo != nil {
		dirName = *dirInfo.Name
		dirProperties = dirInfo.Properties
	}

	return azfileEntity{
		dirName,
		0,
		directoryClient.URL(),
		func(ctx context.Context, fetchFullProperties bool, scanPacer common.IOPSPacer) (filePropsProvider, error) {
			if fetchFullProperties {
				directoryProperties, err := common.WithNetworkRetry(
					ctx,
					common.AzcopyScanningLogger,
					"directory properties",
					func() (directory.GetPropertiesResponse, error) {
						// Charged per attempt: a retry is another real request against the share's IOPS budget.
						if err := common.ScanPacerAcquire(ctx, scanPacer, 1); err != nil {
							return directory.GetPropertiesResponse{}, err
						}
						return directoryClient.GetProperties(ctx, nil)
					})
				if err != nil {
					return nil, err
				}
				return shareDirectoryPropertiesAdapter{&directoryProperties}, nil
			} else {
				// if we are not fetching full properties, we can just return the properties from the listing
				return shareDirectoryFilePropertiesAdapter{dirProperties}, nil
			}
		},
		common.EEntityType.Folder(),
	}
}

type NFSFileMeta struct {
	Name             string
	NFSFileType      file.NFSFileType
	LinkCount        int64
	FileID           string
	hardlinkHandling common.HardlinkHandlingType
	symlinkHandling  common.SymlinkHandlingType
}

// evaluateAndLogNFSFileType counts skipped NFS entries. Accepted entries are counted by the caller.
func evaluateAndLogNFSFileType(ctx context.Context, meta NFSFileMeta, incrementEnumerationCounter enumerationCounterFunc) (skip bool, err error) {

	switch meta.NFSFileType {
	case file.NFSFileTypeSymlink:
		if skip := HandleSymlinkForNFS(meta.Name,
			meta.symlinkHandling, incrementEnumerationCounter); skip {
			return true, nil
		}
		return false, nil

	case file.NFSFileTypeRegular:
		if meta.LinkCount > 1 {
			// Warn the user about hardlinked files
			logNFSLinkWarning(meta.Name, meta.FileID, false, meta.hardlinkHandling)
			if meta.hardlinkHandling == common.EHardlinkHandlingType.Skip() {
				if incrementEnumerationCounter != nil {
					incrementEnumerationCounter(common.EEntityType.Hardlink(),
						meta.symlinkHandling,
						meta.hardlinkHandling)
				}
				return true, nil
			}
		}

	case file.NFSFileTypeDirectory:
		// Process normally

	default:
		logSpecialFileWarning(meta.Name)
		if incrementEnumerationCounter != nil {
			incrementEnumerationCounter(common.EEntityType.Other(), meta.symlinkHandling, meta.hardlinkHandling)
		}
		return true, nil
	}
	return false, nil
}
