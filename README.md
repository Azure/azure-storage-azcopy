# AzCopy v10
AzCopy v10 is a command-line utility that you can use to copy data to and from containers and file shares in Azure Storage accounts.
AzCopy V10 presents easy-to-use commands that are optimized for high performance and throughput.

## Features and capabilities

:white_check_mark: Use with storage accounts that have a hierarchical namespace (Azure Data Lake Storage Gen2).

:white_check_mark: Create containers and file shares.

:white_check_mark: Upload files and directories.

:white_check_mark: Download files and directories.

:white_check_mark: Copy containers, directories and blobs between storage accounts (Service to Service).

:white_check_mark: Synchronize data between Local <=> Blob Storage, Blob Storage <=> File Storage, and Local <=> File Storage.

:white_check_mark: Delete blobs or files from an Azure storage account

:white_check_mark: Copy objects, directories, and buckets from Amazon Web Services (AWS) to Azure Blob Storage (Blobs only).

:white_check_mark: Copy objects, directories, and buckets from Google Cloud Platform (GCP) to Azure Blob Storage (Blobs only).

:white_check_mark: List files in a container.

:white_check_mark: Recover from failures by restarting previous jobs.

## Storage Mover manifest library integration

`cmd.NewManifestResolver` resolves explicit exact paths and literal subtrees
beneath one configured source scope. It retains the stage2 credential contract
(`common.CredentialInfo`), existing source clients, snapshot-aware URLs and local
mount handling. Exact lookup failures never fall back to prefix enumeration.

The host owns CSV acquisition, parsing, the bounded entry pool and one result
consumer. `NewManifestTraverser` adapts that consumer to regular copy;
`SyncEnumeratorOptions.Manifest` connects selected source/destination pairs to
the existing stage2 comparison and plan scheduler. Required entry failures
prevent successful finalization; Mirror and user filter composition are rejected.

In a `mover,smslidingwindow` build, call `ManifestSyncOptions.EnableDirectorySync`
with a concurrency-safe source guard, set `Recursive` to false, and use
`CustomSyncHandler` for mounted sources. Continue calling `ResolveWithDestination`
once per record. Exact entries still emit pairs. A trailing-slash entry compares
the selected directory itself, then submits it to the job's existing Sync crawler.
Its descendants are checked by the guard and compared by directory workers, not
emitted back through the pair consumer. Each call waits for its own descendants;
the host must bound concurrent calls, join them and propagate errors. Duplicate
and overlapping selections have independent indexes but share a single plan.
Mounted directory windows read direct children in batches without sorting the
whole directory. The private index retains local comparison and scheduling
properties rather than remote object headers. It still scales with the number
of immediate children: read batches do not trigger repeated destination scans.
No job-root traversal, destination cleanup or change-time shortcut is used.
Without this opt-in the original selected-pair route remains active.

For optional diagnostics, allocate one `common.ManifestStats` per attempt with
`Started: time.Now()` and an optional `OnFirstPart` callback. Pass it through
`ManifestSyncOptions.Stats` for Sync. For Copy, set `ManifestStats` on the
source traverser options and each job part order; the host's copy planner
calls `CountPlanned` when appending a transfer. Use a fresh instance on the
resume request for stored plans. These pointers are in-memory only, excluded
from JSON and never saved in plan files. A nil pointer disables collection.

The host can sample the atomic counters on the existing stats monitor (`mf`).
Worker times overlap. Destination scan requests include retries, not payload
verification. The transfer engine counts successful logical file bytes once,
separately from metadata updates and folders, and skips restored successes.

Local comparison retains stage2 metadata/symlink behavior. This port does not
add C2C named credentials, Azure Files source comparison optimizations, flat
listing, IOPS pacing or asynchronous plan dispatch.

The host must connect normal Create/Resume/Abort handling, durable failure
accounting and authenticated manifest acquisition; these APIs alone do not enable
manifest jobs or expose a CLI switch. The corresponding agent development branch
provides that lifecycle integration with an opt-in, run-scoped lab SAS provider.
The production RP acquisition contract and real-appliance acceptance validation
remain separate requirements. Native non-manifest routes remain unchanged.

## Mover integration: source last-modified-time selection

On the `mover/stage2` branch, `RawMoverSyncCmdArgs.IncludeAfter` and
`IncludeBefore` select mounted local source files using inclusive LMT bounds.
Use RFC3339 timestamps with explicit time zones; fractional seconds are retained.
`ParseLastModifiedTimeFilter` and `LastModifiedTimeFilter.Matches` provide the
same selection for custom copy enumerators. Directories bypass time selection.

`SourceSelection` combines native pattern and time decisions during source
enumeration, before comparison or selection counters. It is never attached to
the destination. Incremental comparison still decides whether selected files
need a data or metadata update. Missing candidate LMT produces a retained
enumeration error; failed or canceled enumeration cannot finalize a plan.
`GetSourceSelectionStats` separates selected, pattern-excluded, time-excluded,
and missing-LMT files. Filtered sync requires `delete-destination=false` and a local source.
Timestamp-based target-enumeration skipping is disabled for filtered runs so
newly widened bounds cannot inherit a previous run's selection assumptions.
Unfiltered calls are unchanged. This does not add native sync CLI flags,
relative windows, exclusions, or filtered Mirror support.

## Download AzCopy

The latest binary for AzCopy along with installation instructions may be found
[here](https://docs.microsoft.com/en-us/azure/storage/common/storage-use-azcopy-v10).

## Find help

For complete guidance, visit any of these articles on the docs.microsoft.com website.

:eight_spoked_asterisk: [Get started with AzCopy (download links here)](https://docs.microsoft.com/azure/storage/common/storage-use-azcopy-v10)

:eight_spoked_asterisk: [Upload files to Azure Blob storage by using AzCopy](https://docs.microsoft.com/en-us/azure/storage/common/storage-use-azcopy-blobs-upload)

:eight_spoked_asterisk: [Download blobs from Azure Blob storage by using AzCopy](https://docs.microsoft.com/en-us/azure/storage/common/storage-use-azcopy-blobs-download)

:eight_spoked_asterisk: [Copy blobs between Azure storage accounts by using AzCopy](https://docs.microsoft.com/en-us/azure/storage/common/storage-use-azcopy-blobs-copy)

:eight_spoked_asterisk: [Synchronize between Local File System/Azure Blob Storage (Gen1)/Azure File Storage by using AzCopy](https://docs.microsoft.com/en-us/azure/storage/common/storage-use-azcopy-blobs-synchronize)

:eight_spoked_asterisk: [Transfer data with AzCopy and file storage](https://docs.microsoft.com/en-us/azure/storage/common/storage-use-azcopy-files)

:eight_spoked_asterisk: [Transfer data with AzCopy and Amazon S3 buckets](https://docs.microsoft.com/en-us/azure/storage/common/storage-use-azcopy-s3)

:eight_spoked_asterisk: [Transfer data with AzCopy and Google GCP buckets](https://docs.microsoft.com/en-us/azure/storage/common/storage-use-azcopy-google-cloud)

:eight_spoked_asterisk: [Use data transfer tools in Azure Stack Hub Storage](https://docs.microsoft.com/en-us/azure-stack/user/azure-stack-storage-transfer)

:eight_spoked_asterisk: [Configure, optimize, and troubleshoot AzCopy](https://docs.microsoft.com/azure/storage/common/storage-use-azcopy-configure)

:eight_spoked_asterisk: [AzCopy WiKi](https://github.com/Azure/azure-storage-azcopy/wiki)

## Supported Operations

The general format of the AzCopy commands is: `azcopy [command] [arguments] --[flag-name]=[flag-value]`

* `bench` - Runs a performance benchmark by uploading or downloading test data to or from a specified destination

* `copy` - Copies source data to a destination location. The supported directions are:
    - Local File System <-> Azure Blob (SAS or OAuth authentication)
    - Local File System <-> Azure Files (Share/directory SAS or OAuth authentication)
    - Local File System <-> Azure Data Lake Storage (ADLS Gen2) (SAS, OAuth, or SharedKey authentication)
    - Azure Blob (SAS, OAuth or public authentication) -> Azure Blob (SAS or OAuth authentication)
    - Azure Blob (SAS, OAuth or public authentication) -> Azure Files (SAS or OAuth authentication)
    - Azure Files (SAS or OAuth authentication) -> Azure Files (SAS or OAuth authentication)
    - Azure Files (SAS or OAuth authentication) -> Azure Blob (SAS or OAuth authentication)
    - AWS S3 (Access Key) -> Azure Block Blob (SAS or OAuth authentication)
    - Google Cloud Storage (Service Account Key) -> Azure Block Blob (SAS or OAuth authentication) [Preview]

* `sync` - Replicate source to the destination location. The supported directions are:
    - Local File System <-> Azure Blob (SAS or OAuth authentication)
    - Local File System <-> Azure Files (Share/directory SAS or OAuth authentication)
    - Azure Blob (SAS, OAuth or public authentication) -> Azure Files (SAS or OAuth authentication)

* `login` - Log in to Azure Active Directory (AD) to access Azure Storage resources.

* `logout` - Log out to terminate access to Azure Storage resources.

* `list` - List the entities in a given resource

* `doc` - Generates documentation for the tool in Markdown format

* `env` - Shows the environment variables that you can use to configure the behavior of AzCopy.

* `help` - Help about any command

* `jobs` - Sub-commands related to managing jobs

* `load` - Sub-commands related to transferring data in specific formats

* `make` - Create a container or file share.

* `remove` - Delete blobs or files from an Azure storage account

## Find help from your command prompt

For convenience, consider adding the AzCopy directory location to your system path for ease of use. That way you can type `azcopy` from any directory on your system.

To see a list of commands, type `azcopy -h` and then press the ENTER key.

To learn about a specific command, just include the name of the command (For example: `azcopy list -h`).

![AzCopy command help example](readme-command-prompt.png)

If you choose not to add AzCopy to your path, you'll have to change directories to the location of your AzCopy executable and type `azcopy` or `.\azcopy` in Windows PowerShell command prompts.

## Frequently asked questions

### What is the difference between `sync` and `copy`?

* The `copy` command is a simple transferring operation. It scans/enumerates the source and attempts to transfer every single file/blob present on the source to the destination.
  The supported source/destination pairs are listed in the help message of the tool.

* On the other hand, `sync` scans/enumerates both the source, and the destination to find the incremental change.
  It makes sure that whatever is present in the source will be replicated to the destination. For `sync`,

* If your goal is to simply move some files, then `copy` is definitely the right command, since it offers much better performance.
  If the use case is to incrementally transfer data (files present only on source) then `sync` is the better choice, since only the modified/missing files will be transferred.
  Since `sync` enumerates both source and destination to find the incremental change, it is relatively slower as compared to `copy`

### Will `copy` overwrite my files?

By default, AzCopy will overwrite the files at the destination if they already exist. To avoid this behavior, please use the flag `--overwrite=false`.

### Will `sync` overwrite my files?

By default, AzCopy `sync` use last-modified-time to determine whether to transfer the same file present at both the source, and the destination.
i.e, If the source file is newer compared to the destination file, we overwrite the destination
You can change this default behaviour and overwrite files at the destination by using the flag `--mirror-mode=true`

### Will 'sync' delete files in the destination if they no longer exist in the source location?

By default, the 'sync' command doesn't delete files in the destination unless you use an optional flag with the command.
To learn more, see [Synchronize files](https://docs.microsoft.com/en-us/azure/storage/common/storage-use-azcopy-blobs-synchronize).

## How to contribute to AzCopy v10

This project welcomes contributions and suggestions.  Most contributions require you to agree to a
Contributor License Agreement (CLA) declaring that you have the right to, and actually do, grant us
the rights to use your contribution. For details, visit https://cla.microsoft.com.

When you submit a pull request, a CLA-bot will automatically determine whether you need to provide
a CLA and decorate the PR appropriately (e.g., label, comment). Simply follow the instructions
provided by the bot. You will only need to do this once across all repos using our CLA.

This project has adopted the [Microsoft Open Source Code of Conduct](https://opensource.microsoft.com/codeofconduct/).
For more information see the [Code of Conduct FAQ](https://opensource.microsoft.com/codeofconduct/faq/) or
contact [opencode@microsoft.com](mailto:opencode@microsoft.com) with any additional questions or comments.
