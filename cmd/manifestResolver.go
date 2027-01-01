package cmd

import (
	"context"
	"crypto/md5"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azfile/file"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azfile/fileerror"
	"github.com/Azure/azure-storage-azcopy/v10/common"
	"github.com/Azure/azure-storage-azcopy/v10/common/parallel"
)

type ManifestEntryKind uint8

const (
	ManifestExact ManifestEntryKind = iota + 1
	ManifestSubtree
)

type ManifestEntry struct {
	Path string
	Kind ManifestEntryKind
}

var (
	ErrManifestEntryNotFound = errors.New("selected manifest entry was not found")
	ErrManifestEntryType     = errors.New("selected manifest entry has the wrong resource type")
	ErrManifestMirror        = errors.New("manifest Mirror requires an approved selected-scope deletion contract")
)

// ManifestResolver reuses a configured scope's clients, identity and snapshot.
// Resolve may run concurrently; the caller owns the bounded entry pool and
// single planning consumer. It must not modify options or credentials in flight.
type ManifestResolver struct {
	root     common.ResourceString
	location common.Location
	options  InitResourceTraverserOptions
	template ResourceTraverser

	syncSubtree func(context.Context, ManifestEntry) error
}

// Only the destination scanner's client gets this policy. Payload validation
// and manifest acquisition must not inflate the scan request counts.
type manifestRequestCounter struct{ stats *common.ManifestStats }

func (p manifestRequestCounter) Do(req *policy.Request) (*http.Response, error) {
	switch req.Raw().Method {
	case http.MethodHead:
		p.stats.Heads.Add(1)
	case http.MethodGet:
		if req.Raw().URL.Query().Get("comp") == "list" {
			p.stats.Lists.Add(1)
		} else {
			p.stats.PropertyGets.Add(1)
		}
	}
	return req.Next()
}

func NewManifestResolver(ctx context.Context, root common.ResourceString, location common.Location, options InitResourceTraverserOptions) (*ManifestResolver, error) {
	if ctx == nil {
		return nil, errors.New("manifest context is required")
	}
	if options.ListOfFiles != nil || options.ListOfVersionIDs != nil || options.ListVersions ||
		options.PermanentDelete != common.EPermanentDeleteOption.None() {
		return nil, errors.New("manifest selection cannot be combined with list, version or permanent-delete selection")
	}
	if options.StripTopDir {
		return nil, errors.New("manifest root must be the configured directory, without a wildcard suffix")
	}
	switch location {
	case common.ELocation.Local():
		info, err := common.OSStat(root.ValueLocal())
		if err != nil {
			return nil, fmt.Errorf("inspect manifest source root: %w", err)
		}
		if !info.IsDir() {
			return nil, errors.New("manifest source root must be a directory")
		}
		if options.Credential == nil {
			options.Credential = &common.CredentialInfo{}
		}
	case common.ELocation.Blob(), common.ELocation.BlobFS(), common.ELocation.File(), common.ELocation.FileNFS(), common.ELocation.S3():
		if options.Credential == nil {
			return nil, errors.New("manifest resource credentials are required")
		}
		u, err := root.FullURL()
		if err != nil {
			return nil, err
		}
		if strings.HasSuffix(u.Path, "/*") {
			return nil, errors.New("manifest root must not contain a wildcard suffix")
		}
	default:
		return nil, fmt.Errorf("manifest resolution is not supported for %s", location)
	}
	options.Recursive = true
	if stats := options.ManifestStats; stats != nil {
		count := options.IncrementEnumeration
		options.IncrementEnumeration = func(kind common.EntityType) {
			stats.CountSource(kind)
			if count != nil {
				count(kind)
			}
		}
	}
	template, err := InitResourceTraverser(root, location, ctx, options)
	if err != nil {
		return nil, err
	}
	switch template.(type) {
	case *blobTraverser, *fileTraverser, *s3Traverser, *localTraverser:
	default:
		return nil, errors.New("manifest selection requires a single container, share, bucket or local directory")
	}
	return &ManifestResolver{root: root, location: location, options: options, template: template}, nil
}

func validateManifestEntry(entry ManifestEntry) error {
	if entry.Kind != ManifestExact && entry.Kind != ManifestSubtree {
		return errors.New("invalid manifest entry kind")
	}
	if entry.Path == "" || !utf8.ValidString(entry.Path) || strings.ContainsAny(entry.Path, "\\\x00") ||
		strings.HasPrefix(entry.Path, "/") {
		return errors.New("manifest path must be a nonempty UTF-8 source-relative path")
	}
	if strings.HasSuffix(entry.Path, "/") != (entry.Kind == ManifestSubtree) {
		return errors.New("only manifest subtrees must have a trailing slash")
	}
	for i, segment := range strings.Split(strings.TrimSuffix(entry.Path, "/"), "/") {
		if segment == "" || segment == "." || segment == ".." || i == 0 && strings.Contains(segment, ":") {
			return errors.New("manifest path contains an unsupported root or path segment")
		}
	}
	return nil
}

func manifestChildResource(root common.ResourceString, location common.Location, relativePath string) (common.ResourceString, error) {
	if location == common.ELocation.Local() {
		return root.CloneWithValue(filepath.Join(root.ValueLocal(), filepath.FromSlash(relativePath))), nil
	}
	u, err := url.Parse(root.Value)
	if err != nil {
		return common.ResourceString{}, err
	}
	// Append decoded path text once; URL.String escapes literal %, # and ?.
	// Preserve SAS/extra query fields and snapshot parameters on the root.
	u.Path = strings.TrimSuffix(u.Path, "/") + "/" + relativePath
	u.RawPath = ""
	return root.CloneWithValue(u.String()), nil
}

// Resolve performs strict lookup or literal subtree expansion. It never turns
// an exact lookup error into a prefix listing. Objects are relative to root,
// not to the selected child. An emit error cancels and is always returned.
func (r *ManifestResolver) Resolve(ctx context.Context, entry ManifestEntry, emit func(StoredObject) error) error {
	if err := validateManifestEntry(entry); err != nil {
		return err
	}
	if emit == nil {
		return errors.New("manifest object consumer is required")
	}
	if stats := r.options.ManifestStats; stats != nil {
		// Direct resolution calls emit synchronously. Exclude the nested
		// destination lookup and result-channel wait from source traversal.
		start := time.Now()
		var downstream time.Duration
		defer func() { stats.SourceNS.Add((time.Since(start) - downstream).Nanoseconds()) }()
		send := emit
		emit = func(object StoredObject) error {
			before := time.Now()
			err := send(object)
			downstream += time.Since(before)
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	child, err := manifestChildResource(r.root, r.location, entry.Path)
	if err != nil {
		return err
	}
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	state := &manifestTraversalState{kind: entry.Kind, path: entry.Path}
	traverser, err := r.childTraverser(workCtx, child, state)
	if err != nil {
		return fmt.Errorf("resolve manifest path %q: %w", entry.Path, err)
	}
	prefix := strings.TrimSuffix(entry.Path, "/")
	err = traverser.Traverse(nil, func(object StoredObject) error {
		state.markFound()
		if err := workCtx.Err(); err != nil {
			return err
		}
		if r.location == common.ELocation.Local() && UseSyncOrchestrator &&
			runtime.GOOS == "linux" && r.options.GetPropertiesInFrontend {
			name := child.ValueLocal()
			if object.relativePath != "" {
				name = filepath.Join(name, filepath.FromSlash(object.relativePath))
			}
			properties, err := common.GetExtendedProperties(name, object.entityType)
			if err != nil {
				state.record(err)
				return err
			}
			object.updateTimestamps(properties.GetLastWriteTime(), properties.GetChangeTime())
		}
		if object.relativePath == "" {
			object.relativePath = prefix
		} else {
			object.relativePath = prefix + "/" + object.relativePath
		}
		if err := emit(object); err != nil {
			state.record(err)
			cancel()
			return err
		}
		return nil
	}, nil)
	if err == nil && !state.hasFound() && entry.Kind == ManifestSubtree {
		err = ErrManifestEntryNotFound
	}
	if failure := errors.Join(err, state.failure(), ctx.Err()); failure != nil {
		return fmt.Errorf("resolve manifest path %q: %w", entry.Path, failure)
	}
	return nil
}

func (r *ManifestResolver) childTraverser(ctx context.Context, child common.ResourceString, state *manifestTraversalState) (ResourceTraverser, error) {
	count := func(kind common.EntityType) {
		if !state.window {
			state.markFound()
		}
		if r.options.IncrementEnumeration != nil {
			r.options.IncrementEnumeration(kind)
		}
	}
	recursive := state.kind == ManifestSubtree && !state.window
	switch template := r.template.(type) {
	case *localTraverser:
		options := r.options
		options.Recursive = recursive
		options.IncrementEnumeration = count
		t, err := newLocalTraverser(child.ValueLocal(), ctx, options)
		if err == nil {
			t.manifest = state
		}
		return t, err
	case *blobTraverser:
		u, err := child.FullURL()
		if err != nil {
			return nil, err
		}
		t := *template
		t.ctx, t.rawURL, t.manifest = ctx, u.String(), state
		if r.location == common.ELocation.BlobFS() {
			t.rawURL = strings.Replace(t.rawURL, ".dfs.", ".blob.", 1)
		}
		t.recursive = recursive
		t.parallelListing = state.window
		t.includeDirectoryOrPrefix = state.window
		t.incrementEnumerationCounter = count
		return &t, nil
	case *fileTraverser:
		u, err := child.FullURL()
		if err != nil {
			return nil, err
		}
		t := *template
		t.ctx, t.rawURL, t.manifest = ctx, u.String(), state
		t.recursive = recursive
		t.skipRootProperties = state.window
		t.includeExtendedInfo = state.window && template.includeExtendedInfo && r.options.SyncHashType == common.ESyncHashType.None()
		t.incrementEnumerationCounter = count
		return &t, nil
	case *s3Traverser:
		u, err := child.FullURL()
		if err != nil {
			return nil, err
		}
		t := *template
		t.rawURL, t.ctx, t.manifest = u, ctx, state
		// Keep the configured endpoint/provider interpretation rather than parsing
		// the appended literal object key as a fresh account/bucket URL.
		t.s3URLParts.ObjectKey = state.path
		if template.s3URLParts.ObjectKey != "" {
			t.s3URLParts.ObjectKey = strings.TrimSuffix(template.s3URLParts.ObjectKey, "/") + "/" + state.path
		}
		t.recursive = state.kind == ManifestSubtree
		t.incrementEnumerationCounter = count
		return &t, nil
	default:
		return nil, errors.New("unsupported manifest traverser")
	}
}

func validateManifestObjectPath(relativePath string) error {
	// Descendants of a selected subtree are storage names, not CSV entries.
	// In particular, flat object keys can contain repeated or trailing slashes.
	if relativePath == "" || strings.HasPrefix(relativePath, "/") ||
		!utf8.ValidString(relativePath) || strings.ContainsRune(relativePath, 0) {
		return errors.New("manifest destination lookup requires a valid job-relative object path")
	}
	return nil
}

// LookupDestination reads one destination object's properties, never its
// descendants. Only a genuine not-found result becomes nil. It supports the
// Azure destinations currently used by Storage Mover.
func (r *ManifestResolver) LookupDestination(ctx context.Context, relativePath string, fromTo common.FromTo) (*StoredObject, error) {
	if stats := r.options.manifestDestinationStats; stats != nil {
		start := time.Now()
		stats.Lookups.Add(1)
		defer func() { stats.LookupNS.Add(time.Since(start).Nanoseconds()) }()
	}
	if fromTo.To() != r.location {
		return nil, errors.New("manifest destination does not match the transfer direction")
	}
	if err := validateManifestObjectPath(relativePath); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	child, err := manifestDestinationResource(r.root, fromTo, relativePath)
	if err != nil {
		return nil, err
	}
	state := &manifestTraversalState{kind: ManifestExact, path: relativePath}
	traverser, err := r.childTraverser(ctx, child, state)
	if err != nil {
		return nil, err
	}
	var object StoredObject
	switch t := traverser.(type) {
	case *blobTraverser:
		parts, err := blob.ParseURL(t.rawURL)
		if err != nil {
			return nil, err
		}
		client, err := createBlobClientFromServiceClient(parts, t.serviceClient)
		if err != nil {
			return nil, err
		}
		props, lookupErr := client.GetProperties(ctx, &blob.GetPropertiesOptions{CPKInfo: t.cpkOptions.GetCPKInfo()})
		if bloberror.HasCode(lookupErr, bloberror.BlobNotFound) {
			return nil, nil
		}
		if lookupErr != nil {
			return nil, lookupErr
		}
		adapter := blobPropertiesResponseAdapter{&props}
		object = newStoredObject(nil, getObjectNameOnly(parts.BlobName), relativePath, getEntityType(props.Metadata),
			adapter.LastModified(), adapter.ContentLength(), adapter, adapter, props.Metadata, "")
		object.tryUpdateTimestampsFromMetadata(props.Metadata)
	case *fileTraverser:
		parts, err := file.ParseURL(t.rawURL)
		if err != nil {
			return nil, err
		}
		client, err := createFileClientFromServiceClient(parts, t.serviceClient)
		if err != nil {
			return nil, err
		}
		props, err := client.GetProperties(ctx, nil)
		if err == nil {
			adapter := shareFilePropertiesAdapter{&props}
			object = newStoredObject(nil, getObjectNameOnly(relativePath), relativePath, common.EEntityType.File(),
				adapter.LastModified(), adapter.ContentLength(), adapter, noBlobProps, props.Metadata, parts.ShareName)
			object.updateTimestamps(adapter.FileLastWriteTime(), adapter.FileChangeTime())
		} else {
			if !fileerror.HasCode(err, fileerror.ResourceNotFound, fileerror.ParentNotFound) {
				return nil, err
			}
			directory, err := createDirectoryClientFromServiceClient(parts, t.serviceClient)
			if err != nil {
				return nil, err
			}
			props, err := directory.GetProperties(ctx, nil)
			if fileerror.HasCode(err, fileerror.ResourceNotFound, fileerror.ParentNotFound) {
				return nil, nil
			}
			if err != nil {
				return nil, err
			}
			adapter := shareDirectoryPropertiesAdapter{&props}
			object = newStoredObject(nil, getObjectNameOnly(relativePath), relativePath, common.EEntityType.Folder(),
				adapter.LastModified(), 0, adapter, noBlobProps, props.Metadata, parts.ShareName)
			object.updateTimestamps(adapter.FileLastWriteTime(), adapter.FileChangeTime())
		}
	default:
		return nil, errors.New("manifest destination lookup supports only Azure Blob and Azure Files")
	}
	if r.options.IncrementEnumeration != nil {
		r.options.IncrementEnumeration(object.entityType)
	}
	return &object, nil
}

func manifestDestinationResource(root common.ResourceString, fromTo common.FromTo, relativePath string) (common.ResourceString, error) {
	u, err := url.Parse(root.Value)
	if err != nil {
		return common.ResourceString{}, err
	}
	u.RawPath = strings.TrimSuffix(u.EscapedPath(), "/") + pathEncodeRules("/"+relativePath, fromTo, false, false)
	u.Path, err = url.PathUnescape(u.RawPath)
	if err != nil {
		return common.ResourceString{}, err
	}
	return root.CloneWithValue(u.String()), nil
}

// Hash within the caller's resolver budget, retaining the original object's
// timestamps and entity properties rather than creating a per-entry hash pool.
func (t *localTraverser) manifestHashingProcessor(processor objectProcessor) objectProcessor {
	return func(object StoredObject) error {
		if object.entityType != common.EEntityType.File() {
			return processor(object)
		}
		if strings.HasSuffix(path.Base(object.relativePath), common.AzCopyHashDataStream) {
			return nil
		}
		if t.targetHashType != common.ESyncHashType.MD5() {
			return errors.New("unsupported manifest comparison hash")
		}
		name := t.fullPath
		if object.relativePath != "" {
			name = filepath.Join(name, filepath.FromSlash(object.relativePath))
		}
		digest, err := manifestFileMD5(t.appCtx, name)
		if err != nil {
			t.manifest.record(err)
			return err
		}
		object.md5 = digest
		return processor(object)
	}
}

func manifestFileMD5(ctx context.Context, name string) (digest []byte, err error) {
	f, err := os.Open(name)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	hash := md5.New()
	if _, err := io.Copy(hash, manifestContextReader{ctx: ctx, input: f}); err != nil {
		return nil, err
	}
	return hash.Sum(nil), nil
}

type manifestContextReader struct {
	ctx   context.Context
	input io.Reader
}

// Returning nil while draining keeps parallel.Walk's reader alive until its crawl joins.
func walkSelectedDirectory(ctx context.Context, root string, parallelism int, parallelStat bool, visit filepath.WalkFunc) error {
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var firstErr error
	parallel.Walk(workCtx, root, parallelism, parallelStat, func(name string, info os.FileInfo, walkErr error) error {
		if firstErr != nil {
			return nil
		}
		if err := visit(name, info, walkErr); err != nil {
			firstErr = err
			cancel()
		}
		return nil
	})
	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}

func (r manifestContextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.input.Read(p)
}

type manifestTraversalState struct {
	kind              ManifestEntryKind
	path              string
	window            bool // One non-recursive directory in a mounted-source Sync.
	destinationAbsent bool
	mu                sync.Mutex
	found             bool
	first             error
}

func (s *manifestTraversalState) markFound() {
	s.mu.Lock()
	s.found = true
	s.mu.Unlock()
}

func (s *manifestTraversalState) hasFound() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.found
}

func (s *manifestTraversalState) record(err error) {
	if s == nil || err == nil {
		return
	}
	s.mu.Lock()
	if s.first == nil {
		s.first = err
	}
	s.mu.Unlock()
}

func (s *manifestTraversalState) failure() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.first
}
