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
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"html"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/service"
	"github.com/Azure/azure-storage-azcopy/v10/common"
	"github.com/Azure/azure-storage-azcopy/v10/common/buildmode"
	"github.com/Azure/azure-storage-azcopy/v10/common/enum"
	"github.com/Azure/azure-storage-azcopy/v10/common/parallel"
	"github.com/Azure/azure-storage-azcopy/v10/ste"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type crawlTestLogger struct {
	common.ILoggerResetable
	mu       sync.Mutex
	messages []string
}

type flatListTestTransport func(*http.Request) (*http.Response, error)

func (f flatListTestTransport) Do(req *http.Request) (*http.Response, error) { return f(req) }

func TestFlatListDedicatedPool(t *testing.T) {
	t.Run("Routing", func(t *testing.T) {
		t.Setenv(enum.EEnvironmentVariable.MoverFlatListParallelism().Name, "1")
		captureCrawlLogs(t)
		server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprint(w, "response")
		}))
		defer server.Close()
		shared := server.Client()
		pool := &flatListPoolTransport{shared: shared}
		for _, listing := range []bool{false, true, true, false} {
			var reused, fresh atomic.Int32
			ctx := httptrace.WithClientTrace(context.Background(), &httptrace.ClientTrace{
				GotConn: func(info httptrace.GotConnInfo) {
					if info.Reused {
						reused.Add(1)
					} else {
						fresh.Add(1)
					}
				},
			})
			existing := pool.listing
			if listing {
				ctx = context.WithValue(ctx, flatListPoolKey{}, struct{}{})
			}
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL, nil)
			require.NoError(t, err)
			resp, err := pool.Do(req)
			require.NoError(t, err)
			_, err = io.Copy(io.Discard, resp.Body)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())
			if existing == nil {
				require.EqualValues(t, 1, fresh.Load(), "first listing must not reuse the transfer connection")
			} else {
				require.EqualValues(t, 1, reused.Load(), "each path must retain and reuse its own pool")
			}
			if !listing && existing == nil {
				require.Nil(t, pool.listing, "non-listing requests must not create a pool")
			}
		}
		require.NotSame(t, shared, pool.listing)
		isolated := pool.listing.Transport.(*http.Transport)
		defer isolated.CloseIdleConnections()
		require.Equal(t, 4, isolated.MaxConnsPerHost)
		require.Equal(t, 4, isolated.MaxIdleConnsPerHost)
		require.Equal(t, 4, isolated.MaxIdleConns)
		require.Zero(t, shared.Transport.(*http.Transport).MaxConnsPerHost)
	})

	t.Run("Settings", func(t *testing.T) {
		source := &http.Transport{
			DisableCompression:  true,
			IdleConnTimeout:     180 * time.Second,
			TLSHandshakeTimeout: 10 * time.Second,
			ReadBufferSize:      65536, WriteBufferSize: 65536,
			TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12},
			MaxConnsPerHost: 1024,
		}
		shared := &http.Client{Transport: source, Timeout: time.Minute}
		client, err := common.NewIsolatedHTTPClient(shared, 4)
		require.NoError(t, err)
		cloned := client.Transport.(*http.Transport)
		require.NotSame(t, source, cloned)
		require.Equal(t, shared.Timeout, client.Timeout)
		require.Equal(t, source.DisableCompression, cloned.DisableCompression)
		require.Equal(t, source.DisableKeepAlives, cloned.DisableKeepAlives)
		require.Equal(t, source.IdleConnTimeout, cloned.IdleConnTimeout)
		require.Equal(t, source.TLSHandshakeTimeout, cloned.TLSHandshakeTimeout)
		require.Equal(t, source.ReadBufferSize, cloned.ReadBufferSize)
		require.Equal(t, source.WriteBufferSize, cloned.WriteBufferSize)
		require.Equal(t, source.TLSClientConfig.MinVersion, cloned.TLSClientConfig.MinVersion)
		require.Equal(t, 1024, source.MaxConnsPerHost)
		require.Equal(t, 4, cloned.MaxConnsPerHost)
	})

	t.Run("Error", func(t *testing.T) {
		pool := &flatListPoolTransport{shared: &http.Client{}}
		ctx := context.WithValue(context.Background(), flatListPoolKey{}, struct{}{})
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://example.com", nil)
		require.NoError(t, err)
		for i := 0; i < 2; i++ {
			resp, err := pool.Do(req)
			require.Nil(t, resp)
			require.ErrorContains(t, err, "cannot isolate shared HTTP transport")
		}
	})

	t.Run("Enablement", func(t *testing.T) {
		t.Setenv(enum.EEnvironmentVariable.MoverFlatListParallelism().Name, "1")
		for _, legacyFlag := range []string{"", "false", "true"} {
			t.Run(fmt.Sprintf("legacyFlag=%q", legacyFlag), func(t *testing.T) {
				t.Setenv("MOVER_FLAT_LIST_DEDICATED_POOL", legacyFlag)
				captureFlatListLogs(t)
				server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Type", "application/xml")
					fmt.Fprint(w, `<EnumerationResults><Blobs></Blobs><NextMarker></NextMarker></EnumerationResults>`)
				}))
				defer server.Close()
				options := CreateClientOptions(nil, nil, nil)
				pool, enabled := options.Transport.(*flatListPoolTransport)
				require.Equal(t, buildmode.HighPerf(), enabled)
				if enabled {
					require.Same(t, common.GetGlobalHTTPClient(nil), pool.shared)
					require.Nil(t, pool.listing, "listing pool must be created lazily")
					pool.shared = server.Client()
				} else {
					options.Transport = server.Client()
				}
				client, err := container.NewClientWithNoCredential(server.URL+"/c", &container.ClientOptions{
					ClientOptions: options,
				})
				require.NoError(t, err)
				traverser := &BlobTraverser{
					ctx: context.Background(), recursive: true,
					FlatListingEnabled: buildmode.HighPerf(),
				}
				err = traverser.serialList(client, "c", "", "", NoPreProccessor, func(StoredObject) error {
					t.Error("empty listing must not deliver an object")
					return nil
				}, nil)
				require.NoError(t, err)
				if enabled {
					require.NotNil(t, pool.listing, "flat requests must use the dedicated pool")
					defer pool.listing.CloseIdleConnections()
				}
			})
		}
	})
}

func (l *crawlTestLogger) ShouldLog(common.LogLevel) bool { return false }
func (l *crawlTestLogger) Log(_ common.LogLevel, message string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.messages = append(l.messages, message)
}
func (l *crawlTestLogger) text() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Join(l.messages, "\n")
}

type crawlTestLifecycle struct{ common.LifecycleMgr }

func (*crawlTestLifecycle) Info(string) {}
func (*crawlTestLifecycle) Warn(string) {}

func captureCrawlLogs(t *testing.T) *crawlTestLogger {
	t.Helper()
	logger := &crawlTestLogger{}
	oldLogger, oldLCM := common.AzcopyScanningLogger, common.GetLifecycleMgr()
	common.AzcopyScanningLogger = logger
	common.SetLifecycleMgr(&crawlTestLifecycle{})
	t.Cleanup(func() {
		common.AzcopyScanningLogger = oldLogger
		common.SetLifecycleMgr(oldLCM)
	})
	return logger
}

type crawlStatsTestLifecycle struct {
	common.LifecycleMgr
	crawlTestLogger
}

func (l *crawlStatsTestLifecycle) Info(message string) {
	l.Log(common.LogInfo, message)
}

func (l *crawlStatsTestLifecycle) Warn(message string) {
	l.Log(common.LogWarning, message)
}

func captureFlatListLogs(t *testing.T) *crawlTestLogger {
	t.Helper()
	scanning := captureCrawlLogs(t)
	console := &crawlStatsTestLifecycle{}
	common.SetLifecycleMgr(console)
	t.Cleanup(func() {
		assert.NotContains(t, scanning.text(), "[FlatList", "flat-list diagnostics must not write to the scanning log")
	})
	return &console.crawlTestLogger
}

func TestResolveHighPerfMaxQueueDirs(t *testing.T) {
	captureCrawlLogs(t)
	for _, tc := range []struct {
		value string
		want  int
	}{
		{"", 50_000_000},
		{"   ", 50_000_000},
		{"100000000", 100_000_000},
		{" 1234567 ", 1_234_567},
		{"0", 50_000_000},
		{"-1", 50_000_000},
		{"invalid", 50_000_000},
		{"999999999999999999999", 50_000_000},
		{"17", 17}, // A subsequent job's override must be reread.
	} {
		t.Run(tc.value, func(t *testing.T) {
			t.Setenv("MOVER_HIGH_PERF_MAX_QUEUED_DIRS", tc.value)
			want := tc.want
			if !buildmode.HighPerf() {
				want = 0
			}
			assert.Equal(t, want, ResolveHighPerfMaxQueueDirs())
		})
	}
}

func TestBlobCrawlStatsLifecycle(t *testing.T) {
	for _, cancelParent := range []bool{false, true} {
		t.Run(fmt.Sprintf("cancelParent=%t", cancelParent), func(t *testing.T) {
			logger := captureCrawlLogs(t)
			console := &crawlStatsTestLifecycle{}
			common.SetLifecycleMgr(console)
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				stats := &parallel.CrawlStats{ActiveWorkers: 7, QueuedDirs: 42, PeakQueuedDirs: 123, MaxQueueDirectories: 50_000_000}
				stop := StartBlobCrawlStats(ctx, stats, 100, true)
				defer stop()
				synctest.Wait()
				time.Sleep(59 * time.Second)
				synctest.Wait()
				assert.NotContains(t, console.text(), "[CrawlStats]")
				time.Sleep(time.Second)
				synctest.Wait()
				if buildmode.HighPerf() {
					assert.Contains(t, console.text(), "[CrawlConfig] mode=blob-parallel, crawlParallelism=100, maxQueueDirectories=50000000, randomDequeue=true")
					assert.Contains(t, console.text(), "[CrawlStats] mode=blob-parallel, activeWorkers=7/100, queuedDirs=42")
					assert.Contains(t, console.text(), "peakQueuedDirs=123, final=false")
				}
				if cancelParent {
					cancel()
					synctest.Wait()
				}
				stop()
				if buildmode.HighPerf() {
					assert.Contains(t, console.text(), "peakQueuedDirs=123, final=true")
				} else {
					assert.Empty(t, console.text())
				}
				before := console.text()
				time.Sleep(60 * time.Second)
				synctest.Wait()
				assert.Equal(t, before, console.text(), "monitor must stop when enumeration exits")
				assert.Empty(t, logger.text(), "crawl diagnostics must not write to the scanning log")
			})
		})
	}
}

func TestBlobParallelCrawlConfiguration(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		fmt.Fprint(w, `<?xml version="1.0" encoding="utf-8"?><EnumerationResults><Blobs/><NextMarker/></EnumerationResults>`)
	}))
	defer server.Close()
	client, err := container.NewClientWithNoCredential(server.URL+"/container", nil)
	if !assert.NoError(t, err) {
		return
	}
	oldParallelism := EnumerationParallelism
	EnumerationParallelism = 100
	defer func() { EnumerationParallelism = oldParallelism }()
	for _, override := range []string{"", "12345"} {
		for _, suppress := range []bool{false, true} {
			t.Run(fmt.Sprintf("override=%s/suppress=%t", override, suppress), func(t *testing.T) {
				logger := captureCrawlLogs(t)
				console := &crawlStatsTestLifecycle{}
				common.SetLifecycleMgr(console)
				t.Setenv("MOVER_HIGH_PERF_MAX_QUEUED_DIRS", override)
				blobTraverser := NewBlobTraverser(server.URL+"/container", nil, context.Background(),
					InitResourceTraverserOptions{Recursive: true, SuppressCrawlStats: suppress})
				err := blobTraverser.ParallelList(client, "container", "", "", nil, func(StoredObject) error {
					t.Error("empty listing must not emit objects")
					return nil
				}, nil)
				assert.NoError(t, err)
				if buildmode.HighPerf() && !suppress {
					want := "50000000"
					if override != "" {
						want = override
					}
					assert.Contains(t, console.text(), "crawlParallelism=100, maxQueueDirectories="+want)
					assert.Contains(t, console.text(), "activeWorkers=0/100, queuedDirs=0")
					assert.Contains(t, console.text(), "final=true")
				} else {
					assert.NotContains(t, console.text(), "[CrawlConfig]")
					assert.NotContains(t, console.text(), "[CrawlStats]")
				}
				assert.NotContains(t, logger.text(), "[CrawlConfig]")
				assert.NotContains(t, logger.text(), "[CrawlStats]")
			})
		}
	}
}

func TestFlatListingSelection(t *testing.T) {
	t.Setenv("AZCOPY_DISABLE_HIERARCHICAL_SCAN", "")
	blob := common.ELocation.Blob()
	for _, tc := range []struct {
		name string
		flat bool
		hns  bool
		dest common.Location
		want bool
	}{
		{"FNS-FNS opt in", true, false, blob, true},
		{"unknown source", false, false, blob, false},
		{"HNS-FNS", true, true, blob, false},
		{"FNS-HNS", true, false, common.ELocation.BlobFS(), false},
		{"FNS-Files", true, false, common.ELocation.File(), false},
		{"FNS-local", true, false, common.ELocation.Local(), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			traverser := NewBlobTraverser("https://example.blob.core.windows.net/c", nil, context.Background(),
				InitResourceTraverserOptions{FlatListing: tc.flat, Recursive: true, DestResourceType: &tc.dest},
				BlobTraverserOptions{IsDFS: &tc.hns})
			require.Equal(t, !tc.want, traverser.ParallelListing)
			require.Equal(t, tc.want, traverser.FlatListingEnabled)
		})
	}
	t.Run("legacy flat scan is not opted in", func(t *testing.T) {
		t.Setenv("AZCOPY_DISABLE_HIERARCHICAL_SCAN", "true")
		traverser := NewBlobTraverser("https://example.blob.core.windows.net/c", nil, context.Background(),
			InitResourceTraverserOptions{Recursive: true, DestResourceType: &blob})
		require.False(t, traverser.ParallelListing)
		require.False(t, traverser.FlatListingEnabled)
	})
	t.Run("unknown destination is not opted in", func(t *testing.T) {
		traverser := NewBlobTraverser("https://example.blob.core.windows.net/c", nil, context.Background(),
			InitResourceTraverserOptions{FlatListing: true, Recursive: true})
		require.False(t, traverser.FlatListingEnabled)
	})
}

// flatTestListing exercises the real SDK pager and blob object construction, without Azure access.
type flatTestListing struct {
	traverser *BlobTraverser
}

func (f *flatTestListing) IsDirectory(bool) (bool, error) { return true, nil }

func (f *flatTestListing) Traverse(pre objectMorpher, processor ObjectProcessor, filters []ObjectFilter) error {
	return f.traverser.Traverse(pre, processor, filters)
}

func newFlatTestListing(t *testing.T, ctx context.Context, pages [][]string, prefix string,
	beforePage func(int, http.ResponseWriter, *http.Request) bool, arrowResponse ...bool) (*flatTestListing, *atomic.Int32) {
	t.Helper()
	// These fixtures describe one serial stream, without range-aware server responses.
	t.Setenv(enum.EEnvironmentVariable.MoverFlatListParallelism().Name, "1")
	calls := &atomic.Int32{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			assert.Equal(t, "2025-05-05", r.Header.Get("x-ms-version"))
			w.Header().Set("x-ms-error-code", "BlobNotFound")
			w.WriteHeader(http.StatusNotFound)
			return
		}
		calls.Add(1)
		require.Equal(t, "list", r.URL.Query().Get("comp"))
		require.Empty(t, r.URL.Query().Get("delimiter"))
		require.Equal(t, prefix, r.URL.Query().Get("prefix"))
		assert.Equal(t, "2026-06-06", r.Header.Get("x-ms-version"))
		assert.Contains(t, r.Header.Get("Accept"), "application/vnd.apache.arrow.stream")
		assert.Contains(t, r.URL.Query().Get("include"), "metadata")
		page := 0
		if marker := r.URL.Query().Get("marker"); marker != "" {
			var err error
			page, err = strconv.Atoi(marker)
			require.NoError(t, err)
		}
		if beforePage != nil && !beforePage(page, w, r) {
			return
		}
		if page >= len(pages) {
			t.Errorf("unexpected page %d", page)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		nextMarker := ""
		if page+1 < len(pages) {
			nextMarker = strconv.Itoa(page + 1)
		}
		w.Header().Set("x-ms-version", "2026-06-06")
		if len(arrowResponse) == 0 || arrowResponse[0] {
			data := flatTestArrowPage(t, pages[page], prefix, nextMarker)
			w.Header().Set("Content-Type", "application/vnd.apache.arrow.stream")
			_, err := w.Write(data)
			if ctx.Err() == nil {
				assert.NoError(t, err)
			}
			return
		}
		w.Header().Set("Content-Type", "application/xml")
		fmt.Fprint(w, `<EnumerationResults><Blobs>`)
		for _, name := range pages[page] {
			fmt.Fprintf(w, `<Blob><Name>%s</Name><Properties><Last-Modified>Sun, 13 Sep 2020 12:26:40 GMT</Last-Modified><Etag>etag</Etag><Content-Length>1</Content-Length><BlobType>BlockBlob</BlobType></Properties></Blob>`,
				html.EscapeString(prefix+name))
		}
		fmt.Fprint(w, `</Blobs><NextMarker>`)
		if page+1 < len(pages) {
			fmt.Fprint(w, page+1)
		}
		fmt.Fprint(w, `</NextMarker></EnumerationResults>`)
	}))
	t.Cleanup(server.Close)
	// localhost avoids the SDK's IP-address emulator URL parsing rules.
	endpoint := strings.Replace(server.URL, "127.0.0.1", "localhost", 1)
	options := azcore.ClientOptions{PerCallPolicies: []policy.Policy{ste.NewVersionPolicy()}}
	client, err := service.NewClientWithNoCredential(endpoint, &service.ClientOptions{ClientOptions: options})
	require.NoError(t, err)
	location := common.ELocation.Blob()
	ctx = context.WithValue(ctx, ste.ServiceAPIVersionOverride, "2025-05-05")
	traverser := NewBlobTraverser(endpoint+"/c/"+prefix, client, ctx,
		InitResourceTraverserOptions{FlatListing: true, Recursive: true, DestResourceType: &location})
	return &flatTestListing{traverser}, calls
}

func flatTestArrowPage(t *testing.T, names []string, prefix, nextMarker string) []byte {
	t.Helper()
	md := arrow.NewMetadata([]string{"NextMarker", "NumberOfRecords"}, []string{nextMarker, strconv.Itoa(len(names))})
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "Name", Type: arrow.BinaryTypes.String},
		{Name: "Last-Modified", Type: &arrow.TimestampType{Unit: arrow.Microsecond}},
		{Name: "Etag", Type: arrow.BinaryTypes.String},
		{Name: "Content-Length", Type: arrow.PrimitiveTypes.Int64},
		{Name: "BlobType", Type: arrow.BinaryTypes.String},
		{Name: "Metadata", Type: arrow.MapOf(arrow.BinaryTypes.String, arrow.BinaryTypes.String)},
		{Name: "Tags", Type: arrow.MapOf(arrow.BinaryTypes.String, arrow.BinaryTypes.String)},
		{Name: "Content-MD5", Type: arrow.BinaryTypes.String},
	}, &md)
	builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer builder.Release()
	for _, name := range names {
		builder.Field(0).(*array.StringBuilder).Append(prefix + name)
		builder.Field(1).(*array.TimestampBuilder).Append(arrow.Timestamp(time.Unix(1600000000, 0).UnixMicro()))
		builder.Field(2).(*array.StringBuilder).Append("etag")
		builder.Field(3).(*array.Int64Builder).Append(1)
		builder.Field(4).(*array.StringBuilder).Append("BlockBlob")
		metadata := builder.Field(5).(*array.MapBuilder)
		metadata.Append(true)
		if strings.HasSuffix(name, "/") {
			metadata.KeyBuilder().(*array.StringBuilder).Append("hdi_isfolder")
			metadata.ItemBuilder().(*array.StringBuilder).Append("true")
		} else {
			metadata.KeyBuilder().(*array.StringBuilder).Append("owner")
			metadata.ItemBuilder().(*array.StringBuilder).Append("test")
		}
		tags := builder.Field(6).(*array.MapBuilder)
		tags.Append(true)
		tags.KeyBuilder().(*array.StringBuilder).Append("kind")
		tags.ItemBuilder().(*array.StringBuilder).Append("test")
		builder.Field(7).(*array.StringBuilder).Append("AAAAAAAAAAAAAAAAAAAAAA==")
	}
	record := builder.NewRecordBatch()
	defer record.Release()
	var data bytes.Buffer
	writer := ipc.NewWriter(&data, ipc.WithSchema(schema))
	require.NoError(t, writer.Write(record))
	require.NoError(t, writer.Close())
	return data.Bytes()
}

func TestFlatPhotonRetriesPreserveHeaders(t *testing.T) {
	var attempts atomic.Int32
	listing, calls := newFlatTestListing(t, context.Background(), [][]string{{"nested/file"}}, "",
		func(_ int, w http.ResponseWriter, _ *http.Request) bool {
			if attempts.Add(1) == 1 {
				w.Header().Set("x-ms-error-code", "ServerBusy")
				w.Header().Set("x-ms-retry-after-ms", "1")
				w.WriteHeader(http.StatusServiceUnavailable)
				fmt.Fprint(w, `<Error><Code>ServerBusy</Code><Message>busy</Message></Error>`)
				return false
			}
			return true
		})
	var paths []string
	require.NoError(t, listing.Traverse(NoPreProccessor, func(obj StoredObject) error {
		paths = append(paths, obj.RelativePath)
		return nil
	}, nil))
	require.EqualValues(t, 2, calls.Load())
	require.Equal(t, []string{"nested/file"}, paths)
}

func TestFlatPhotonDoesNotChangeLegacyRequests(t *testing.T) {
	t.Setenv("AZCOPY_DISABLE_HIERARCHICAL_SCAN", "")
	for _, hierarchical := range []bool{false, true} {
		t.Run(fmt.Sprintf("hierarchical=%t", hierarchical), func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				assert.Equal(t, "2025-05-05", r.Header.Get("x-ms-version"))
				assert.NotContains(t, r.Header.Get("Accept"), "apache.arrow")
				if hierarchical && r.Method == http.MethodGet {
					assert.Equal(t, "/", r.URL.Query().Get("delimiter"))
				}
				w.Header().Set("Content-Type", "application/xml")
				fmt.Fprint(w, `<EnumerationResults><Blobs></Blobs><NextMarker></NextMarker></EnumerationResults>`)
			}))
			defer server.Close()
			endpoint := strings.Replace(server.URL, "127.0.0.1", "localhost", 1)
			client, err := service.NewClientWithNoCredential(endpoint, &service.ClientOptions{
				ClientOptions: azcore.ClientOptions{PerCallPolicies: []policy.Policy{ste.NewVersionPolicy()}},
			})
			require.NoError(t, err)
			ctx := context.WithValue(context.Background(), ste.ServiceAPIVersionOverride, "2025-05-05")
			location := common.ELocation.Blob()
			traverser := NewBlobTraverser(endpoint+"/c", client, ctx,
				InitResourceTraverserOptions{Recursive: true, DestResourceType: &location})
			require.False(t, traverser.FlatListingEnabled)
			traverser.ParallelListing = hierarchical
			require.NoError(t, traverser.Traverse(NoPreProccessor, func(StoredObject) error { return nil }, nil))
			require.Positive(t, calls.Load())
		})
	}
}

func newFlatPrefetchTestClient(t *testing.T, transport policy.Transporter) *container.Client {
	t.Helper()
	t.Setenv(enum.EEnvironmentVariable.MoverFlatListParallelism().Name, "1")
	client, err := container.NewClientWithNoCredential("https://example.blob.core.windows.net/c", &container.ClientOptions{
		ClientOptions: azcore.ClientOptions{
			Transport: transport,
		},
	})
	require.NoError(t, err)
	return client
}

func TestListBlobsRetries503PreservePage(t *testing.T) {
	for _, mode := range []string{"xml", "arrow", "hierarchy"} {
		t.Run(mode, func(t *testing.T) {
			captureCrawlLogs(t)
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Hour)
				defer cancel()
				failures := map[string]int{"": 2, "resume/+=": 25, "last/=+": 1}
				calls := make(map[string]int)
				lastAttempt := make(map[string]time.Time)
				client, err := container.NewClientWithNoCredential("https://example.blob.core.windows.net/c", &container.ClientOptions{
					ClientOptions: azcore.ClientOptions{
						Retry: policy.RetryOptions{MaxRetries: -1},
						Transport: flatListTestTransport(func(req *http.Request) (*http.Response, error) {
							q := req.URL.Query()
							assert.Equal(t, "root/", q.Get("prefix"))
							assert.Contains(t, q.Get("include"), "metadata")
							assert.Contains(t, q.Get("include"), "tags")
							if mode == "arrow" {
								assert.Equal(t, "root/m", q.Get("startFrom"))
								assert.Equal(t, "root/n", q.Get("endBefore"))
								assert.Contains(t, strings.Join(req.Header["accept"], ","), "application/vnd.apache.arrow.stream")
							}
							if mode == "hierarchy" {
								assert.Equal(t, "/", q.Get("delimiter"))
							}
							marker := q.Get("marker")
							if previous, ok := lastAttempt[marker]; ok {
								assert.GreaterOrEqual(t, time.Since(previous), time.Second)
								assert.LessOrEqual(t, time.Since(previous), time.Minute)
							}
							lastAttempt[marker] = time.Now()
							calls[marker]++
							if calls[marker] <= failures[marker] {
								return &http.Response{
									StatusCode: http.StatusServiceUnavailable,
									Header:     http.Header{"X-Ms-Error-Code": {"ServerBusy"}},
									Body:       io.NopCloser(strings.NewReader("<Error><Code>ServerBusy</Code></Error>")),
									Request:    req,
								}, nil
							}
							var names []string
							var next string
							switch marker {
							case "":
								names, next = []string{"ma"}, "resume/+="
							case "resume/+=":
								next = "last/=+"
							case "last/=+":
								names = []string{"mb"}
							default:
								return nil, fmt.Errorf("unexpected marker %q", marker)
							}
							contentType := "application/xml"
							var body []byte
							if mode == "arrow" {
								contentType = "application/vnd.apache.arrow.stream"
								body = flatTestArrowPage(t, names, "root/", next)
							} else {
								var xml strings.Builder
								xml.WriteString("<EnumerationResults><Blobs>")
								for _, name := range names {
									fmt.Fprintf(&xml, "<Blob><Name>root/%s</Name><Properties><Last-Modified>Sun, 13 Sep 2020 12:26:40 GMT</Last-Modified><Etag>etag</Etag><Content-Length>1</Content-Length><BlobType>BlockBlob</BlobType></Properties></Blob>", name)
								}
								fmt.Fprintf(&xml, "</Blobs><NextMarker>%s</NextMarker></EnumerationResults>", next)
								body = []byte(xml.String())
							}
							return &http.Response{
								StatusCode: http.StatusOK,
								Header:     http.Header{"Content-Type": {contentType}},
								Body:       io.NopCloser(bytes.NewReader(body)),
								Request:    req,
							}, nil
						}),
					},
				})
				require.NoError(t, err)
				traverser := &BlobTraverser{ctx: ctx, recursive: true, FlatListingEnabled: mode == "arrow", s2sPreserveSourceTags: true}
				var paths []string
				process := func(obj StoredObject) error {
					paths = append(paths, obj.RelativePath)
					return nil
				}
				if mode == "hierarchy" {
					err = traverser.ParallelList(client, "c", "root/", "", NoPreProccessor, process, nil)
				} else {
					var bounds *flatListRange
					if mode == "arrow" {
						bounds = &flatListRange{start: "m", end: "n"}
					}
					err = traverser.serialListRange(client, "c", "root/", "", NoPreProccessor, process, nil, bounds)
				}
				if !buildmode.HighPerf() {
					require.ErrorContains(t, err, "503")
					require.Empty(t, paths)
					require.Equal(t, map[string]int{"": 1}, calls, "standard profile must not retry after the SDK returns 503")
					return
				}
				require.NoError(t, err)
				require.Equal(t, []string{"ma", "mb"}, paths)
				require.Equal(t, map[string]int{"": 3, "resume/+=": 26, "last/=+": 2}, calls)
			})
		})
	}
}

type arrowReadFailure struct{ err error }

func (r arrowReadFailure) Read([]byte) (int, error) { return 0, r.err }

func TestListBlobsArrowBodyReadRecovery(t *testing.T) {
	for _, readErr := range []error{errors.New("read tcp: connection reset by peer"), io.ErrUnexpectedEOF} {
		t.Run(readErr.Error(), func(t *testing.T) {
			captureCrawlLogs(t)
			synctest.Test(t, func(t *testing.T) {
				calls := map[string]int{}
				client := newFlatPrefetchTestClient(t, flatListTestTransport(func(req *http.Request) (*http.Response, error) {
					q := req.URL.Query()
					assert.Equal(t, "root/", q.Get("prefix"))
					assert.Equal(t, "root/c", q.Get("startFrom"))
					assert.Equal(t, "root/d", q.Get("endBefore"))
					marker := q.Get("marker")
					calls[marker]++
					names, next := []string{"ca"}, "page/2+="
					if marker != "" {
						assert.Equal(t, "page/2+=", marker)
						names, next = []string{"cb", "cc"}, ""
					}
					page := flatTestArrowPage(t, names, "root/", next)
					var body io.Reader = bytes.NewReader(page)
					if calls[marker] <= 5 {
						body = io.MultiReader(bytes.NewReader(page[:len(page)-32]), arrowReadFailure{readErr})
					}
					return &http.Response{
						StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/vnd.apache.arrow.stream"}},
						Body: io.NopCloser(body), Request: req,
					}, nil
				}))
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
				defer cancel()
				traverser := &BlobTraverser{ctx: ctx, recursive: true, FlatListingEnabled: true}
				var paths []string
				err := traverser.serialListRange(client, "c", "root/", "", NoPreProccessor, func(obj StoredObject) error {
					paths = append(paths, obj.RelativePath)
					return nil
				}, nil, &flatListRange{start: "c", end: "d"})
				require.NoError(t, err)
				require.Equal(t, []string{"ca", "cb", "cc"}, paths)
				require.Equal(t, map[string]int{"": 6, "page/2+=": 6}, calls)
			})
		})
	}
}

func TestListBlobsArrowReadRequestDiagnostics(t *testing.T) {
	for _, noFinalResponse := range []bool{false, true} {
		t.Run(fmt.Sprintf("noFinalResponse=%t", noFinalResponse), func(t *testing.T) {
			logger := captureCrawlLogs(t)
			synctest.Test(t, func(t *testing.T) {
				calls := 0
				client, err := container.NewClientWithNoCredential("https://example.blob.core.windows.net/c?sig=test-secret",
					&container.ClientOptions{ClientOptions: azcore.ClientOptions{
						Retry: policy.RetryOptions{MaxRetries: -1},
						Transport: flatListTestTransport(func(req *http.Request) (*http.Response, error) {
							header := http.Header{"Content-Type": {"application/vnd.apache.arrow.stream"}}
							if calls != 2 {
								header.Set("x-ms-request-id", fmt.Sprintf("server-%d", calls))
								// Exercise the fallback when the service does not echo the client ID.
								req.Header.Set("x-ms-client-request-id", fmt.Sprintf("client-%d", calls))
							} else {
								req.Header.Del("x-ms-client-request-id")
							}
							req.Header.Set("Authorization", "test-authorization")
							page := flatTestArrowPage(t, []string{"a"}, "", "")
							return &http.Response{
								StatusCode: http.StatusOK, Header: header, Request: req,
								Body: io.NopCloser(io.MultiReader(bytes.NewReader(page[:len(page)-32]), arrowReadFailure{io.ErrUnexpectedEOF})),
							}, nil
						}),
					}})
				require.NoError(t, err)
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
				defer cancel()
				_, err = listBlobsWithRetry(ctx, func(ctx context.Context) (container.ListBlobsFlatResponse, error) {
					calls++
					if noFinalResponse && calls == 6 {
						return container.ListBlobsFlatResponse{}, errors.New("failed to parse Arrow IPC response: error reading Arrow record batches: unexpected EOF")
					}
					return client.NewListBlobsFlatPager(&container.ListBlobsFlatOptions{
						ResponseFormat: container.StorageResponseFormatArrow,
					}).NextPage(ctx)
				})
				require.ErrorContains(t, err, "unexpected EOF")
				require.Equal(t, 6, calls)
				lines := strings.Split(logger.text(), "\n")
				require.Len(t, lines, 6)
				for i, line := range lines {
					attempt := i + 1
					require.Contains(t, line, "reason=arrow-body-read")
					require.Regexp(t, `time=\d{4}-\d\d-\d\dT\S+Z`, line)
					if attempt == 2 || (attempt == 6 && noFinalResponse) {
						require.Contains(t, line, `x-ms-request-id="unavailable"`)
						require.Contains(t, line, `x-ms-client-request-id="unavailable"`)
					} else {
						require.Contains(t, line, fmt.Sprintf(`x-ms-request-id="server-%d"`, attempt))
						require.Contains(t, line, fmt.Sprintf(`x-ms-client-request-id="client-%d"`, attempt))
					}
					status := 200
					if attempt == 6 && noFinalResponse {
						status = 0
					}
					require.Contains(t, line, fmt.Sprintf("http_status=%d", status))
				}
				require.Contains(t, lines[5], "retries_exhausted=5")
				for _, sensitive := range []string{"test-secret", "test-authorization", "sig=", "https://"} {
					require.NotContains(t, logger.text(), sensitive)
				}
			})
		})
	}
}

func TestListBlobsTerminalArrowRequestDiagnostics(t *testing.T) {
	for _, invalidRecord := range []bool{false, true} {
		t.Run(fmt.Sprintf("invalidRecord=%t", invalidRecord), func(t *testing.T) {
			logger := captureCrawlLogs(t)
			calls := 0
			client := newFlatPrefetchTestClient(t, flatListTestTransport(func(req *http.Request) (*http.Response, error) {
				calls++
				var body io.Reader = arrowReadFailure{errors.New("invalid Arrow schema")}
				if invalidRecord {
					page := flatTestArrowPage(t, []string{"a"}, "", "")
					body = io.MultiReader(bytes.NewReader(page[:len(page)-32]),
						arrowReadFailure{errors.New("invalid record https://example.invalid/?sig=test-secret")})
				}
				return &http.Response{
					StatusCode: http.StatusOK, Request: req,
					Header: http.Header{
						"Content-Type":           {"application/vnd.apache.arrow.stream"},
						"X-Ms-Request-Id":        {"terminal-server"},
						"X-Ms-Client-Request-Id": {"terminal-client"},
					},
					Body: io.NopCloser(body),
				}, nil
			}))
			_, err := listBlobsWithRetry(context.Background(), func(ctx context.Context) (container.ListBlobsFlatResponse, error) {
				return client.NewListBlobsFlatPager(&container.ListBlobsFlatOptions{
					ResponseFormat: container.StorageResponseFormatArrow,
				}).NextPage(ctx)
			})
			require.ErrorContains(t, err, "failed to parse Arrow IPC response: ")
			require.Equal(t, 1, calls, "terminal Arrow failures must not retry")
			require.Equal(t, 1, strings.Count(logger.text(), "[ListBlobsFailure]"))
			require.Contains(t, logger.text(), "reason=arrow-parse non_retryable=true attempt=1")
			require.Contains(t, logger.text(), `http_status=200 x-ms-request-id="terminal-server" x-ms-client-request-id="terminal-client"`)
			require.Regexp(t, `time=\d{4}-\d\d-\d\dT\S+Z`, logger.text())
			require.NotContains(t, logger.text(), "[ListBlobsRetry]")
			require.NotContains(t, logger.text(), "test-secret")
			require.NotContains(t, logger.text(), "https://")
		})
	}
}

func TestListBlobsArrowReadRetryPolicy(t *testing.T) {
	prefix := "failed to parse Arrow IPC response: error reading Arrow record batches: "
	for _, interleave503 := range []bool{false, true} {
		t.Run(fmt.Sprintf("retry limit/interleave503=%t", interleave503), func(t *testing.T) {
			if interleave503 && !buildmode.HighPerf() {
				t.Skip("extended 503 retries are only enabled in the high-perf profile")
			}
			captureCrawlLogs(t)
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
				defer cancel()
				expected := errors.New(prefix + "unexpected EOF")
				calls, arrowFailures := 0, 0
				_, err := listBlobsWithRetry(ctx, func(context.Context) (int, error) {
					calls++
					if interleave503 && calls%2 == 0 {
						return 0, &azcore.ResponseError{StatusCode: http.StatusServiceUnavailable}
					}
					arrowFailures++
					return 0, expected
				})
				require.ErrorIs(t, err, expected)
				require.Equal(t, 6, arrowFailures)
				wantCalls := 6
				if interleave503 {
					wantCalls = 11
				}
				require.Equal(t, wantCalls, calls)
			})
		})
	}
	for _, message := range []string{
		"connection reset by peer",
		"failed to parse Arrow IPC response: invalid schema",
		prefix + "invalid record",
		prefix + "context canceled",
	} {
		t.Run(message, func(t *testing.T) {
			logger := captureCrawlLogs(t)
			calls := 0
			expected := errors.New(message)
			_, err := listBlobsWithRetry(context.Background(), func(context.Context) (int, error) {
				calls++
				return 0, expected
			})
			require.ErrorIs(t, err, expected)
			require.Equal(t, 1, calls)
			if strings.HasPrefix(message, "failed to parse Arrow IPC response: ") {
				require.Contains(t, logger.text(), "[ListBlobsFailure]")
				require.Contains(t, logger.text(), `http_status=0 x-ms-request-id="unavailable"`)
			} else {
				require.Empty(t, logger.text(), "unrelated errors must not be reported as Arrow failures")
			}
		})
	}
	t.Run("persistent read failure canceled during backoff", func(t *testing.T) {
		captureCrawlLogs(t)
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			calls := 0
			_, err := listBlobsWithRetry(ctx, func(context.Context) (int, error) {
				calls++
				return 0, errors.New(prefix + "read tcp: connection reset by peer")
			})
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.Greater(t, calls, 1)
			require.Less(t, calls, 10)
		})
	})
}

func TestListBlobsPageRetryBudget(t *testing.T) {
	if !buildmode.HighPerf() {
		t.Run("standard profile unchanged", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				value, err := listBlobsWithRetry(context.Background(), func(ctx context.Context) (int, error) {
					_, hasDeadline := ctx.Deadline()
					require.False(t, hasDeadline)
					time.Sleep(31 * time.Minute)
					return 1, nil
				})
				require.NoError(t, err)
				require.Equal(t, 1, value)
			})
		})
		return
	}
	t.Run("sustained 503 stops during backoff", func(t *testing.T) {
		logger := captureCrawlLogs(t)
		synctest.Test(t, func(t *testing.T) {
			started := time.Now()
			calls := 0
			value, err := listBlobsWithRetry(context.Background(), func(context.Context) (int, error) {
				calls++
				return 123, &azcore.ResponseError{StatusCode: http.StatusServiceUnavailable}
			})
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.ErrorContains(t, err, "listing page retry budget exhausted")
			require.Zero(t, value, "an exhausted page must not return partial results")
			require.Equal(t, 30*time.Minute, time.Since(started))
			require.Greater(t, calls, 1)
			require.Contains(t, logger.text(), "reason=page-retry-budget-exhausted budget=30m0s")
			require.Contains(t, logger.text(), fmt.Sprintf("attempts=%d", calls))
		})
	})
	t.Run("request time and in-flight retry share budget", func(t *testing.T) {
		captureCrawlLogs(t)
		synctest.Test(t, func(t *testing.T) {
			started := time.Now()
			parent := context.Background()
			calls := 0
			_, err := listBlobsWithRetry(parent, func(ctx context.Context) (int, error) {
				calls++
				if calls == 1 {
					time.Sleep(29 * time.Minute)
					return 0, &azcore.ResponseError{StatusCode: http.StatusServiceUnavailable}
				}
				<-ctx.Done()
				return 0, ctx.Err()
			})
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.ErrorContains(t, err, "listing page retry budget exhausted")
			require.Equal(t, 30*time.Minute, time.Since(started))
			require.Equal(t, 2, calls)
			require.NoError(t, parent.Err())
		})
	})
	t.Run("successful pages each get a fresh budget", func(t *testing.T) {
		logger := captureCrawlLogs(t)
		synctest.Test(t, func(t *testing.T) {
			started := time.Now()
			for page := 1; page <= 2; page++ {
				calls := 0
				value, err := listBlobsWithRetry(context.Background(), func(context.Context) (int, error) {
					calls++
					if calls == 1 {
						time.Sleep(20 * time.Minute)
						return 0, &azcore.ResponseError{StatusCode: http.StatusServiceUnavailable}
					}
					return page, nil
				})
				require.NoError(t, err)
				require.Equal(t, page, value)
				require.Equal(t, 2, calls)
			}
			require.Greater(t, time.Since(started), 40*time.Minute)
			require.NotContains(t, logger.text(), "page-retry-budget-exhausted")
		})
	})
	t.Run("parent cancellation wins", func(t *testing.T) {
		logger := captureCrawlLogs(t)
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			time.AfterFunc(10*time.Second, cancel)
			started := time.Now()
			_, err := listBlobsWithRetry(ctx, func(context.Context) (int, error) {
				return 0, &azcore.ResponseError{StatusCode: http.StatusServiceUnavailable}
			})
			require.ErrorIs(t, err, context.Canceled)
			require.Equal(t, 10*time.Second, time.Since(started))
			require.NotContains(t, logger.text(), "page-retry-budget-exhausted")
		})
	})
}

func TestListBlobsRetryStopsOnOtherErrors(t *testing.T) {
	for _, status := range []int{http.StatusForbidden, http.StatusNotFound, http.StatusTooManyRequests, http.StatusInternalServerError} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			captureCrawlLogs(t)
			synctest.Test(t, func(t *testing.T) {
				var calls int
				client, err := container.NewClientWithNoCredential("https://example.blob.core.windows.net/c", &container.ClientOptions{
					ClientOptions: azcore.ClientOptions{
						Retry: policy.RetryOptions{MaxRetries: -1},
						Transport: flatListTestTransport(func(req *http.Request) (*http.Response, error) {
							calls++
							code := status
							if buildmode.HighPerf() && calls == 1 {
								code = http.StatusServiceUnavailable
							}
							return &http.Response{
								StatusCode: code,
								Header:     http.Header{},
								Body:       io.NopCloser(strings.NewReader("")),
								Request:    req,
							}, nil
						}),
					},
				})
				require.NoError(t, err)
				ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				traverser := &BlobTraverser{ctx: ctx, recursive: true}
				err = traverser.serialListRange(client, "c", "", "", NoPreProccessor, func(StoredObject) error {
					t.Error("failed pages must not emit objects")
					return nil
				}, nil, nil)
				var responseErr *azcore.ResponseError
				require.ErrorAs(t, err, &responseErr)
				require.Equal(t, status, responseErr.StatusCode)
				wantCalls := 1
				if buildmode.HighPerf() {
					wantCalls = 2
				}
				require.Equal(t, wantCalls, calls)
			})
		})
	}
}

func TestListBlobsDirectoryProbeRetries503(t *testing.T) {
	for _, tc := range []struct {
		path          string
		cancelListing bool
	}{{"c/", false}, {"c/dir", false}, {"c/", true}, {"c/dir", true}} {
		t.Run(fmt.Sprintf("%s/cancel=%t", tc.path, tc.cancelListing), func(t *testing.T) {
			captureCrawlLogs(t)
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				var calls int
				client, err := service.NewClientWithNoCredential("https://example.blob.core.windows.net", &service.ClientOptions{
					ClientOptions: azcore.ClientOptions{
						Retry: policy.RetryOptions{MaxRetries: -1},
						Transport: flatListTestTransport(func(req *http.Request) (*http.Response, error) {
							response := &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Request: req}
							body := "<EnumerationResults><Blobs><Blob><Name>dir/file</Name></Blob></Blobs></EnumerationResults>"
							if req.Method == http.MethodHead {
								response.StatusCode = http.StatusNotFound
								body = ""
							} else {
								assert.Equal(t, "list", req.URL.Query().Get("comp"))
								calls++
								if calls <= 3 {
									response.StatusCode = http.StatusServiceUnavailable
									body = "<Error><Code>ServerBusy</Code></Error>"
								}
								if calls == 3 && tc.cancelListing {
									cancel()
								}
							}
							response.Body = io.NopCloser(strings.NewReader(body))
							return response, nil
						}),
					},
				})
				require.NoError(t, err)
				traverser := &BlobTraverser{ctx: ctx, ServiceClient: client, RawURL: strings.TrimSuffix(client.URL(), "/") + "/" + tc.path}
				isDir, err := traverser.IsDirectory(true)
				if !buildmode.HighPerf() {
					require.Equal(t, 1, calls, "standard profile must retain its existing probe failure behavior")
					if tc.path == "c/" {
						require.ErrorContains(t, err, "503")
						require.True(t, isDir)
					} else {
						require.NoError(t, err)
						require.False(t, isDir)
					}
					return
				}
				if tc.cancelListing {
					require.ErrorIs(t, err, context.Canceled)
					require.Equal(t, 3, calls)
					return
				}
				require.NoError(t, err)
				require.True(t, isDir)
				require.Equal(t, 4, calls)
			})
		})
	}
}

func TestListBlobsRetryCancellation(t *testing.T) {
	if !buildmode.HighPerf() {
		t.Skip("extended 503 retries are only enabled in the high-perf profile")
	}
	for _, inFlight := range []bool{false, true} {
		t.Run(fmt.Sprintf("inFlight=%t", inFlight), func(t *testing.T) {
			captureCrawlLogs(t)
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				var calls int
				started := make(chan struct{})
				client, err := container.NewClientWithNoCredential("https://example.blob.core.windows.net/c", &container.ClientOptions{
					ClientOptions: azcore.ClientOptions{
						Retry: policy.RetryOptions{MaxRetries: -1},
						Transport: flatListTestTransport(func(req *http.Request) (*http.Response, error) {
							calls++
							if inFlight && calls == 2 {
								close(started)
								<-req.Context().Done()
								return nil, req.Context().Err()
							}
							if !inFlight && calls == 1 {
								close(started)
							}
							return &http.Response{
								StatusCode: http.StatusServiceUnavailable,
								Header:     http.Header{},
								Body:       io.NopCloser(strings.NewReader("")),
								Request:    req,
							}, nil
						}),
					},
				})
				require.NoError(t, err)
				traverser := &BlobTraverser{ctx: ctx, recursive: true, FlatListingEnabled: true}
				done := make(chan error, 1)
				go func() {
					done <- traverser.serialListRange(client, "c", "", "", NoPreProccessor, func(StoredObject) error {
						t.Error("failed pages must not emit objects")
						return nil
					}, nil, nil)
				}()
				if inFlight {
					select {
					case <-started:
					case err := <-done:
						t.Fatalf("listing stopped instead of retrying: %v", err)
					}
				} else {
					<-started
				}
				synctest.Wait()
				start := time.Now()
				cancel()
				require.ErrorIs(t, <-done, context.Canceled)
				require.Zero(t, time.Since(start), "cancellation must interrupt backoff and join prefetch")
				wantCalls := 1
				if inFlight {
					wantCalls = 2
				}
				require.Equal(t, wantCalls, calls)
			})
		})
	}
}

func TestFlatListPrefetchOverlapAndBound(t *testing.T) {
	for _, legacyFlag := range []string{"", "false", "true"} {
		for _, eligible := range []bool{false, true} {
			for _, slowConsumer := range []bool{false, true} {
				t.Run(fmt.Sprintf("legacyFlag=%q/eligible=%t/slowConsumer=%t", legacyFlag, eligible, slowConsumer), func(t *testing.T) {
					t.Setenv("MOVER_FLAT_LIST_PREFETCH", legacyFlag)
					captureCrawlLogs(t)
					contentType := "application/xml"
					if eligible {
						contentType = "application/vnd.apache.arrow.stream"
					}
					bodies := make([][]byte, 4)
					for i := range bodies {
						marker := ""
						if i+1 < len(bodies) {
							marker = strconv.Itoa(i + 1)
						}
						if eligible {
							bodies[i] = flatTestArrowPage(t, []string{strconv.Itoa(i)}, "", marker)
						} else {
							bodies[i] = []byte(fmt.Sprintf(`<EnumerationResults><Blobs><Blob><Name>%d</Name><Properties><Last-Modified>Sun, 13 Sep 2020 12:26:40 GMT</Last-Modified><Etag>etag</Etag><Content-Length>1</Content-Length><BlobType>BlockBlob</BlobType></Properties></Blob></Blobs><NextMarker>%s</NextMarker></EnumerationResults>`, i, marker))
						}
					}
					synctest.Test(t, func(t *testing.T) {
						var calls, active atomic.Int32
						client := newFlatPrefetchTestClient(t, flatListTestTransport(func(req *http.Request) (*http.Response, error) {
							assert.EqualValues(t, 1, active.Add(1), "pager requests must remain serial")
							defer active.Add(-1)
							i := int(calls.Add(1)) - 1
							if i >= len(bodies) {
								return nil, errors.New("prefetch read past the final page")
							}
							marker := ""
							if i > 0 {
								marker = strconv.Itoa(i)
							}
							assert.Equal(t, marker, req.URL.Query().Get("marker"))
							time.Sleep(100 * time.Millisecond)
							return &http.Response{
								StatusCode: http.StatusOK,
								Header:     http.Header{"Content-Type": {contentType}},
								Body:       io.NopCloser(bytes.NewReader(bodies[i])),
								Request:    req,
							}, nil
						}))
						traverser := &BlobTraverser{ctx: context.Background(), recursive: true, FlatListingEnabled: eligible}
						prefetch := eligible
						var paths []string
						start := time.Now()
						err := traverser.serialList(client, "c", "", "", NoPreProccessor, func(obj StoredObject) error {
							paths = append(paths, obj.RelativePath)
							delay := 80 * time.Millisecond
							if slowConsumer && len(paths) == 1 {
								delay = 500 * time.Millisecond
							}
							time.Sleep(delay)
							limit := len(paths)
							if prefetch {
								limit++
							}
							require.LessOrEqual(t, int(calls.Load()), limit, "including in-flight work, at most one page may be ahead")
							if len(paths) == 1 {
								require.EqualValues(t, limit, calls.Load(), "next request must overlap current processing only when enabled")
							}
							return nil
						}, nil)
						require.NoError(t, err)
						require.Equal(t, []string{"0", "1", "2", "3"}, paths)
						require.EqualValues(t, 4, calls.Load())
						want := 720 * time.Millisecond
						if prefetch {
							want = 480 * time.Millisecond
						}
						if slowConsumer {
							want = 1140 * time.Millisecond
							if prefetch {
								want = 880 * time.Millisecond
							}
						}
						require.Equal(t, want, time.Since(start), "fake-clock measurement must demonstrate actual overlap")
						require.Zero(t, active.Load(), "no request may outlive enumeration")
					})
				})
			}
		}
	}
}

func TestFlatListPrefetchDiscardsReadyPage(t *testing.T) {
	for _, cancelParent := range []bool{false, true} {
		t.Run(fmt.Sprintf("cancelParent=%t", cancelParent), func(t *testing.T) {
			captureCrawlLogs(t)
			body := flatTestArrowPage(t, []string{"private-file"}, "", "more")
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				var calls atomic.Int32
				client := newFlatPrefetchTestClient(t, flatListTestTransport(func(req *http.Request) (*http.Response, error) {
					calls.Add(1)
					time.Sleep(time.Millisecond)
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     http.Header{"Content-Type": {"application/vnd.apache.arrow.stream"}},
						Body:       io.NopCloser(bytes.NewReader(body)),
						Request:    req,
					}, nil
				}))
				traverser := &BlobTraverser{ctx: ctx, recursive: true, FlatListingEnabled: true}
				wantErr := errors.New("processor stopped")
				processed := 0
				err := traverser.serialList(client, "c", "", "", NoPreProccessor, func(StoredObject) error {
					processed++
					time.Sleep(10 * time.Millisecond)
					require.EqualValues(t, 2, calls.Load())
					if cancelParent {
						cancel()
						return nil
					}
					return wantErr
				}, nil)
				if cancelParent {
					require.ErrorIs(t, err, context.Canceled)
				} else {
					require.ErrorIs(t, err, wantErr)
				}
				require.Equal(t, 1, processed)
				require.EqualValues(t, 2, calls.Load(), "cleanup must not fetch another page")
			})
		})
	}
}

func TestFlatListPrefetchCancelsInFlightBody(t *testing.T) {
	for _, cancelParent := range []bool{false, true} {
		t.Run(fmt.Sprintf("cancelParent=%t", cancelParent), func(t *testing.T) {
			captureCrawlLogs(t)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			started, canceled := make(chan struct{}), make(chan struct{})
			listing, calls := newFlatTestListing(t, ctx, [][]string{{"a", "b"}, {"c"}}, "",
				func(page int, w http.ResponseWriter, r *http.Request) bool {
					if page != 1 {
						return true
					}
					w.Header().Set("Content-Type", "application/vnd.apache.arrow.stream")
					w.WriteHeader(http.StatusOK)
					w.(http.Flusher).Flush()
					close(started)
					<-r.Context().Done()
					close(canceled)
					return false
				})
			wantErr := errors.New("stop scheduling")
			var paths []string
			err := listing.Traverse(NoPreProccessor, func(obj StoredObject) error {
				paths = append(paths, obj.RelativePath)
				select {
				case <-started:
				case <-ctx.Done():
					return ctx.Err()
				}
				if cancelParent {
					cancel()
					return nil
				}
				return wantErr
			}, nil)
			if cancelParent {
				require.ErrorIs(t, err, context.Canceled)
			} else {
				require.ErrorIs(t, err, wantErr, "prefetch cancellation must not replace the processor error")
			}
			select {
			case <-canceled:
			case <-time.After(5 * time.Second):
				t.Fatal("prefetch HTTP request outlived traversal")
			}
			require.Equal(t, []string{"a"}, paths)
			require.EqualValues(t, 2, calls.Load())
		})
	}
}

func TestFlatListingFailures(t *testing.T) {
	for _, tc := range []struct {
		name       string
		arrow      bool
		pages      [][]string
		decodeFail bool
		want       []string
	}{
		{"invalid-first-arrow-page", true, [][]string{{}}, true, nil},
		{"invalid-later-arrow-page", true, [][]string{{"a"}, {}}, true, []string{"a"}},
		{"arrow-page-403", true, [][]string{{"a/file"}, {}}, false, []string{"a/file"}},
		{"xml-page-403", false, [][]string{{"a/file"}, {}}, false, []string{"a/file"}},
		{"arrow-403-after-empty-page", true, [][]string{{"a", "b"}, {}, {"c"}, {}}, false, []string{"a", "b", "c"}},
		{"xml-403-after-empty-page", false, [][]string{{"a", "b"}, {}, {"c"}, {}}, false, []string{"a", "b", "c"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			listing, calls := newFlatTestListing(t, context.Background(), tc.pages, "",
				func(page int, w http.ResponseWriter, _ *http.Request) bool {
					if page != len(tc.pages)-1 {
						return true
					}
					if tc.decodeFail {
						w.Header().Set("Content-Type", "application/vnd.apache.arrow.stream")
						// A complete end-of-stream marker without a schema is
						// invalid, unlike a truncated body that should now retry.
						_, _ = w.Write([]byte{0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0})
						return false
					}
					w.Header().Set("x-ms-error-code", "AuthorizationPermissionMismatch")
					w.WriteHeader(http.StatusForbidden)
					fmt.Fprint(w, `<Error><Code>AuthorizationPermissionMismatch</Code><Message>denied</Message></Error>`)
					return false
				}, tc.arrow)
			var paths []string
			err := listing.Traverse(NoPreProccessor, func(obj StoredObject) error {
				paths = append(paths, obj.RelativePath)
				return nil
			}, nil)
			if tc.decodeFail {
				require.ErrorContains(t, err, "Arrow")
			} else {
				var responseErr *azcore.ResponseError
				require.ErrorAs(t, err, &responseErr)
				require.Equal(t, http.StatusForbidden, responseErr.StatusCode)
				require.Equal(t, "AuthorizationPermissionMismatch", responseErr.ErrorCode)
			}
			require.Equal(t, tc.want, paths)
			require.EqualValues(t, len(tc.pages), calls.Load())
		})
	}
}

func TestFlatListPrefetchAlreadyCanceled(t *testing.T) {
	captureCrawlLogs(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	client := newFlatPrefetchTestClient(t, flatListTestTransport(func(*http.Request) (*http.Response, error) {
		t.Error("canceled traversal must not start a request")
		return nil, ctx.Err()
	}))
	traverser := &BlobTraverser{ctx: ctx, recursive: true, FlatListingEnabled: true}
	err := traverser.serialList(client, "c", "", "", NoPreProccessor, func(StoredObject) error {
		t.Error("canceled traversal must not process a blob")
		return nil
	}, nil)
	require.ErrorIs(t, err, context.Canceled)
}

func TestFlatListingPages(t *testing.T) {
	want := []string{"a", "a-1/item", "a/deep/blob", "b space/%literal"}
	pages := [][]string{{}, {"__AZURE_STORAGE_MOVER_MARKER"}, {}, want}
	for _, size := range []int{137, 0, 5000, 61, 0} {
		page := make([]string, size)
		for i := range page {
			page[i] = fmt.Sprintf("dir-%06d/nested/file %% + #.txt", len(want))
			want = append(want, page[i])
		}
		pages = append(pages, page)
	}
	want = append(want, "z/end")
	pages = append(pages, []string{"z/end", "folder-stub/"}, nil)
	for _, arrowResponse := range []bool{false, true} {
		t.Run(fmt.Sprintf("arrow=%t", arrowResponse), func(t *testing.T) {
			listing, calls := newFlatTestListing(t, context.Background(), pages, "root/", nil, arrowResponse)
			listing.traverser.s2sPreserveSourceTags = true
			scanned := 0
			listing.traverser.incrementEnumerationCounter = func(kind common.EntityType, _ common.SymlinkHandlingType, _ common.HardlinkHandlingType) {
				require.Equal(t, common.EEntityType.File(), kind)
				scanned++
			}
			var objects []StoredObject
			err := listing.Traverse(NoPreProccessor, func(obj StoredObject) error {
				objects = append(objects, obj)
				return nil
			}, BuildRegexFilters([]string{".*__AZURE_STORAGE_MOVER_MARKER.*", "folder-stub/.*"}, false))
			require.NoError(t, err)
			require.EqualValues(t, len(pages), calls.Load())
			var got []string
			runtime.GC()
			for _, obj := range objects {
				got = append(got, obj.RelativePath)
				require.False(t, obj.IsVirtualPrefix)
				require.EqualValues(t, 1, obj.Size)
				require.Equal(t, time.Unix(1600000000, 0).UTC(), obj.LastModifiedTime.UTC())
				if arrowResponse {
					require.Equal(t, "test", *obj.Metadata["owner"])
					require.Equal(t, common.BlobTags{"kind": "test"}, obj.BlobTags)
					require.Equal(t, make([]byte, 16), obj.Md5)
				}
			}
			require.Equal(t, want, got, "every surviving key must be delivered exactly once and in order")
			wantScanned := len(want) + 2 // XML fixture has no folder metadata, so its stub reaches filters.
			if arrowResponse {
				wantScanned--
			}
			require.Equal(t, wantScanned, scanned)
			require.Equal(t, "2025-05-05", listing.traverser.ctx.Value(ste.ServiceAPIVersionOverride))
		})
	}
}

func TestFlatCopyFiltersMarkerAndPropagatesProcessorError(t *testing.T) {
	listing, _ := newFlatTestListing(t, context.Background(),
		[][]string{{"__AZURE_STORAGE_MOVER_MARKER", "nested/file"}}, "", nil)
	wantErr := fmt.Errorf("stop scheduling")
	var paths []string
	err := listing.Traverse(NoPreProccessor, func(obj StoredObject) error {
		paths = append(paths, obj.RelativePath)
		return wantErr
	}, BuildRegexFilters([]string{".*__AZURE_STORAGE_MOVER_MARKER.*"}, false))
	require.ErrorIs(t, err, wantErr)
	require.Equal(t, []string{"nested/file"}, paths)
}
