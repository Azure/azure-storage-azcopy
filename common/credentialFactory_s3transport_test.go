package common

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

// The rate-limit wrapper must not replace minio's tuned transport: Go's default
// transport would request gzip and transparently decompress objects stored with
// Content-Encoding: gzip, and keeps only 2 idle connections per host.
func TestS3TransportKeepsMinioTuning(t *testing.T) {
	rt, err := newS3Transport(true)
	if err != nil {
		t.Fatal(err)
	}
	wrapped, ok := rt.(rateLimitRoundTripper)
	if !ok {
		t.Fatalf("transport is %T, want the rate-limit wrapper", rt)
	}
	inner, ok := wrapped.next.(*http.Transport)
	if !ok {
		t.Fatalf("wrapped transport is %T, want *http.Transport", wrapped.next)
	}
	if !inner.DisableCompression {
		t.Error("DisableCompression must stay true for S3 clients")
	}
	if inner.MaxIdleConnsPerHost < 16 {
		t.Errorf("MaxIdleConnsPerHost = %d, want at least 16", inner.MaxIdleConnsPerHost)
	}
}

func TestS3ClientDoesNotDecompressGzipObjects(t *testing.T) {
	gzipped := []byte{0x1f, 0x8b, 0x08, 0x00, 0x01, 0x02, 0x03, 0x04}
	var acceptEncoding string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		acceptEncoding = r.Header.Get("Accept-Encoding")
		w.Header().Set("Content-Encoding", "gzip")
		w.Header().Set("Last-Modified", "Mon, 02 Jan 2006 15:04:05 GMT")
		w.Header().Set("ETag", `"abc"`)
		w.Header().Set("Content-Length", "8")
		_, _ = w.Write(gzipped)
	}))
	defer server.Close()
	endpoint, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}

	transport, err := newS3Transport(false)
	if err != nil {
		t.Fatal(err)
	}
	client, err := minio.New(endpoint.Host, &minio.Options{
		Creds:        credentials.NewStaticV4("id", "secret", ""),
		Region:       "us-east-1",
		BucketLookup: minio.BucketLookupPath,
		Transport:    transport,
	})
	if err != nil {
		t.Fatal(err)
	}
	object, err := client.GetObject(context.Background(), "bucket", "key", minio.GetObjectOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer object.Close()
	body, err := io.ReadAll(object)
	if err != nil {
		t.Fatal(err)
	}
	if acceptEncoding == "gzip" {
		t.Error("client advertised Accept-Encoding: gzip")
	}
	if string(body) != string(gzipped) {
		t.Errorf("body = %x, want raw gzip bytes %x", body, gzipped)
	}
}
