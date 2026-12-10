// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

// Package ratelimitsim is a loopback storage service for rate-limit tests. It
// is the only stub in those tests: AzCopy, the Azure SDK retry policy and the
// rate-limit controllers run unchanged and reach it through HTTP_PROXY.
//
// The service never forwards traffic, never fetches copy-source URLs and keeps
// only object sizes, not payloads. It implements the Blob subset that AzCopy
// uses for Blob->Blob service-side copy.
package ratelimitsim

import (
	"encoding/csv"
	"encoding/xml"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type RuleKind uint8

const (
	RuleOps RuleKind = iota + 1
	RuleIngress
	RuleEgress
)

// Rule throttles requests to Host while active. Ops is the number of requests
// accepted per one-second window for RuleOps; BytesPerSecond is the byte limit
// for RuleIngress and RuleEgress. Rejected requests do not consume capacity.
type Rule struct {
	Host           string
	Kind           RuleKind
	Ops            int
	BytesPerSecond int64
	From           time.Duration // relative to Start
	Until          time.Duration // zero means until the service stops
	Status         int
	Code           string
	Message        string
}

// OpsThrottle returns the Azure Blob account-level operations throttle.
func OpsThrottle(host string, opsPerSecond int) Rule {
	return Rule{Host: host, Kind: RuleOps, Ops: opsPerSecond, Status: http.StatusServiceUnavailable,
		Code: "ServerBusy", Message: "Operations per second is over the account limit."}
}

// IngressThrottle returns the Azure Blob account-level ingress throttle.
func IngressThrottle(host string, bytesPerSecond int64) Rule {
	return Rule{Host: host, Kind: RuleIngress, BytesPerSecond: bytesPerSecond,
		Status: http.StatusServiceUnavailable, Code: "ServerBusy",
		Message: "Ingress is over the account limit."}
}

// EgressThrottle returns the Azure Blob account-level egress throttle.
func EgressThrottle(host string, bytesPerSecond int64) Rule {
	return Rule{Host: host, Kind: RuleEgress, BytesPerSecond: bytesPerSecond,
		Status: http.StatusServiceUnavailable, Code: "ServerBusy",
		Message: "Egress is over the account limit."}
}

// Entry records one attempt as the service saw it, independent of AzCopy's
// own accounting.
type Entry struct {
	Time            time.Time
	At              time.Duration // Time relative to Start
	Host            string
	Operation       string
	Path            string
	Bytes           int64
	Status          int
	Code            string
	ThrottledBy     string
	CopySourceHost  string
	ClientRequestID string
}

type object struct {
	size   int64
	blocks map[string]int64
}

// BlobSet describes a group of source blobs with the same size.
type BlobSet struct {
	Count int
	Size  int64
}

type window struct {
	index         int64
	accepted      int
	acceptedBytes int64
}

type requestCharge struct {
	host   string
	ops    int
	bytes  int64
	source bool
}

type ruleDelta struct {
	accepted int
	bytes    int64
}

type Service struct {
	mu          sync.Mutex
	rules       []Rule
	objects     map[string]map[string]*object // host -> "container/name" -> object
	sourceHosts map[string]bool
	windows     map[int]*window // rule index -> current window
	ledger      []Entry
	start       time.Time
	server      *httptest.Server
}

func New(rules ...Rule) *Service {
	return &Service{
		rules:       rules,
		objects:     make(map[string]map[string]*object),
		sourceHosts: make(map[string]bool),
		windows:     make(map[int]*window),
	}
}

// AddHost registers an empty account so requests to it are served.
func (s *Service) AddHost(host string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.objects[host] == nil {
		s.objects[host] = make(map[string]*object)
	}
}

// AddBlobs seeds count blobs named prefix00000... of the given size.
func (s *Service) AddBlobs(host, container, prefix string, count int, size int64) {
	s.AddHost(host)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sourceHosts[strings.ToLower(host)] = true
	for i := 0; i < count; i++ {
		s.objects[host][fmt.Sprintf("%s/%s%05d", container, prefix, i)] = &object{size: size}
	}
}

// AddBlobSet seeds size groups interleaved through the lexically sorted blob
// names, preserving each group's count and size.
func (s *Service) AddBlobSet(host, container, prefix string, sets ...BlobSet) error {
	total := 0
	maxInt := int(^uint(0) >> 1)
	for _, set := range sets {
		if set.Count < 0 || set.Size < 0 {
			return fmt.Errorf("blob set count and size must be non-negative")
		}
		if set.Count > maxInt-total {
			return fmt.Errorf("total blob count overflows int")
		}
		total += set.Count
	}

	s.AddHost(host)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sourceHosts[strings.ToLower(host)] = true

	added := make([]int, len(sets))
	for slot := 0; slot < total; slot++ {
		next, nextRatio := -1, 0.0
		for i, set := range sets {
			if added[i] == set.Count || set.Count == 0 {
				continue
			}
			ratio := float64(added[i]+1) / float64(set.Count)
			if next == -1 || ratio <= nextRatio {
				next, nextRatio = i, ratio
			}
		}
		s.objects[host][fmt.Sprintf("%s/%s%05d", container, prefix, slot)] = &object{size: sets[next].Size}
		added[next]++
	}
	return nil
}

// Start listens on a random loopback port and returns the proxy URL for
// HTTP_PROXY.
func (s *Service) Start() string {
	url, err := s.StartOn("127.0.0.1:0")
	if err != nil {
		panic(err)
	}
	return url
}

// StartOn listens on addr, which must be a loopback address, and returns the
// proxy URL for HTTP_PROXY.
func (s *Service) StartOn(addr string) (string, error) {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return "", err
	}
	if ip := net.ParseIP(host); ip == nil || !ip.IsLoopback() {
		return "", fmt.Errorf("listen address %q is not a numeric loopback address", addr)
	}
	l, err := net.Listen("tcp", addr)
	if err != nil {
		return "", err
	}
	s.server = httptest.NewUnstartedServer(s)
	s.server.Listener.Close()
	s.server.Listener = l
	s.start = time.Now()
	s.server.Start()
	return s.server.URL, nil
}

func (s *Service) Close() {
	if s.server != nil {
		s.server.Close()
	}
}

func (s *Service) Ledger() []Entry {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Entry(nil), s.ledger...)
}

// Summarize counts ledger entries by host, operation and status.
func Summarize(ledger []Entry) string {
	counts := map[string]int{}
	var keys []string
	for _, e := range ledger {
		k := fmt.Sprintf("%-20s %-24s %d", e.Host, e.Operation, e.Status)
		if counts[k] == 0 {
			keys = append(keys, k)
		}
		counts[k]++
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		fmt.Fprintf(&b, "  %s  x%d\n", k, counts[k])
	}
	return b.String()
}

// WriteCSV writes the ledger, one attempt per row.
func WriteCSV(w io.Writer, ledger []Entry) error {
	c := csv.NewWriter(w)
	_ = c.Write([]string{"time", "at_ms", "host", "operation", "path", "bytes", "status", "code", "throttled_by", "copy_source_host", "client_request_id"})
	for _, e := range ledger {
		_ = c.Write([]string{e.Time.UTC().Format(time.RFC3339Nano), strconv.FormatInt(e.At.Milliseconds(), 10),
			e.Host, e.Operation, e.Path, strconv.FormatInt(e.Bytes, 10), strconv.Itoa(e.Status), e.Code,
			e.ThrottledBy, e.CopySourceHost, e.ClientRequestID})
	}
	c.Flush()
	return c.Error()
}

// BlobCount returns how many committed blobs exist under host/container.
func (s *Service) BlobCount(host, container string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for key, o := range s.objects[host] {
		if strings.HasPrefix(key, container+"/") && o.blocks == nil {
			n++
		}
	}
	return n
}

func (s *Service) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodConnect {
		http.Error(w, "HTTPS is not simulated; use http:// endpoints", http.StatusNotImplemented)
		return
	}
	host := strings.ToLower(r.Host)
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	q := r.URL.Query()
	op := blobOperation(r, q)
	entry := Entry{Host: host, Operation: op, Path: r.URL.Path,
		ClientRequestID: r.Header.Get("x-ms-client-request-id")}
	if src := r.Header.Get("x-ms-copy-source"); src != "" {
		if u, err := url.Parse(src); err == nil {
			entry.CopySourceHost = strings.ToLower(u.Hostname())
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	entry.Time = time.Now()
	entry.At = entry.Time.Sub(s.start)
	if _, known := s.objects[host]; !known {
		http.Error(w, "unknown simulated host; traffic is never forwarded", http.StatusBadGateway)
		return
	}
	entry.Bytes = s.requestBytes(r, op, host)
	charges := []requestCharge{{host: host, ops: 1, bytes: entry.Bytes, source: s.sourceHosts[host]}}
	if entry.CopySourceHost != "" {
		charges[0].source = false
		charges = append(charges, requestCharge{
			host: entry.CopySourceHost, ops: 1, bytes: entry.Bytes, source: true,
		})
	}
	if rule, throttled, source := s.admit(entry.At, charges...); throttled {
		entry.ThrottledBy = throttledBy(rule, source)
		// Only a copy's x-ms-copy-source charge is reported as a wrapped source
		// error; direct requests to a source account get a plain throttle.
		wrapped := source && entry.CopySourceHost != ""
		if wrapped {
			entry.Status, entry.Code = http.StatusInternalServerError, "CannotVerifyCopySource"
		} else {
			entry.Status, entry.Code = rule.Status, rule.Code
		}
		s.ledger = append(s.ledger, entry)
		if wrapped {
			writeCopySourceError(w, rule)
		} else if r.Method == http.MethodHead {
			writeHeadError(w, rule.Status, rule.Code, rule.Message)
		} else {
			writeError(w, rule.Status, rule.Code, rule.Message)
		}
		return
	}
	entry.Status, entry.Code = s.apply(w, r, q, host, op)
	s.ledger = append(s.ledger, entry)
}

func (s *Service) requestBytes(r *http.Request, op, host string) int64 {
	switch op {
	case "UploadBlobFromURL", "StageBlockFromURL":
		src, ok := s.copySource(r)
		if !ok {
			return 0
		}
		n := src.size
		if op == "StageBlockFromURL" {
			if length, err := rangeLength(r.Header.Get("x-ms-source-range"), src.size); err == nil {
				n = length
			}
		}
		return n
	case "GetBlob":
		if o := s.objects[host][strings.Trim(r.URL.Path, "/")]; o != nil && o.blocks == nil {
			return o.size
		}
	case "PutBlob", "StageBlock":
		if r.ContentLength > 0 {
			return r.ContentLength
		}
	}
	return 0
}

// admit checks all matching rules before charging any of them. Source charges
// represent the storage-side work implied by a server-side copy request.
func (s *Service) admit(at time.Duration, charges ...requestCharge) (Rule, bool, bool) {
	index := int64(at / time.Second)
	deltas := make(map[int]ruleDelta)
	for _, charge := range charges {
		if charge.ops <= 0 && charge.bytes <= 0 {
			continue
		}
		for i, rule := range s.rules {
			if rule.Host != charge.host || at < rule.From || rule.Until > 0 && at >= rule.Until {
				continue
			}
			delta := deltas[i]
			win := s.windows[i]
			if win != nil && win.index != index {
				win = nil
			}
			accepted, acceptedBytes := 0, int64(0)
			if win != nil {
				accepted, acceptedBytes = win.accepted, win.acceptedBytes
			}
			accepted += delta.accepted
			acceptedBytes += delta.bytes

			switch rule.Kind {
			case RuleOps:
				if rule.Ops <= 0 || charge.ops <= 0 {
					continue
				}
				if accepted+charge.ops > rule.Ops {
					return rule, true, charge.source
				}
				delta.accepted += charge.ops
			case RuleIngress:
				if rule.BytesPerSecond <= 0 || charge.source || charge.bytes <= 0 {
					continue
				}
				if acceptedBytes > 0 && acceptedBytes+charge.bytes > rule.BytesPerSecond {
					return rule, true, charge.source
				}
				delta.accepted++
				delta.bytes += charge.bytes
			case RuleEgress:
				if rule.BytesPerSecond <= 0 || !charge.source || charge.bytes <= 0 {
					continue
				}
				if acceptedBytes > 0 && acceptedBytes+charge.bytes > rule.BytesPerSecond {
					return rule, true, charge.source
				}
				delta.accepted++
				delta.bytes += charge.bytes
			default:
				continue
			}
			deltas[i] = delta
		}
	}

	for i, delta := range deltas {
		win := s.windows[i]
		if win == nil || win.index != index {
			win = &window{index: index}
			s.windows[i] = win
		}
		win.accepted += delta.accepted
		win.acceptedBytes += delta.bytes
	}
	return Rule{}, false, false
}

func throttledBy(rule Rule, source bool) string {
	side := "dst"
	if source {
		side = "src"
	}
	dimension := "ops"
	switch rule.Kind {
	case RuleIngress:
		dimension = "ingress"
	case RuleEgress:
		dimension = "egress"
	}
	return side + "-" + dimension
}

func blobOperation(r *http.Request, q url.Values) string {
	copySource := r.Header.Get("x-ms-copy-source") != ""
	switch {
	case q.Get("comp") == "list":
		return "ListBlobs"
	case q.Get("restype") == "account":
		return "GetAccountInfo"
	case q.Get("restype") == "container" && r.Method == http.MethodPut:
		return "CreateContainer"
	case q.Get("restype") == "container":
		return "GetContainerProperties"
	case q.Get("comp") == "block" && copySource:
		return "StageBlockFromURL"
	case q.Get("comp") == "block":
		return "StageBlock"
	case q.Get("comp") == "blocklist" && r.Method == http.MethodPut:
		return "CommitBlockList"
	case q.Get("comp") != "":
		return "Unsupported:" + q.Get("comp")
	case r.Method == http.MethodPut && copySource:
		return "UploadBlobFromURL"
	case r.Method == http.MethodPut:
		return "PutBlob"
	case r.Method == http.MethodHead:
		return "GetBlobProperties"
	case r.Method == http.MethodGet:
		return "GetBlob"
	}
	return "Unsupported:" + r.Method
}

// apply runs a non-throttled request with s.mu held.
func (s *Service) apply(w http.ResponseWriter, r *http.Request, q url.Values, host, op string) (int, string) {
	path := strings.Trim(r.URL.Path, "/")
	container, _, _ := strings.Cut(path, "/")
	store := s.objects[host]
	h := w.Header()
	h.Set("x-ms-request-id", "ratelimitsim")
	h.Set("x-ms-version", "2023-11-03")
	h.Set("Date", time.Now().UTC().Format(http.TimeFormat))

	switch op {
	case "ListBlobs":
		s.listBlobs(w, host, container, q)
		return http.StatusOK, ""
	case "GetAccountInfo":
		h.Set("x-ms-sku-name", "Standard_LRS")
		h.Set("x-ms-account-kind", "StorageV2")
		h.Set("x-ms-is-hns-enabled", "false")
		w.WriteHeader(http.StatusOK)
		return http.StatusOK, ""
	case "CreateContainer":
		writeError(w, http.StatusConflict, "ContainerAlreadyExists", "The specified container already exists.")
		return http.StatusConflict, "ContainerAlreadyExists"
	case "GetContainerProperties":
		h.Set("ETag", `"ratelimitsim"`)
		h.Set("Last-Modified", s.start.UTC().Format(http.TimeFormat))
		w.WriteHeader(http.StatusOK)
		return http.StatusOK, ""
	case "UploadBlobFromURL", "StageBlockFromURL":
		src, ok := s.copySource(r)
		if !ok {
			writeError(w, http.StatusNotFound, "CannotVerifyCopySource", "The specified blob does not exist.")
			return http.StatusNotFound, "CannotVerifyCopySource"
		}
		if op == "UploadBlobFromURL" {
			store[path] = &object{size: src.size}
		} else {
			n := src.size
			if rng := r.Header.Get("x-ms-source-range"); rng != "" {
				if got, err := rangeLength(rng, src.size); err == nil {
					n = got
				}
			}
			s.stage(store, path, q.Get("blockid"), n)
		}
		h.Set("x-ms-request-server-encrypted", "true")
		w.WriteHeader(http.StatusCreated)
		return http.StatusCreated, ""
	case "StageBlock":
		n, _ := io.Copy(io.Discard, r.Body)
		s.stage(store, path, q.Get("blockid"), n)
		w.WriteHeader(http.StatusCreated)
		return http.StatusCreated, ""
	case "PutBlob":
		n, _ := io.Copy(io.Discard, r.Body)
		store[path] = &object{size: n}
		w.WriteHeader(http.StatusCreated)
		return http.StatusCreated, ""
	case "CommitBlockList":
		var list struct {
			IDs []string `xml:",any"`
		}
		body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err := xml.Unmarshal(body, &list); err != nil {
			writeError(w, http.StatusBadRequest, "InvalidXmlDocument", err.Error())
			return http.StatusBadRequest, "InvalidXmlDocument"
		}
		var size int64
		if staged := store[path]; staged != nil {
			for _, id := range list.IDs {
				size += staged.blocks[id]
			}
		}
		store[path] = &object{size: size}
		h.Set("ETag", `"ratelimitsim"`)
		w.WriteHeader(http.StatusCreated)
		return http.StatusCreated, ""
	case "GetBlobProperties", "GetBlob":
		o := store[path]
		if o == nil || o.blocks != nil {
			if r.Method == http.MethodHead {
				h.Set("x-ms-error-code", "BlobNotFound")
				w.WriteHeader(http.StatusNotFound)
			} else {
				writeError(w, http.StatusNotFound, "BlobNotFound", "The specified blob does not exist.")
			}
			return http.StatusNotFound, "BlobNotFound"
		}
		s.blobHeaders(h, o)
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusOK)
			return http.StatusOK, ""
		}
		_, _ = io.CopyN(w, zeros{}, o.size)
		return http.StatusOK, ""
	}
	writeError(w, http.StatusNotImplemented, "NotImplemented", "ratelimitsim does not implement "+op)
	return http.StatusNotImplemented, "NotImplemented"
}

func (s *Service) stage(store map[string]*object, path, id string, n int64) {
	o := store[path]
	if o == nil || o.blocks == nil {
		o = &object{blocks: make(map[string]int64)}
		store[path] = o
	}
	o.blocks[id] = n
}

// copySource resolves a copy-source URL against the in-memory store; it never
// makes a network request.
func (s *Service) copySource(r *http.Request) (*object, bool) {
	u, err := url.Parse(r.Header.Get("x-ms-copy-source"))
	if err != nil {
		return nil, false
	}
	o := s.objects[strings.ToLower(u.Hostname())][strings.Trim(u.Path, "/")]
	return o, o != nil && o.blocks == nil
}

func (s *Service) blobHeaders(h http.Header, o *object) {
	modified := s.start.UTC().Format(http.TimeFormat)
	h.Set("Content-Length", strconv.FormatInt(o.size, 10))
	h.Set("Content-Type", "application/octet-stream")
	h.Set("Last-Modified", modified)
	h.Set("x-ms-creation-time", modified)
	h.Set("ETag", `"ratelimitsim"`)
	h.Set("x-ms-blob-type", "BlockBlob")
	h.Set("x-ms-access-tier", "Hot")
	h.Set("x-ms-server-encrypted", "true")
}

func (s *Service) listBlobs(w http.ResponseWriter, host, container string, q url.Values) {
	prefix, marker := q.Get("prefix"), q.Get("marker")
	maxResults := 5000
	if n, err := strconv.Atoi(q.Get("maxresults")); err == nil && n > 0 {
		maxResults = n
	}
	var names []string
	for key, o := range s.objects[host] {
		name, ok := strings.CutPrefix(key, container+"/")
		if ok && o.blocks == nil && strings.HasPrefix(name, prefix) && name > marker {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	next := ""
	if len(names) > maxResults {
		names = names[:maxResults]
		next = names[len(names)-1]
	}
	modified := s.start.UTC().Format(http.TimeFormat)
	var b strings.Builder
	fmt.Fprintf(&b, `<?xml version="1.0" encoding="utf-8"?><EnumerationResults ServiceEndpoint="http://%s/" ContainerName="%s"><Prefix>%s</Prefix><MaxResults>%d</MaxResults><Blobs>`,
		host, escape(container), escape(prefix), maxResults)
	for _, name := range names {
		fmt.Fprintf(&b, `<Blob><Name>%s</Name><Properties><Creation-Time>%s</Creation-Time><Last-Modified>%s</Last-Modified><Etag>"ratelimitsim"</Etag><Content-Length>%d</Content-Length><Content-Type>application/octet-stream</Content-Type><BlobType>BlockBlob</BlobType><AccessTier>Hot</AccessTier><ServerEncrypted>true</ServerEncrypted></Properties></Blob>`,
			escape(name), modified, modified, s.objects[host][container+"/"+name].size)
	}
	fmt.Fprintf(&b, `</Blobs><NextMarker>%s</NextMarker></EnumerationResults>`, escape(next))
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, b.String())
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("x-ms-error-code", code)
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="utf-8"?><Error><Code>%s</Code><Message>%s</Message></Error>`,
		escape(code), escape(message))
}

// writeHeadError mirrors Azure Storage, which returns a HEAD error message in
// the status reason phrase because the response has no body. net/http cannot
// set a custom reason phrase, so the connection is hijacked and closed.
func writeHeadError(w http.ResponseWriter, status int, code, message string) {
	hijacker, ok := w.(http.Hijacker)
	if !ok {
		writeError(w, status, code, message)
		return
	}
	conn, buf, err := hijacker.Hijack()
	if err != nil {
		return
	}
	defer conn.Close()
	reason := strings.NewReplacer("\r", " ", "\n", " ").Replace(message)
	_, _ = fmt.Fprintf(buf, "HTTP/1.1 %d %s\r\nx-ms-error-code: %s\r\nDate: %s\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
		status, reason, code, time.Now().UTC().Format(http.TimeFormat))
	_ = buf.Flush()
}

func writeCopySourceError(w http.ResponseWriter, rule Rule) {
	w.Header().Set("x-ms-error-code", "CannotVerifyCopySource")
	w.Header().Set("x-ms-copy-source-status-code", strconv.Itoa(rule.Status))
	w.Header().Set("x-ms-copy-source-error-code", rule.Code)
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusInternalServerError)
	_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="utf-8"?><Error><Code>CannotVerifyCopySource</Code><Message>Could not verify copy source.</Message><CopySourceStatusCode>%d</CopySourceStatusCode><CopySourceErrorCode>%s</CopySourceErrorCode><CopySourceErrorMessage>%s</CopySourceErrorMessage></Error>`,
		rule.Status, escape(rule.Code), escape(rule.Message))
}

func escape(s string) string {
	var b strings.Builder
	_ = xml.EscapeText(&b, []byte(s))
	return b.String()
}

func rangeLength(header string, size int64) (int64, error) {
	spec, ok := strings.CutPrefix(header, "bytes=")
	first, last, found := strings.Cut(spec, "-")
	if !ok || !found {
		return 0, fmt.Errorf("invalid range %q", header)
	}
	start, err := strconv.ParseInt(first, 10, 64)
	if err != nil {
		return 0, err
	}
	end := size - 1
	if last != "" {
		if end, err = strconv.ParseInt(last, 10, 64); err != nil {
			return 0, err
		}
	}
	return end - start + 1, nil
}

type zeros struct{}

func (zeros) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}
