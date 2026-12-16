// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package ratelimitsim

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/Azure/azure-storage-azcopy/v10/common"
)

func TestAdmissionIsAtomicAcrossRules(t *testing.T) {
	const host = "simdst.blob.test"
	svc := New(OpsThrottle(host, 3), IngressThrottle(host, 1))
	charge := requestCharge{host: host, ops: 1, bytes: 1}

	if _, throttled, _ := svc.admit(100*time.Millisecond, charge); throttled {
		t.Fatal("first request was throttled")
	}
	if rule, throttled, _ := svc.admit(200*time.Millisecond, charge); !throttled || rule.Kind != RuleIngress {
		t.Fatalf("second request: rule=%+v throttled=%v, want ingress throttle", rule, throttled)
	}
	if got := svc.windows[0].accepted; got != 1 {
		t.Fatalf("rejected request consumed ops capacity: accepted=%d, want 1", got)
	}
	if _, throttled, _ := svc.admit(300*time.Millisecond, requestCharge{host: host, ops: 1}); throttled {
		t.Fatal("request after rejected request was throttled")
	}
	if _, throttled, _ := svc.admit(400*time.Millisecond, requestCharge{host: host, ops: 1}); throttled {
		t.Fatal("last request within ops limit was throttled")
	}
	if rule, throttled, _ := svc.admit(500*time.Millisecond, requestCharge{host: host, ops: 1}); !throttled || rule.Kind != RuleOps {
		t.Fatalf("request over ops limit: rule=%+v throttled=%v, want ops throttle", rule, throttled)
	}
}

func TestByteWindowResetsAndAdmitsOversizedRequest(t *testing.T) {
	const host = "simdst.blob.test"
	svc := New(IngressThrottle(host, 4))

	if _, throttled, _ := svc.admit(100*time.Millisecond, requestCharge{host: host, bytes: 3}); throttled {
		t.Fatal("request within byte limit was throttled")
	}
	if _, throttled, _ := svc.admit(200*time.Millisecond, requestCharge{host: host, bytes: 2}); !throttled {
		t.Fatal("request exceeding current byte window was admitted")
	}
	if _, throttled, _ := svc.admit(time.Second, requestCharge{host: host, bytes: 2}); throttled {
		t.Fatal("request was throttled after the byte window reset")
	}

	oversized := New(IngressThrottle(host, 4))
	if _, throttled, _ := oversized.admit(100*time.Millisecond, requestCharge{host: host, bytes: 8}); throttled {
		t.Fatal("oversized request was not admitted into an empty window")
	}
	if _, throttled, _ := oversized.admit(200*time.Millisecond, requestCharge{host: host, bytes: 1}); !throttled {
		t.Fatal("request after oversized request should be throttled in the same window")
	}
}

func TestAddBlobSetInterleavesSizes(t *testing.T) {
	svc := New()
	if err := svc.AddBlobSet("simsrc.blob.test", "data", "mix",
		BlobSet{Count: 8, Size: 1024}, BlobSet{Count: 2, Size: 8 << 20}); err != nil {
		t.Fatalf("AddBlobSet: %v", err)
	}

	var largeSlots []int
	var smallCount, largeCount int
	for slot := 0; slot < 10; slot++ {
		o := svc.objects["simsrc.blob.test"][fmt.Sprintf("data/mix%05d", slot)]
		if o == nil {
			t.Fatalf("blob at slot %d is missing", slot)
		}
		switch o.size {
		case 1024:
			smallCount++
		case 8 << 20:
			largeCount++
			largeSlots = append(largeSlots, slot)
		default:
			t.Fatalf("unexpected size %d at slot %d", o.size, slot)
		}
	}
	if smallCount != 8 || largeCount != 2 {
		t.Fatalf("got %d small and %d large blobs, want 8 and 2", smallCount, largeCount)
	}
	if largeSlots[1]-largeSlots[0] < 4 {
		t.Fatalf("large blobs are not interleaved: slots %v", largeSlots)
	}
}

func TestAddBlobSetRejectsNegativeValues(t *testing.T) {
	svc := New()
	if err := svc.AddBlobSet("simsrc.blob.test", "data", "bad", BlobSet{Count: -1, Size: 1024}); err == nil {
		t.Fatal("negative blob count was accepted")
	}
	if err := svc.AddBlobSet("simsrc.blob.test", "data", "bad", BlobSet{Count: 1, Size: -1}); err == nil {
		t.Fatal("negative blob size was accepted")
	}
}

func TestThrottledHeadCarriesMessageInReasonPhrase(t *testing.T) {
	const host = "simdst.blob.test"
	svc := New(OpsThrottle(host, 1))
	svc.AddBlobs(host, "data", "blob", 1, 4)
	proxy := svc.Start()
	defer svc.Close()

	proxyURL, err := url.Parse(proxy)
	if err != nil {
		t.Fatalf("parse proxy URL: %v", err)
	}
	client := &http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(proxyURL)}}
	head := func() *http.Response {
		response, err := client.Head("http://" + host + "/data/blob00000")
		if err != nil {
			t.Fatalf("HEAD: %v", err)
		}
		_ = response.Body.Close()
		return response
	}

	if got := head().StatusCode; got != http.StatusOK {
		t.Fatalf("first HEAD status=%d, want %d", got, http.StatusOK)
	}
	response := head()
	if response.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("second HEAD status=%d, want %d", response.StatusCode, http.StatusServiceUnavailable)
	}
	parsed, err := common.ParseRateLimitHTTPResponse(response)
	if err != nil {
		t.Fatalf("ParseRateLimitHTTPResponse: %v", err)
	}
	if got := common.ClassifyBlobRateLimitResponse(parsed, common.RateLimitTarget); got.Outcome != common.RateLimitOutcomeThrottle || got.Dimension != common.RateLimitOps {
		t.Fatalf("HEAD throttle status=%q classification=%+v, want ops throttle", response.Status, got)
	}
}

func TestCopySourceEgressThrottleIsWrappedAndClassified(t *testing.T) {
	const (
		srcHost = "simsrc.blob.test"
		dstHost = "simdst.blob.test"
	)
	svc := New(EgressThrottle(srcHost, 4))
	svc.AddBlobs(srcHost, "data", "source", 1, 4)
	svc.AddHost(dstHost)
	svc.start = time.Now()

	request := func(destination string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodPut, "http://"+dstHost+"/data/"+destination, nil)
		r.Header.Set("x-ms-copy-source", "http://"+srcHost+"/data/source00000")
		w := httptest.NewRecorder()
		svc.ServeHTTP(w, r)
		return w
	}

	if got := request("first").Code; got != http.StatusCreated {
		t.Fatalf("first copy status=%d, want %d", got, http.StatusCreated)
	}
	w := request("second")
	if w.Code != http.StatusInternalServerError {
		t.Fatalf("second copy status=%d, want %d", w.Code, http.StatusInternalServerError)
	}

	response := &http.Response{StatusCode: w.Code, Header: w.Header(), Body: io.NopCloser(strings.NewReader(w.Body.String()))}
	parsed, err := common.ParseRateLimitHTTPResponse(response)
	if err != nil {
		t.Fatalf("ParseRateLimitHTTPResponse: %v", err)
	}
	classification := common.ClassifyBlobRateLimitResponse(parsed, common.RateLimitTarget)
	if classification.Outcome != common.RateLimitOutcomeThrottle ||
		classification.Side != common.RateLimitSource ||
		classification.Dimension != common.RateLimitEgress {
		t.Fatalf("wrapped source throttle classification=%+v", classification)
	}

	ledger := svc.Ledger()
	got := ledger[len(ledger)-1]
	if got.Bytes != 4 || got.ThrottledBy != "src-egress" ||
		got.Status != http.StatusInternalServerError || got.Code != "CannotVerifyCopySource" {
		t.Fatalf("source throttle ledger entry=%+v", got)
	}
}
