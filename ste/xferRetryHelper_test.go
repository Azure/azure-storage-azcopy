package ste

import (
	"errors"
	"net/http"
	"runtime"
	"syscall"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
	"github.com/stretchr/testify/assert"
)

func TestGetShouldRetry(t *testing.T) {
	type ResponseRetryPair struct {
		Resp        *http.Response
		Err         error
		ShouldRetry bool
	}
	type TestEntry struct {
		TestCond func() bool

		Rules RetryCodes
		Tests []*ResponseRetryPair // pointers so they can be excluded by OS
		// CustomTest overrides Tests
		CustomTest func(t *testing.T, retryFunc RetryFunc)
	}

	ParseRules := func(in string) RetryCodes {
		o, err := ParseRetryCodes(in)
		assert.NoErrorf(t, err, "failed to parse rule `%s`", in)
		return o
	}

	RespTest := func(status int, code string, retry bool) *ResponseRetryPair {
		return &ResponseRetryPair{
			Resp: &http.Response{
				StatusCode: status,
				Header: map[string][]string{
					"x-ms-error-code": {code},
				},
			},
			ShouldRetry: retry,
		}
	}

	ErrorTest := func(err error, retry bool) *ResponseRetryPair {
		return &ResponseRetryPair{
			Err:         err,
			ShouldRetry: retry,
		}
	}

	syscallErrnoTests := func(errs []error, retry bool) []*ResponseRetryPair {
		out := make([]*ResponseRetryPair, len(errs)*2)

		for k, v := range errs {
			out[k*2] = ErrorTest(v, retry)
			out[(k*2)+1] = ErrorTest(errors.New(v.Error()), retry)
		}

		return out
	}

	CopySourceTest := func(status int, copySourceStatus string, retry bool) *ResponseRetryPair {
		return &ResponseRetryPair{
			Resp: &http.Response{
				StatusCode: status,
				Header: map[string][]string{
					"x-ms-error-code":              {string(bloberror.CannotVerifyCopySource)},
					"x-ms-copy-source-status-code": {copySourceStatus},
				},
			},
			ShouldRetry: retry,
		}
	}

	_ = ParseRules

	retriedErrnos := []error{
		syscall.ECONNRESET,    // connection reset by peer
		syscall.ECONNREFUSED,  // connection refused
		syscall.ECONNABORTED,  // software caused connection abort
		syscall.ETIMEDOUT,     // connection timed out
		syscall.EPIPE,         // broken pipe
		syscall.EADDRINUSE,    // address already in use
		syscall.EADDRNOTAVAIL, // address not available
	}
	matrix := []TestEntry{
		{ // porting the original test in
			Rules: nil,
			CustomTest: func(t *testing.T, retryFunc RetryFunc) {
				assert.Nil(t, retryFunc)
			},
		},
		{
			Rules: ParseRules("409: ShareAlreadyExists, ShareBeingDeleted, BlobAlreadyExists; 500; 404: BlobNotFound"),
			Tests: []*ResponseRetryPair{
				RespTest(409, string(bloberror.BlobAlreadyExists), true),
				RespTest(500, string(bloberror.ServerBusy), true),  // matches 500 cond
				RespTest(502, string(bloberror.ServerBusy), false), // does not match status code
				RespTest(409, string(bloberror.ContainerBeingDeleted), false),
			},
		},
		{
			TestCond: func() bool {
				return runtime.GOOS == "windows" || runtime.GOOS == "darwin" || runtime.GOOS == "linux"
			},
			Rules: ParseRules("409: ShareAlreadyExists, ShareBeingDeleted, BlobAlreadyExists; 500; 404: BlobNotFound"),
			Tests: syscallErrnoTests(retriedErrnos, true),
		},
		{ // test full code removal
			Rules: ParseRules("400; 500; -400"),
			Tests: []*ResponseRetryPair{
				RespTest(400, "asdf", false),
				RespTest(500, "asdf", true),
			},
		},
		{ // Partial code removal
			Rules: ParseRules("400: foo, bar; -400: foo"),
			Tests: []*ResponseRetryPair{
				RespTest(400, "foo", false),
				RespTest(400, "bar", true),
			},
		},
		{ // A request that failed without a response is retried, as azcore's default policy does.
			Rules: ParseRules("408;429;500;502;503;504"),
			Tests: []*ResponseRetryPair{
				ErrorTest(errors.New("read tcp 10.0.0.1:443: read: connection reset by peer"), true),
				ErrorTest(errors.New("context deadline exceeded"), true),
				RespTest(404, string(bloberror.BlobNotFound), false),
				{Resp: &http.Response{StatusCode: 503, Header: http.Header{}}, ShouldRetry: true}, // no x-ms-error-code
				{Resp: &http.Response{StatusCode: 404, Header: http.Header{}}, ShouldRetry: false},
			},
		},
		{ // A server-side copy is retried on the copy source's status code.
			Rules: ParseRules("408;429;500;502;503;504"),
			Tests: []*ResponseRetryPair{
				CopySourceTest(409, "500", true),
				CopySourceTest(409, "403", false),
			},
		},
		{ // Inverse code removal
			Rules: ParseRules("-400: foo"),
			Tests: []*ResponseRetryPair{
				RespTest(400, "foo", false),
				RespTest(400, "bar", true),
				RespTest(400, "asdf", true),
			},
		},
	}

	for entryNum, v := range matrix {
		if v.TestCond != nil && !v.TestCond() {
			continue // ignore this test
		}

		RetryStatusCodes = v.Rules
		shouldRetry := GetShouldRetry(nil)

		if v.CustomTest != nil {
			v.CustomTest(t, shouldRetry)
		}

		for testNum, v := range v.Tests {
			res := shouldRetry(v.Resp, v.Err)
			assert.Equalf(t, v.ShouldRetry, res, "expected result mismatch on entry %d test %d \n %v", entryNum, testNum,
				matrix[entryNum].Tests[testNum])
		}
	}
}

func TestGetErrorCode(t *testing.T) {
	a := assert.New(t)

	// Test with no error code
	header := make(http.Header)
	header["x-ms-meta-foo"] = []string{"bar"}
	response := &http.Response{Header: header}
	codeNil := getErrorCodes(response)
	a.Nil(codeNil)

	// Test with error code
	header = make(http.Header)
	header["x-ms-error-code"] = []string{"BlobAlreadyExists"}
	response = &http.Response{Header: header}
	code := getErrorCodes(response)[0]
	a.Equal("BlobAlreadyExists", code)

	// Test with error code
	header = make(http.Header)
	header.Set("x-ms-error-code", "BlobBeingDeleted")
	response = &http.Response{Header: header}
	code = getErrorCodes(response)[0]
	a.Equal("BlobBeingDeleted", code)

	// Test with copy source error code
	header = make(http.Header)
	header.Set("x-ms-copy-source-error-code", "CopySourceErrCode")
	response = &http.Response{Header: header}
	code = getErrorCodes(response)[0]
	a.Equal("CopySourceErrCode", code)

	// Test with error code and copy source error code
	header = make(http.Header)
	header.Set("X-Ms-Copy-Source-Error-Code", "AccessDenied")
	header.Set("x-ms-error-code", "CouldNotVerifyCopySource")
	response = &http.Response{Header: header}
	codes := getErrorCodes(response)
	a.Equal([]string{"CouldNotVerifyCopySource", "AccessDenied"}, codes)

	// Test with wrong header and copy source error code
	header = make(http.Header)
	header.Set("X-Ms-Copy-Source-Error-Code", "AccessDenied")
	header.Set("x-ms-foo-bar", "RandomErrCode")
	response = &http.Response{Header: header}
	codes = getErrorCodes(response)
	a.Equal([]string{"AccessDenied"}, codes)
}

func TestGetCopySourceStatusCodes(t *testing.T) {
	a := assert.New(t)

	// Test with no status code
	header := make(http.Header)
	header.Set("x-ms-foo-bar", "200")
	response := &http.Response{Header: header}
	code := getCopySourceStatusCode(response)
	a.Empty(code)

	// Test with copy source status code
	header = make(http.Header)
	header.Set("x-ms-copy-source-status-code", "408")
	response = &http.Response{Header: header}
	code = getCopySourceStatusCode(response)
	a.Equal("408", code)

	// Test with copy source status code
	header = make(http.Header)
	header.Set("X-Ms-Copy-Source-Status-Code", "429")
	response = &http.Response{Header: header}
	code = getCopySourceStatusCode(response)
	a.Equal("429", code)
}

func TestParseRetryCodes(t *testing.T) {
	a := assert.New(t)

	// deltas are always opposite of the default action
	codes := func(defaultAction bool, deltas ...string) StorageErrorCodes {
		out := StorageErrorCodes{
			StorageErrorCodesWildcard: defaultAction,
		}

		for _, v := range deltas {
			out[v] = !defaultAction
		}

		return out
	}

	// input to expected result
	TestMatrix := map[string]RetryCodes{
		"": nil, // no codes
		"500": { // one code
			500: codes(true),
		},
		// several codes with mixed empty data
		"500; 404:; 403:,": {
			500: codes(true),
			404: codes(true),
			403: codes(true),
		},
		// one code with several storage errors
		"409:ShareAlreadyExists, ShareBeingDeleted,BlobAlreadyExists": {
			409: codes(false, "ShareAlreadyExists", "ShareBeingDeleted", "BlobAlreadyExists"),
		},
		// multiple codes with mixed data
		"409:ShareAlreadyExists, ShareBeingDeleted,BlobAlreadyExists; 500; 404: BlobNotFound": {
			409: codes(false, "ShareAlreadyExists", "ShareBeingDeleted", "BlobAlreadyExists"),
			500: codes(true),
			404: codes(false, "BlobNotFound"),
		},
		// redacting a full code
		"400; 500; -400": {
			400: codes(false),
			500: codes(true),
		},
		// redacting part of a code
		"404; 500; -404: BlobNotFound": {
			404: codes(true, "BlobNotFound"),
			500: codes(true),
		},
		// stacking effects
		"-500; 500: FooBar; 500: Baz; 500: Asdf; -500: Asdf": {
			500: codes(false, "FooBar", "Baz"),
		},
	}

	for k, v := range TestMatrix {
		rc, err := ParseRetryCodes(k)
		a.NoError(err, "Parsing error codes `"+k+"`")
		a.Equal(v, rc, "input: `"+k+"`")
	}
}

func TestParseRetryCodesNegative(t *testing.T) {
	a := assert.New(t)

	code := " ;"
	_, err := ParseRetryCodes(code)
	a.NotNil(err)
	a.Contains(err.Error(), "http status code must be an int")

	code = "a:b:c"
	_, err = ParseRetryCodes(code)
	a.NotNil(err)
	a.Contains(err.Error(), "each status code must be followed by a comma separated list of status codes")

	code = "a"
	_, err = ParseRetryCodes(code)
	a.NotNil(err)
	a.Contains(err.Error(), "http status code must be an int")
}
