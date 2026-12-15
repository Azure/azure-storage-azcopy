package ste

import (
	"net/http"
	"net/url"
	"testing"

	"github.com/Azure/azure-storage-azcopy/v10/common"
)

// rawQueryValue replaces url.Values parsing on every attempt, so it must agree
// with it for the parameters the SDK sends.
func TestRawQueryValueMatchesParsedQuery(t *testing.T) {
	for _, rawQuery := range []string{
		"", "comp=block&blockid=MDAw", "blockid=a%2Bb%3D&comp=blocklist", "comp=", "comp", "a=1",
		"x=1&comp=tags&comp=other", "comp=page%20x", "comp=a+b", "mycomp=1&comp=lease", "comp=lease&",
	} {
		parsed, err := url.ParseQuery(rawQuery)
		if err != nil {
			t.Fatal(err)
		}
		if got, want := rawQueryValue(rawQuery, "comp"), parsed.Get("comp"); got != want {
			t.Errorf("rawQueryValue(%q) = %q, want %q", rawQuery, got, want)
		}
	}
}

func TestBlobRateLimitOperationLabels(t *testing.T) {
	for _, test := range []struct{ method, comp, want string }{
		{http.MethodGet, "", "GET"},
		{http.MethodPut, "block", "PUT block"},
		{http.MethodPut, "blocklist", "PUT blocklist"},
		{http.MethodHead, "properties", "HEAD properties"},
		{http.MethodPut, "somethingnew", "PUT somethingnew"},
	} {
		if got := blobRateLimitOperation(test.method, test.comp); got != test.want {
			t.Errorf("blobRateLimitOperation(%q, %q) = %q, want %q", test.method, test.comp, got, test.want)
		}
	}
}

// The Files policy skips non-Files hosts without parsing the URL; that must
// never skip a URL ShareKeyFromRawURL would accept.
func TestAzureFilesHostCheckNeverSkipsAShare(t *testing.T) {
	for _, raw := range []string{
		"https://acct.file.core.windows.net/share/dir/f.txt",
		"https://ACCT.FILE.core.windows.net/share/f.txt?sv=x",
		"https://acct.file.core.windows.net:443/share",
		"https://acct-secondary.file.core.chinacloudapi.cn/share/f",
		"https://acct.blob.core.windows.net/c/b",
		"https://acct.dfs.core.windows.net/c/b",
		"http://127.0.0.1:10000/devstoreaccount1/c/b",
		"https://acct.file.core.windows.net/",
	} {
		parsed, err := url.Parse(raw)
		if err != nil {
			t.Fatal(err)
		}
		if !isAzureFilesHost(parsed.Host) && common.ShareKeyFromRawURL(parsed.String()) != "" {
			t.Errorf("%s: host check skips a URL that has a share key", raw)
		}
	}
	if !isAzureFilesHost("ACCT.FILE.core.windows.net") || isAzureFilesHost("acct.blob.core.windows.net") {
		t.Error("isAzureFilesHost misclassifies the standard hosts")
	}
}
