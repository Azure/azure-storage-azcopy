// Copyright © Microsoft <wastore@microsoft.com>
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

package e2etest

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/sas"
	"github.com/Azure/azure-storage-azcopy/v10/common"
	"github.com/stretchr/testify/require"
)

func TestAzurite_Local(t *testing.T) {
	RunScenarios(t, eOperation.CopyAndSync(), eTestFromTo.Other(common.EFromTo.BlobLocal(), common.EFromTo.LocalBlob()), eValidate.Auto(), anonymousAuthOnly, anonymousAuthOnly,
		params{
			recursive: true,
		}, nil,
		testFiles{
			defaultSize: "1K",
			shouldTransfer: []interface{}{
				folder(""),
				f("file1"),
				folder("test"),
				folder("test/dir1"),
				folder("test/dir1/dir2"),
				f("test/file2"),
				f("test/dir1/file3"),
				f("test/dir1/dir2/file4"),
				folder("test/dir3"),
			},
		}, EAccountType.Azurite(), EAccountType.Azurite(), "")
}

// Note: S2S is not really supported by Azurite.

func TestAzurite_Remove(t *testing.T) {
	RunScenarios(t, eOperation.Remove(), eTestFromTo.Other(common.EFromTo.BlobTrash()), eValidate.Auto(), anonymousAuthOnly, anonymousAuthOnly, params{
		recursive: true,
	}, nil, testFiles{
		defaultSize: "1K",
		shouldTransfer: []interface{}{
			folder(""),
			f("file1"),
			folder("test"),
			folder("test/dir1"),
			folder("test/dir1/dir2"),
			f("test/file2"),
			f("test/dir1/file3"),
			f("test/dir1/dir2/file4"),
			folder("test/dir3"),
		},
	}, EAccountType.Azurite(), EAccountType.Azurite(), "")
}

// Copy job summaries include diagnostic stats even when routine info logging is filtered out.
func TestAzurite_CopyJobSummaryLogLevel(t *testing.T) {
	service := TestResourceFactory{}.GetBlobServiceURL(EAccountType.Azurite())
	for _, level := range []string{"ERROR", "WARNING", "INFO", "NONE"} {
		for _, format := range []string{"text", "json"} {
			t.Run(level+"/"+format, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				container := service.NewContainerClient("summary-" + common.NewJobID().String())
				_, err := container.Create(ctx, nil)
				require.NoError(t, err)
				t.Cleanup(func() {
					cleanupCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
					defer cancel()
					_, err := container.Delete(cleanupCtx, nil)
					require.NoError(t, err)
				})
				destination, err := container.GetSASURL(sas.ContainerPermissions{Read: true, List: true, Create: true, Write: true}, time.Now().Add(time.Hour), nil)
				require.NoError(t, err)

				contents := []byte("job summary test")
				source := filepath.Join(t.TempDir(), "summary.txt")
				require.NoError(t, os.WriteFile(source, contents, 0600))
				logDir := t.TempDir()
				command := exec.CommandContext(ctx, GlobalInputManager{}.GetExecutablePath(), "copy", source, destination,
					"--from-to=LocalBlob", "--log-level="+level, "--output-type="+format, "--skip-version-check", "--disable-telemetry")
				command.Env = append(os.Environ(), "AZCOPY_LOG_LOCATION="+logDir, "AZCOPY_JOB_PLAN_LOCATION="+filepath.Join(logDir, "plans"))
				output, err := command.CombinedOutput()
				require.NoError(t, err, "%s", output)

				// Verify that a real synthetic file was transferred before asserting on its completion log.
				actual := make([]byte, len(contents))
				_, err = container.NewBlockBlobClient("summary.txt").DownloadBuffer(ctx, actual, nil)
				require.NoError(t, err)
				require.Equal(t, contents, actual)

				logs, err := filepath.Glob(filepath.Join(logDir, "*.log"))
				require.NoError(t, err)
				if level == "NONE" {
					require.Empty(t, logs)
					return
				}
				var jobLogs []string
				for _, name := range logs {
					if !strings.HasSuffix(name, "-scanning.log") {
						jobLogs = append(jobLogs, name)
					}
				}
				require.Len(t, jobLogs, 1)
				log, err := os.ReadFile(jobLogs[0])
				require.NoError(t, err)
				require.Contains(t, string(log), "Final Job Status: Completed")
				require.Contains(t, string(log), "Diagnostic stats:")
				if level == "INFO" {
					require.Contains(t, string(log), "ISO 8601 START TIME:")
				} else {
					require.NotContains(t, string(log), "ISO 8601 START TIME:")
				}
			})
		}
	}
}
