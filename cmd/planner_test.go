package cmd

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Azure/azure-storage-azcopy/v10/common"
)

func TestPlannerScanningLoggerLifecycle(t *testing.T) {
	previousJob, previousPath, previousLevel := Client.CurrentJobID, common.LogPathFolder, LogLevel
	previousLogger := common.AzcopyScanningLogger
	defer func() {
		CloseScanningLogger()
		Client.CurrentJobID, common.LogPathFolder, LogLevel = previousJob, previousPath, previousLevel
		common.AzcopyScanningLogger = previousLogger
	}()
	common.LogPathFolder, LogLevel = t.TempDir(), common.LogError
	for range 2 {
		Client.CurrentJobID = common.NewJobID()
		OpenScanningLogger()
		common.AzcopyScanningLogger.Log(common.LogError, "scanner diagnostic fixture")
		CloseScanningLogger()
		if common.AzcopyScanningLogger != nil {
			t.Fatal("closed scanner logger leaked into the next job")
		}
		data, err := os.ReadFile(filepath.Join(common.LogPathFolder, Client.CurrentJobID.String()+"-scanning.log"))
		if err != nil || !strings.Contains(string(data), "scanner diagnostic fixture") || !strings.Contains(string(data), "Closing Log") {
			t.Fatalf("scanner diagnostic was not persisted and closed: %v", err)
		}
	}
}
