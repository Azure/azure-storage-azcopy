package jobsAdmin

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/Azure/azure-storage-azcopy/v10/common"
	"github.com/stretchr/testify/assert"
)

func setupJobFolders(t *testing.T) (string, string) {
	t.Helper()
	planDir := t.TempDir()
	logDir := t.TempDir()

	origPlanFolder := common.AzcopyJobPlanFolder
	origLogFolder := common.LogPathFolder
	common.AzcopyJobPlanFolder = planDir
	common.LogPathFolder = logDir
	t.Cleanup(func() {
		common.AzcopyJobPlanFolder = origPlanFolder
		common.LogPathFolder = origLogFolder
	})
	return planDir, logDir
}

func createFile(t *testing.T, path string) {
	t.Helper()
	f, err := os.Create(path)
	assert.NoError(t, err)
	assert.NoError(t, f.Close())
}

func assertFileExists(t *testing.T, path string) {
	t.Helper()
	_, err := os.Stat(path)
	assert.NoError(t, err, "expected file to exist: %s", path)
}

func assertFileMissing(t *testing.T, path string) {
	t.Helper()
	_, err := os.Stat(path)
	assert.True(t, os.IsNotExist(err), "expected file to be missing: %s", path)
}

func TestRemoveSingleJobFiles_RemovesInodeStore(t *testing.T) {
	planDir, logDir := setupJobFolders(t)
	jobID := common.NewJobID()
	otherJobID := common.NewJobID()

	planFile := filepath.Join(planDir, fmt.Sprintf("%s--00000.steV1", jobID.String()))
	logFile := filepath.Join(logDir, fmt.Sprintf("%s.log", jobID.String()))
	inodeFile := common.InodeStoreFilePath(jobID)
	otherInodeFile := common.InodeStoreFilePath(otherJobID)

	createFile(t, planFile)
	createFile(t, logFile)
	createFile(t, inodeFile)
	createFile(t, otherInodeFile)

	count, err := RemoveSingleJobFiles(jobID)
	assert.NoError(t, err)
	assert.Equal(t, 3, count)

	assertFileMissing(t, planFile)
	assertFileMissing(t, logFile)
	assertFileMissing(t, inodeFile)
	assertFileExists(t, otherInodeFile)
}

func TestRemoveSingleJobFiles_OnlyInodeStore(t *testing.T) {
	_, _ = setupJobFolders(t)
	jobID := common.NewJobID()
	inodeFile := common.InodeStoreFilePath(jobID)
	createFile(t, inodeFile)

	count, err := RemoveSingleJobFiles(jobID)
	assert.NoError(t, err)
	assert.Equal(t, 1, count)
	assertFileMissing(t, inodeFile)
}

func TestRemoveSingleJobFiles_MissingInodeStoreSucceeds(t *testing.T) {
	planDir, logDir := setupJobFolders(t)
	jobID := common.NewJobID()

	planFile := filepath.Join(planDir, fmt.Sprintf("%s--00000.steV1", jobID.String()))
	logFile := filepath.Join(logDir, fmt.Sprintf("%s.log", jobID.String()))
	createFile(t, planFile)
	createFile(t, logFile)

	count, err := RemoveSingleJobFiles(jobID)
	assert.NoError(t, err)
	assert.Equal(t, 2, count)
	assertFileMissing(t, planFile)
	assertFileMissing(t, logFile)
}

func TestDeleteAllJobFilesExceptCurrent_RemovesInodeStores(t *testing.T) {
	planDir, logDir := setupJobFolders(t)
	currentJobID := common.NewJobID()
	otherJobID := common.NewJobID()
	orphanJobID := common.NewJobID()

	otherPlanFile := filepath.Join(planDir, fmt.Sprintf("%s--00000.steV1", otherJobID.String()))
	otherLogFile := filepath.Join(logDir, fmt.Sprintf("%s.log", otherJobID.String()))
	currentLogFile := filepath.Join(logDir, fmt.Sprintf("%s.log", currentJobID.String()))

	currentInodeFile := common.InodeStoreFilePath(currentJobID)
	otherInodeFile := common.InodeStoreFilePath(otherJobID)
	orphanInodeFile := common.InodeStoreFilePath(orphanJobID)

	createFile(t, otherPlanFile)
	createFile(t, otherLogFile)
	createFile(t, currentLogFile)
	createFile(t, currentInodeFile)
	createFile(t, otherInodeFile)
	createFile(t, orphanInodeFile)

	count, err := DeleteAllJobFilesExceptCurrent(currentJobID)
	assert.NoError(t, err)
	assert.Equal(t, 4, count)

	assertFileMissing(t, otherPlanFile)
	assertFileMissing(t, otherLogFile)
	assertFileMissing(t, otherInodeFile)
	assertFileMissing(t, orphanInodeFile)
	assertFileExists(t, currentLogFile)
	assertFileExists(t, currentInodeFile)
}
