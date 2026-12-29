package e2etest

import (
	"reflect"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSyncFilePreserveInfoRetriesIncompleteDestinationVariations(t *testing.T) {
	var variations []string
	t.Run("SyncTestSuite", func(t *testing.T) {
		t.Run("Scenario_SyncFilePreserveInfoRetriesIncompleteDestination", func(t *testing.T) {
			scenario := func(svm *ScenarioVariationManager) {
				if svm.Dryrun() {
					(&SyncTestSuite{}).Scenario_SyncFilePreserveInfoRetriesIncompleteDestination(svm)
					return
				}
				variations = append(variations, svm.VariationName())
			}
			manager := NewScenarioManager(t, reflect.ValueOf(scenario))
			manager.runNow = true
			manager.RunScenario()
		})
	})

	expected := []string{"File"}
	if runtime.GOOS == "windows" {
		expected = append(expected, "Local")
	}
	require.ElementsMatch(t, expected, variations)
}
