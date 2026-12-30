package traverser

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

type stubSyncTraverser struct{ err error }

func (s stubSyncTraverser) Traverse(objectMorpher, ObjectProcessor, []ObjectFilter) error {
	return s.err
}

func (s stubSyncTraverser) IsDirectory(bool) (bool, error) { return true, nil }

// A sync destination whose prefix is empty or absent must not fail the job. The blob traverser
// reports it as errSyncDestinationNotFound, with no SDK error for Enumerate to recognise.
func TestSyncEnumerateAcceptsEmptyDestination(t *testing.T) {
	emptyDestination := fmt.Errorf("blob %s %w. Err %s", "https://acct.blob.core.windows.net/c", errSyncDestinationNotFound, "BlobNotFound")
	finalized := false
	enumerator := NewSyncEnumerator(stubSyncTraverser{err: emptyDestination}, stubSyncTraverser{}, NewObjectIndexer(), nil,
		func(StoredObject) error { return nil }, func() error { finalized = true; return nil })

	require.NoError(t, enumerator.Enumerate())
	require.True(t, finalized, "enumeration must continue to finalize after an empty destination")
}

func TestSyncEnumerateStillFailsOnOtherErrors(t *testing.T) {
	boom := errors.New("listing failed")
	enumerator := NewSyncEnumerator(stubSyncTraverser{err: boom}, stubSyncTraverser{}, NewObjectIndexer(), nil,
		func(StoredObject) error { return nil }, func() error { return nil })

	require.ErrorIs(t, enumerator.Enumerate(), boom)
}
