//go:build smslidingwindow

package cmd

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/Azure/azure-storage-azcopy/v10/common"
)

// mergeStaticFlatRanges runs the existing merge join on identically bounded source/target pairs.
// Each pair preserves its own ordering; outputs from different ranges need no global ordering.
func mergeStaticFlatRanges(ctx context.Context, workers int, enumerator *syncEnumerator,
	cca *cookedSyncCmdArgs, source, destination ResourceTraverser) error {
	src, srcOK := source.(*blobTraverser)
	dst, dstOK := destination.(*blobTraverser)
	if !srcOK || !dstOK {
		return fmt.Errorf("static flat sync requires native Blob traversers")
	}
	for _, traverser := range []*blobTraverser{src, dst} {
		if err := traverser.validateFlatRanges(); err != nil {
			return err
		}
	}
	// Wrap shared job counters without changing the original enumerator's callbacks.
	var countMu sync.Mutex
	local := *enumerator
	if increment := enumerator.primaryTraverserTemplate.options.IncrementNotTransferred; increment != nil {
		local.primaryTraverserTemplate.options.IncrementNotTransferred = func(entity common.EntityType) {
			countMu.Lock()
			defer countMu.Unlock()
			increment(entity)
		}
	}
	var rangeFailure error
	var failureOnce sync.Once
	report := func(bounds flatListRange, err error) bool {
		// Scanner reporting must not turn an incomplete sync into a successful job.
		failureOnce.Do(func() { rangeFailure = err })
		return src.reportFlatRangeError(bounds, err)
	}
	err := runFlatListRanges(ctx, workers, report, func(ctx context.Context, bounds flatListRange) error {
		pairCtx, cancelCause := context.WithCancelCause(ctx)
		cancel := func() { cancelCause(nil) }
		defer cancel()
		// Cancel a blocked peer immediately, preserving the first failure rather than its
		// peer's resulting cancellation error. Other range pairs retain their own contexts.
		source := &flatRangeTraverser{
			blob: src.rangeClone(pairCtx, &countMu), bounds: bounds,
			onError: func(err error) {
				cancelCause(src.flatRangeError(bounds, &mergeJoinTraversalError{location: cca.fromTo.From(),
					err: fmt.Errorf("source traversal error during merge-join: %w", err)}))
			},
		}
		destination := &flatRangeTraverser{
			blob: dst.rangeClone(pairCtx, &countMu), bounds: bounds,
			onError: func(err error) {
				if !IsDestinationNotFoundDuringSync(err) {
					cancelCause(dst.flatRangeError(bounds, &mergeJoinTraversalError{location: cca.fromTo.To(),
						err: fmt.Errorf("destination traversal error during merge-join: %w", err)}))
				}
			},
		}
		// The synthetic leading separator is removed by buildChildPath. A real
		// leading separator in a blob name survives; range bounds are never paths.
		dirs, err := mergeJoinTwoWaySyncDir(pairCtx, cancel, &local, cca, "/", source, destination, true)
		var mergeErr *mergeJoinTraversalError
		if err != nil && !errors.As(err, &mergeErr) {
			return err
		}
		var traversalErr *flatListRangeErrorInfo
		if errors.As(context.Cause(pairCtx), &traversalErr) {
			return traversalErr
		}
		if err != nil {
			return err
		}
		if len(dirs) != 0 {
			return fmt.Errorf("static flat sync unexpectedly produced child directories")
		}
		return nil
	})
	return errors.Join(err, rangeFailure)
}
