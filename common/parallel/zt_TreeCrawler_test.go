package parallel

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestTreeCrawlerCancellationWithFullErrorOutput(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	workerFinished := make(chan struct{})
	c := &crawler{
		output:      make(chan CrawlResult, 1000),
		parallelism: 1,
		cond:        sync.NewCond(&sync.Mutex{}),
		workerBody: func(Directory, func(Directory), func(DirectoryEntry, error)) error {
			close(workerFinished)
			return errors.New("directory enumeration failed")
		},
	}
	for i := 0; i < cap(c.output); i++ {
		c.output <- CrawlResult{item: i}
	}

	done := make(chan struct{})
	go func() {
		c.start(ctx, "root")
		close(done)
	}()

	select {
	case <-workerFinished:
	case <-time.After(2 * time.Second):
		t.Fatal("directory worker did not run")
	}
	cancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Error("crawler did not stop after cancellation with a full output channel")
	}

	// Drain only after checking shutdown, so a blocked error send cannot hide the bug.
	for range c.output {
	}
	<-done
}

func TestTreeCrawlerContinuesAfterMoreThanBufferCapacityErrors(t *testing.T) {
	for _, parallelism := range []int{4, 48} {
		t.Run(fmt.Sprintf("workers-%d", parallelism), func(t *testing.T) {
			testTreeCrawlerContinuesAfterMoreThanBufferCapacityErrors(t, parallelism)
		})
	}
}

func testTreeCrawlerContinuesAfterMoreThanBufferCapacityErrors(t *testing.T, parallelism int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	const directoryCount = 1100
	expectedErr := errors.New("directory enumeration failed")
	results := Crawl(ctx, -1,
		func(dir Directory, enqueueDir func(Directory), enqueueOutput func(DirectoryEntry, error)) error {
			if dir.(int) == -1 {
				for i := 0; i < directoryCount; i++ {
					enqueueDir(i)
				}
				return nil
			}
			enqueueOutput(dir, nil)
			return expectedErr
		}, parallelism)

	items := make(map[int]bool)
	errorCount := 0
	for result := range results {
		item, err := result.Item()
		if err != nil {
			if !errors.Is(err, expectedErr) {
				t.Fatalf("unexpected crawl error: %v", err)
			}
			errorCount++
		} else {
			items[item.(int)] = true
		}
	}
	if ctx.Err() != nil {
		t.Fatalf("crawl did not complete before timeout: %v", ctx.Err())
	}
	if len(items) != directoryCount || errorCount != directoryCount {
		t.Fatalf("got %d items and %d errors; want %d of each", len(items), errorCount, directoryCount)
	}
}
