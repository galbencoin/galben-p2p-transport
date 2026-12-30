// Memory budget shared by several goroutines.

package transport

import (
	"sync"
	"testing"
)

func TestSharedBudget(t *testing.T) {
	b := NewBudget(1024)
	done := b.Acquire(1024)
	if done == nil || b.Acquire(1) != nil || b.Acquire(-1) != nil {
		t.Fatal("limit")
	}
	done()
	done()
	if used, duplicates := b.Stats(); used != 0 || duplicates != 1 {
		t.Fatal(used, duplicates)
	}
	var wg sync.WaitGroup
	for range 64 {
		wg.Go(func() {
			if release := b.Acquire(128); release != nil {
				release()
			}
		})
	}
	wg.Wait()
	if b.available.Load() != 1024 {
		t.Fatal("lost budget")
	}
}
