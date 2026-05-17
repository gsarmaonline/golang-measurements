// Package goroutines re-implements the experiments from
// "Measuring the Cost of Spawning Goroutines" using shapes that
// can be driven by Go's testing.B framework.
//
// The blog measured wall-clock time at fixed N (1M, 10M, 100M, 1B)
// and compared three shapes. Two issues with that setup:
//
//  1. The "work" function sent its result over a channel, so every
//     run also measured channel-send latency. Channels are a
//     synchronization primitive, not free arithmetic — the
//     bottleneck the blog attributes to "goroutine overhead" is
//     partly channel contention.
//  2. Fixed-N timing doesn't adjust to machine speed. testing.B
//     auto-tunes b.N until the run is long enough to measure
//     accurately, which is what we want.
//
// The functions below are written so the same work unit can be
// exercised under different concurrency shapes from _test.go.
package goroutines

import (
	"sync"
	"sync/atomic"
)

// CalculateSum is the work unit: a single integer add. Kept
// trivial on purpose — we want overhead to dominate.
func CalculateSum(a, b int) int {
	return a + b
}

// SpawnPerRequestChan spawns one goroutine per call and
// returns the result through a channel. This matches the
// blog's approach 1.
func SpawnPerRequestChan(n int) {
	for i := 0; i < n; i++ {
		ch := make(chan int, 1)
		go func(a, b int) {
			ch <- CalculateSum(a, b)
		}(i, i)
		<-ch
	}
}

// SpawnPerRequestWG spawns one goroutine per call but uses a
// WaitGroup + atomic accumulator instead of a channel — this is
// the "channel bottleneck removed" variant.
func SpawnPerRequestWG(n int) uint64 {
	var wg sync.WaitGroup
	var total uint64
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func(a, b int) {
			atomic.AddUint64(&total, uint64(CalculateSum(a, b)))
			wg.Done()
		}(i, i)
	}
	wg.Wait()
	return total
}

// PoolSharedChan runs a fixed pool of workers reading from one
// shared input channel. Matches the blog's approach 2.
func PoolSharedChan(n, workers int) uint64 {
	type job struct{ a, b int }
	in := make(chan job, workers)
	var total uint64
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			for j := range in {
				atomic.AddUint64(&total, uint64(CalculateSum(j.a, j.b)))
			}
		}()
	}
	for i := 0; i < n; i++ {
		in <- job{i, i}
	}
	close(in)
	wg.Wait()
	return total
}

// PoolPerWorkerChan gives each worker its own input channel,
// round-robining work across them. Matches the blog's approach 3.
func PoolPerWorkerChan(n, workers int) uint64 {
	type job struct{ a, b int }
	ins := make([]chan job, workers)
	for i := range ins {
		ins[i] = make(chan job, 1)
	}
	var total uint64
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		w := w
		go func() {
			defer wg.Done()
			for j := range ins[w] {
				atomic.AddUint64(&total, uint64(CalculateSum(j.a, j.b)))
			}
		}()
	}
	for i := 0; i < n; i++ {
		ins[i%workers] <- job{i, i}
	}
	for _, ch := range ins {
		close(ch)
	}
	wg.Wait()
	return total
}

// Serial is the no-goroutine baseline.
func Serial(n int) uint64 {
	var total uint64
	for i := 0; i < n; i++ {
		total += uint64(CalculateSum(i, i))
	}
	return total
}
