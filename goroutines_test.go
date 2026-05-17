package goroutines

import (
	"runtime"
	"testing"
)

// Correctness: every variant must compute the same sum for a
// fixed N. If a benchmark ever drifts, the unit test catches it
// before the timing numbers mislead us.
func TestVariantsAgree(t *testing.T) {
	const n = 10_000
	want := Serial(n)

	if got := SpawnPerRequestWG(n); got != want {
		t.Errorf("SpawnPerRequestWG = %d, want %d", got, want)
	}
	if got := PoolSharedChan(n, 10); got != want {
		t.Errorf("PoolSharedChan(10) = %d, want %d", got, want)
	}
	if got := PoolPerWorkerChan(n, 10); got != want {
		t.Errorf("PoolPerWorkerChan(10) = %d, want %d", got, want)
	}
}

// Benchmarks. Each iteration of b.N is one work unit, so the
// per-op numbers (ns/op) are directly comparable across shapes.
// Run with: go test -bench=. -benchmem -benchtime=3s

func BenchmarkSerial(b *testing.B) {
	var sink uint64
	for i := 0; i < b.N; i++ {
		sink += uint64(CalculateSum(i, i))
	}
	_ = sink
}

func BenchmarkSpawnPerRequestChan(b *testing.B) {
	for i := 0; i < b.N; i++ {
		ch := make(chan int, 1)
		go func(a, c int) { ch <- CalculateSum(a, c) }(i, i)
		<-ch
	}
}

// "Channel bottleneck removed": each iteration still spawns a
// goroutine, but synchronization is a single atomic add + WaitGroup.
// Compare against BenchmarkSpawnPerRequestChan to isolate the
// channel cost from the goroutine-spawn cost.
func BenchmarkSpawnPerRequestWG(b *testing.B) {
	_ = SpawnPerRequestWG(b.N)
}

func BenchmarkPoolSharedChan_10(b *testing.B)   { _ = PoolSharedChan(b.N, 10) }
func BenchmarkPoolSharedChan_100(b *testing.B)  { _ = PoolSharedChan(b.N, 100) }
func BenchmarkPoolSharedChan_1000(b *testing.B) { _ = PoolSharedChan(b.N, 1000) }

// Pool sized to match GOMAXPROCS — the "right" number of workers
// for CPU-bound work. Anything larger is the overhead the blog
// observed.
func BenchmarkPoolSharedChan_GOMAXPROCS(b *testing.B) {
	_ = PoolSharedChan(b.N, runtime.GOMAXPROCS(0))
}

func BenchmarkPoolPerWorkerChan_10(b *testing.B)  { _ = PoolPerWorkerChan(b.N, 10) }
func BenchmarkPoolPerWorkerChan_100(b *testing.B) { _ = PoolPerWorkerChan(b.N, 100) }
