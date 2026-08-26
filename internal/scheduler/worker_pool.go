package scheduler

import (
	"sync"

	"github.com/google/uuid"
)

// ============================================================================
// Worker Pool
//
// Tracks available workers and their capacity for the scheduler.
// In production, this would manage gRPC connections to remote workers.
// For the in-process version, it manages local goroutine workers.
//
// Concurrency:
//   - Thread-safe via RWMutex for reads (capacity checks)
//   - Writes (assignment) use the mutex
//
// Capacity tracking:
//   - Each worker reports capacity and current load.
//   - Scheduler assigns jobs only to workers with available capacity.
//   - This prevents overloading a single worker.
//
// Worker selection strategy:
//   - Least-loaded: assign to worker with lowest current_load.
//   - This distributes work evenly and prevents hotspots.
//   - Alternative: round-robin (simpler, less optimal under skewed loads).
// ============================================================================

type WorkerPool struct {
	workers map[uuid.UUID]*WorkerConn
	mu      sync.RWMutex
}

type WorkerConn struct {
	ID       uuid.UUID
	Host     string
	Port     int
	Capacity int
	Load     int
	// In production, this would hold a gRPC client connection
	// conn *grpc.ClientConn
}

func NewWorkerPool() *WorkerPool {
	return &WorkerPool{
		workers: make(map[uuid.UUID]*WorkerConn),
	}
}

func (wp *WorkerPool) Add(w *WorkerConn) {
	wp.mu.Lock()
	defer wp.mu.Unlock()
	wp.workers[w.ID] = w
}

func (wp *WorkerPool) Remove(id uuid.UUID) {
	wp.mu.Lock()
	defer wp.mu.Unlock()
	delete(wp.workers, id)
}

func (wp *WorkerPool) GetLeastLoaded() *WorkerConn {
	wp.mu.RLock()
	defer wp.mu.RUnlock()

	var best *WorkerConn
	for _, w := range wp.workers {
		avail := w.Capacity - w.Load
		if avail <= 0 {
			continue
		}
		if best == nil || w.Load < best.Load {
			best = w
		}
	}
	return best
}

func (wp *WorkerPool) GetAvailable() []*WorkerConn {
	wp.mu.RLock()
	defer wp.mu.RUnlock()

	var available []*WorkerConn
	for _, w := range wp.workers {
		if w.Capacity-w.Load > 0 {
			available = append(available, w)
		}
	}
	return available
}

func (wp *WorkerPool) Size() int {
	wp.mu.RLock()
	defer wp.mu.RUnlock()
	return len(wp.workers)
}

func (wp *WorkerPool) UpdateLoad(id uuid.UUID, load int) {
	wp.mu.Lock()
	defer wp.mu.Unlock()
	if w, ok := wp.workers[id]; ok {
		w.Load = load
	}
}
