package model

import "testing"

func TestJobStatus_CanTransitionTo(t *testing.T) {
	tests := []struct {
		from   JobStatus
		to     JobStatus
		expect bool
	}{
		{JobStatusPending, JobStatusQueued, true},
		{JobStatusPending, JobStatusCancelled, true},
		{JobStatusPending, JobStatusCompleted, false},
		{JobStatusQueued, JobStatusScheduled, true},
		{JobStatusScheduled, JobStatusAssigned, true},
		{JobStatusAssigned, JobStatusRunning, true},
		{JobStatusAssigned, JobStatusFailed, true},
		{JobStatusAssigned, JobStatusPending, true}, // Reclaim returns to pending
		{JobStatusRunning, JobStatusCompleted, true},
		{JobStatusRunning, JobStatusFailed, true},
		{JobStatusFailed, JobStatusScheduled, true}, // Retry
		{JobStatusFailed, JobStatusDeadLetter, true},
		{JobStatusCompleted, JobStatusFailed, false}, // Terminal
		{JobStatusCancelled, JobStatusQueued, false}, // Terminal
		{JobStatusDeadLetter, JobStatusQueued, false}, // Terminal
		{JobStatusCompleted, JobStatusPending, false}, // Terminal
	}

	for _, tt := range tests {
		t.Run(string(tt.from)+"→"+string(tt.to), func(t *testing.T) {
			got := tt.from.CanTransitionTo(tt.to)
			if got != tt.expect {
				t.Errorf("CanTransitionTo(%s, %s) = %v, want %v",
					tt.from, tt.to, got, tt.expect)
			}
		})
	}
}

func TestJobStatus_IsTerminal(t *testing.T) {
	terminal := []JobStatus{JobStatusCompleted, JobStatusCancelled, JobStatusDeadLetter}
	nonTerminal := []JobStatus{JobStatusPending, JobStatusQueued, JobStatusScheduled,
		JobStatusAssigned, JobStatusRunning, JobStatusFailed}

	for _, s := range terminal {
		if !s.IsTerminal() {
			t.Errorf("expected %s to be terminal", s)
		}
	}
	for _, s := range nonTerminal {
		if s.IsTerminal() {
			t.Errorf("expected %s to NOT be terminal", s)
		}
	}
}

func TestWorker_AvailableCapacity(t *testing.T) {
	tests := []struct {
		capacity int
		load     int
		want     int
	}{
		{10, 5, 5},
		{10, 10, 0},
		{10, 15, 0}, // Overloaded
		{10, 0, 10},
	}

	for _, tt := range tests {
		w := Worker{Capacity: tt.capacity, CurrentLoad: tt.load}
		got := w.AvailableCapacity()
		if got != tt.want {
			t.Errorf("Worker{Cap=%d, Load=%d}.AvailableCapacity() = %d, want %d",
				tt.capacity, tt.load, got, tt.want)
		}
	}
}
