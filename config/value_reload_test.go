package config

import (
	"testing"
	"time"
)

func TestAtomicValueSupportsTypeChangesAndNil(t *testing.T) {
	value := &atomicValue{}
	value.Store(30)
	if got := value.Load(); got != 30 {
		t.Fatalf("initial Load() = %#v; want 30", got)
	}
	if got, err := value.Int(); err != nil || got != 30 {
		t.Fatalf("Int() = %d, %v; want 30", got, err)
	}

	value.Store(60.0)
	if got := value.Load(); got != float64(60) {
		t.Fatalf("type-changed Load() = %#v (%T); want float64(60)", got, got)
	}
	if got, err := value.Float(); err != nil || got != 60 {
		t.Fatalf("Float() = %v, %v; want 60", got, err)
	}

	value.Store(nil)
	if got := value.Load(); got != nil {
		t.Fatalf("nil Store Load() = %#v; want nil", got)
	}
}

func TestWatchRetryDelayBacksOffAndCaps(t *testing.T) {
	tests := []struct {
		attempt int
		want    time.Duration
	}{
		{1, time.Second},
		{2, 2 * time.Second},
		{3, 4 * time.Second},
		{4, 8 * time.Second},
		{5, 16 * time.Second},
		{6, 30 * time.Second},
		{7, 30 * time.Second},
	}
	for _, tt := range tests {
		if got := watchRetryDelay(tt.attempt); got != tt.want {
			t.Errorf("watchRetryDelay(%d) = %v; want %v", tt.attempt, got, tt.want)
		}
	}
}
