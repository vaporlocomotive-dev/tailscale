// Copyright (c) Tailscale Inc & contributors
// SPDX-License-Identifier: BSD-3-Clause

package backoff

import (
	"context"
	"errors"
	"testing"
	"time"

	"tailscale.com/tstime"
	"tailscale.com/types/logger"
)

// recordingClock is a [tstime.Clock] whose timers fire immediately and
// record the requested duration.
type recordingClock struct {
	tstime.Clock
	durations []time.Duration
}

func (c *recordingClock) NewTimer(d time.Duration) (tstime.TimerController, <-chan time.Time) {
	c.durations = append(c.durations, d)
	ch := make(chan time.Time, 1)
	ch <- time.Time{}
	return time.NewTimer(time.Hour), ch
}

func TestBackOffStaysWithinBounds(t *testing.T) {
	const maxBackoff = 30 * time.Second
	clock := &recordingClock{Clock: tstime.StdClock{}}
	b := NewBackoff("test", logger.Discard, maxBackoff, WithInitialBackoff(time.Second))
	b.Clock = clock

	// Simulate a loop that has been failing for a long time (about a month
	// at maxBackoff). Once the quadratic schedule passes maxBackoff,
	// further failures must not keep growing the failure count until
	// n*n*initialBackoff overflows and the delay goes negative.
	err := errors.New("fail")
	for range 100_000 {
		b.BackOff(context.Background(), err)
	}
	for i, d := range clock.durations {
		if d < 0 || d > maxBackoff*3/2 {
			t.Fatalf("backoff %d = %v, want in [0, %v]", i, d, maxBackoff*3/2)
		}
	}
	if last := clock.durations[len(clock.durations)-1]; last < maxBackoff/2 {
		t.Errorf("final backoff = %v, want >= %v", last, maxBackoff/2)
	}
}
