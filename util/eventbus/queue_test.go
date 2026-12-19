// Copyright (c) Tailscale Inc & contributors
// SPDX-License-Identifier: BSD-3-Clause

package eventbus

import (
	"slices"
	"testing"
)

func TestQueueBoundedCapacityAndUnboundedSlide(t *testing.T) {
	t.Run("bounded_non_power_of_two", func(t *testing.T) {
		q := queue[int]{capacity: 3}
		q.Add(1)
		q.Add(2)
		q.Add(3)
		if q.Len() != 3 {
			t.Fatalf("Len() = %d; want 3", q.Len())
		}
		if !q.Full() {
			t.Fatal("Full() = false after adding 3 items to capacity-3 queue; want true")
		}

		panicked := false
		func() {
			defer func() {
				if recover() != nil {
					panicked = true
				}
			}()
			q.Add(4)
		}()
		if !panicked {
			t.Fatal("Add(4) on full capacity-3 queue did not panic")
		}

		q.Drop()
		if q.Full() {
			t.Fatal("Full() = true after Drop(); want false")
		}
		q.Add(4)
		if q.Len() != 3 || !q.Full() {
			t.Fatalf("after Drop+Add: Len()=%d Full()=%v; want 3, true", q.Len(), q.Full())
		}
		if got, want := q.Snapshot(), []int{2, 3, 4}; !slices.Equal(got, want) {
			t.Fatalf("Snapshot() = %v; want %v", got, want)
		}
	})

	t.Run("unbounded_steady_state_bounds_cap", func(t *testing.T) {
		q := queue[int]{}
		q.Add(0)
		for i := 1; i <= 10000; i++ {
			q.Add(i)
			q.Drop()
		}
		if cap(q.vals) > 64 {
			t.Fatalf("unbounded steady-state queue cap = %d; want <= 64", cap(q.vals))
		}
	})
}
