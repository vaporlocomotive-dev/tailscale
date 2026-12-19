// Copyright (c) Tailscale Inc & contributors
// SPDX-License-Identifier: BSD-3-Clause

package eventbus

import (
	"slices"
)

// queue is an ordered queue of length up to capacity,
// if capacity is non-zero. Otherwise it is unbounded.
type queue[T any] struct {
	vals     []T
	start    int
	capacity int // zero means unbounded
}

func (q *queue[T]) Full() bool {
	return q.capacity > 0 && q.Len() >= q.capacity
}

func (q *queue[T]) Empty() bool {
	return q.start == len(q.vals)
}

func (q *queue[T]) Len() int {
	return len(q.vals) - q.start
}

// Add adds v to the end of the queue. Panics if the queue is full.
func (q *queue[T]) Add(v T) {
	if q.Full() {
		panic("Add on a full queue")
	}
	if q.vals == nil && q.capacity > 0 {
		q.vals = make([]T, 0, q.capacity)
	}
	if (q.capacity > 0 && len(q.vals) >= q.capacity) ||
		(q.capacity == 0 && len(q.vals) == cap(q.vals) && q.start > 0 && q.start >= len(q.vals)/2) {
		// Slide remaining values back to the start of the array.
		n := copy(q.vals, q.vals[q.start:])
		clear(q.vals[n:])
		q.vals = q.vals[:n]
		q.start = 0
	}

	q.vals = append(q.vals, v)
}

// Peek returns the first value in the queue, without removing it from
// the queue, or nil if the queue is empty.
func (q *queue[T]) Peek() T {
	if q.Empty() {
		var zero T
		return zero
	}

	return q.vals[q.start]
}

// Drop discards the first value in the queue, if any.
func (q *queue[T]) Drop() {
	if q.Empty() {
		return
	}

	var zero T
	q.vals[q.start] = zero
	q.start++
	if q.Empty() {
		// Reset cursor to start of array, it's free to do.
		q.start = 0
		q.vals = q.vals[:0]
	}
}

// Snapshot returns a copy of the queue's contents.
func (q *queue[T]) Snapshot() []T {
	return slices.Clone(q.vals[q.start:])
}
