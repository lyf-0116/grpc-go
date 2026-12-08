/*
 *
 * Copyright 2026 gRPC Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 */

package transport

import (
	"testing"
	"time"
)

// runOneCycle drives a full BDP measurement cycle: an add() starts the cycle
// and the matching ping ack runs calculate(). The sample size is the number of
// bytes "received" during the cycle.
func runOneCycle(b *bdpEstimator, sample uint32) {
	b.add(sample)
	b.calculate(bdpPing.data)
}

func (s) TestBDPEstimator_GrowOnlyByDefault(t *testing.T) {
	var updatedTo []uint32
	b := &bdpEstimator{
		bdp:               initialWindowSize,
		updateFlowControl: func(n uint32) { updatedTo = append(updatedTo, n) },
	}
	// Drive idle cycles after the initial window; no shrink should occur
	// because minWindowSize is zero.
	for i := 0; i < 5; i++ {
		runOneCycle(b, 0)
	}
	if len(updatedTo) != 0 {
		t.Fatalf("grow-only estimator shrunk to %v", updatedTo)
	}
}

func (s) TestBDPEstimator_ShrinkAfterIdleCycles(t *testing.T) {
	const minWindow = uint32(65535)
	var current uint32 = 1 << 20
	b := &bdpEstimator{
		bdp:               current,
		minWindowSize:     minWindow,
		updateFlowControl: func(n uint32) { current = n },
	}
	// The first idle cycle halves the window.
	runOneCycle(b, 0)
	if current != 1<<19 {
		t.Fatalf("window after first idle cycle = %d, want %d", current, 1<<19)
	}
	// Further idle cycles keep halving until the floor is reached.
	runOneCycle(b, 0)
	runOneCycle(b, 0)
	runOneCycle(b, 0)
	if current != minWindow {
		t.Fatalf("window = %d, want floor %d", current, minWindow)
	}
	// Stays pinned at the floor.
	runOneCycle(b, 0)
	if current != minWindow {
		t.Fatalf("window below floor = %d, want %d", current, minWindow)
	}
}

func (s) TestBDPEstimator_BusyCyclePreventsShrink(t *testing.T) {
	oldThreshold := shrinkConsecutiveSamples
	shrinkConsecutiveSamples = 2
	defer func() { shrinkConsecutiveSamples = oldThreshold }()
	b := &bdpEstimator{
		bdp:               1 << 20,
		minWindowSize:     65535,
		updateFlowControl: func(uint32) {},
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	// One low sample does not shrink at threshold 2.
	b.sample = 0
	if _, ok := b.maybeShrinkLocked(); ok {
		t.Fatalf("shrank after a single low sample")
	}
	// A sample exercising at least beta of the window resets the counter.
	b.sample = b.bdp * 3 / 4
	if _, ok := b.maybeShrinkLocked(); ok {
		t.Fatalf("a busy sample must not shrink the window")
	}
	if b.lowSamples != 0 {
		t.Fatalf("busy sample did not reset the low-sample counter: %d", b.lowSamples)
	}
	// The next single low sample still does not shrink after the reset.
	b.sample = 0
	if _, ok := b.maybeShrinkLocked(); ok {
		t.Fatalf("shrank after only one low sample following a busy one")
	}
	// The second consecutive low sample does.
	newBDP, ok := b.maybeShrinkLocked()
	if !ok || newBDP != 1<<19 {
		t.Fatalf("second low sample: got bdp %d ok %v, want %d", newBDP, ok, 1<<19)
	}
}

func (s) TestBDPEstimator_IdleWatchdogShrinksWithoutData(t *testing.T) {
	const minWindow = uint32(65535)
	var current uint32 = 1 << 20
	changes := make(chan uint32, 4)
	b := &bdpEstimator{
		bdp:               current,
		minWindowSize:     minWindow,
		updateFlowControl: func(n uint32) { changes <- n },
		enqueueShrink:     func(n uint32) { changes <- n },
	}
	b.startIdleWatchdogWithInterval(20 * time.Millisecond)
	defer b.stopIdleWatchdog()

	// The first watchdog tick must bring the window straight to the floor,
	// even though no DATA frame ever arrives (the production interval makes
	// this happen within 15s, well inside the 30s recovery target).
	deadline := time.After(2 * time.Second)
	select {
	case n := <-changes:
		if n != minWindow {
			t.Fatalf("watchdog shrink = %d, want floor %d", n, minWindow)
		}
	case <-deadline:
		t.Fatalf("watchdog did not shrink the idle connection")
	}
	// No further changes once at the floor.
	select {
	case n := <-changes:
		t.Fatalf("unexpected extra shrink at floor: %d", n)
	case <-time.After(80 * time.Millisecond):
	}
}

func (s) TestBDPEstimator_StopIdleWatchdog(t *testing.T) {
	b := &bdpEstimator{
		bdp:               1 << 20,
		minWindowSize:     65535,
		updateFlowControl: func(uint32) {},
	}
	b.startIdleWatchdog()
	b.stopIdleWatchdog()
	// Stopping twice must be safe (no close-of-closed-channel panic).
	b.stopIdleWatchdog()
}
