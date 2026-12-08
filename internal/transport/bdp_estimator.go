/*
 *
 * Copyright 2017 gRPC authors.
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
	"sync"
	"time"
)

const (
	// bdpLimit is the maximum value the flow control windows will be increased
	// to.  TCP typically limits this to 4MB, but some systems go up to 16MB.
	// Since this is only a limit, it is safe to make it optimistic.
	bdpLimit = (1 << 20) * 16
	// alpha is a constant factor used to keep a moving average
	// of RTTs.
	alpha = 0.9
	// If the current bdp sample is greater than or equal to
	// our beta * our estimated bdp and the current bandwidth
	// sample is the maximum bandwidth observed so far, we
	// increase our bbp estimate by a factor of gamma.
	beta = 0.66
	// To put our bdp to be smaller than or equal to twice the real BDP,
	// we should multiply our current sample with 4/3, however to round things out
	// we use 2 as the multiplication factor.
	gamma = 2
	// shrinkFactor is applied to the BDP estimate when a measurement cycle
	// shows that the connection is no longer saturated. It only takes effect
	// when the estimator is configured with a non-nil minWindowSize.
	shrinkFactor = 0.5
)

// shrinkConsecutiveSamples is the number of consecutive measurement cycles
// that must show an idle/unsaturated connection before the window is
// reduced. A value of one halves the window on every idle measurement
// cycle, while a busy cycle still resets the counter to avoid flapping when
// a bulk transfer briefly pauses. It is a package variable so tests can tune
// it.
var shrinkConsecutiveSamples uint32 = 1

// shrinkCheckInterval is how often the idle watchdog evaluates whether the
// window can be reduced when no DATA frames (and therefore no BDP pings) are
// arriving. At the default interval a fully idle connection returns its
// window to the configured floor within 30 seconds, even from the 16MB
// maximum. It is a package variable so tests can shorten it.
var shrinkCheckInterval = 15 * time.Second

// Adding arbitrary data to ping so that its ack can be identified.
// Easter-egg: what does the ping message say?
var bdpPing = &ping{data: [8]byte{2, 4, 16, 16, 9, 14, 7, 7}}

type bdpEstimator struct {
	mu sync.Mutex
	// sentAt is the time when the ping was sent.
	sentAt time.Time
	// bdp is the current bdp estimate.
	bdp uint32
	// sample is the number of bytes received in one measurement cycle.
	sample uint32
	// bwMax is the maximum bandwidth noted so far (bytes/sec).
	bwMax float64
	// bool to keep track of the beginning of a new measurement cycle.
	isSent bool
	// Callback to update the window sizes.
	updateFlowControl func(n uint32)
	// enqueueShrink routes a watchdog-driven window reduction onto the
	// transport reader goroutine. It may be nil when window reduction is
	// disabled; the watchdog is not started in that case.
	enqueueShrink func(n uint32)
	// sampleCount is the number of samples taken so far.
	sampleCount uint64
	// round trip time (seconds)
	rtt float64
	// minWindowSize is the floor to which the flow control windows may be
	// reduced when the connection is no longer saturated. A value of 0
	// disables window reduction and preserves the historical grow-only
	// behavior.
	minWindowSize uint32
	// lowSamples counts consecutive measurement cycles whose sample did not
	// justify keeping the current window size.
	lowSamples uint32
	// stopCh, when non-nil, terminates the idle watchdog goroutine.
	stopCh chan struct{}
	// watchdogDone is closed once the idle watchdog goroutine has exited,
	// so a restart waits for the previous one to fully stop first.
	watchdogDone chan struct{}
	// stopOnce guards closing stopCh.
	stopOnce sync.Once
	// shrinkInterval is the idle watchdog evaluation period for this
	// estimator. Captured at construction so tests can tune the package
	// default without racing live estimators.
	shrinkInterval time.Duration
}

// startIdleWatchdog launches a background goroutine that periodically forces
// a shrink evaluation while the estimator is enabled for window reduction.
// It is needed because BDP pings are only triggered by incoming DATA frames,
// so a fully idle connection would otherwise never release its peak window.
func (b *bdpEstimator) startIdleWatchdog() {
	if b.minWindowSize == 0 {
		return
	}
	b.shrinkInterval = shrinkCheckInterval
	b.stopCh = make(chan struct{})
	b.watchdogDone = make(chan struct{})
	b.stopOnce = sync.Once{}
	go func() {
		defer close(b.watchdogDone)
		ticker := time.NewTicker(b.shrinkInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				b.evaluateShrink()
			case <-b.stopCh:
				return
			}
		}
	}()
}

// startIdleWatchdogWithInterval is a test-only variant that allows choosing
// the watchdog period without mutating the package-global default, which
// other estimators may be reading concurrently.
func (b *bdpEstimator) startIdleWatchdogWithInterval(d time.Duration) {
	b.shrinkInterval = d
	b.stopCh = make(chan struct{})
	b.watchdogDone = make(chan struct{})
	b.stopOnce = sync.Once{}
	go func() {
		defer close(b.watchdogDone)
		ticker := time.NewTicker(d)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				b.evaluateShrink()
			case <-b.stopCh:
				return
			}
		}
	}()
}

// stopIdleWatchdog terminates the idle watchdog if it was started.
func (b *bdpEstimator) stopIdleWatchdog() {
	if b.stopCh == nil {
		return
	}
	b.stopOnce.Do(func() { close(b.stopCh) })
	if b.watchdogDone != nil {
		<-b.watchdogDone
	}
}

// timesnap registers the time bdp ping was sent out so that
// network rtt can be calculated when its ack is received.
// It is called (by controller) when the bdpPing is
// being written on the wire.
func (b *bdpEstimator) timesnap(d [8]byte) {
	if bdpPing.data != d {
		return
	}
	b.mu.Lock()
	b.sentAt = time.Now()
	b.mu.Unlock()
}

// add adds bytes to the current sample for calculating bdp.
// It returns true only if a ping must be sent. This can be used
// by the caller (handleData) to make decision about batching
// a window update with it.
func (b *bdpEstimator) add(n uint32) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.bdp == bdpLimit {
		return false
	}
	if !b.isSent {
		b.isSent = true
		b.sample = n
		b.sentAt = time.Time{}
		b.sampleCount++
		return true
	}
	b.sample += n
	return false
}

// calculate is called when an ack for a bdp ping is received.
// Here we calculate the current bdp and bandwidth sample and
// decide if the flow control windows should go up.
func (b *bdpEstimator) calculate(d [8]byte) {
	// Check if the ping acked for was the bdp ping.
	if bdpPing.data != d {
		return
	}
	b.mu.Lock()
	rttSample := time.Since(b.sentAt).Seconds()
	if b.sampleCount < 10 {
		// Bootstrap rtt with an average of first 10 rtt samples.
		b.rtt += (rttSample - b.rtt) / float64(b.sampleCount)
	} else {
		// Heed to the recent past more.
		b.rtt += (rttSample - b.rtt) * float64(alpha)
	}
	b.isSent = false
	// The number of bytes accumulated so far in the sample is smaller
	// than or equal to 1.5 times the real BDP on a saturated connection.
	bwCurrent := float64(b.sample) / (b.rtt * float64(1.5))
	if bwCurrent > b.bwMax {
		b.bwMax = bwCurrent
	}
	// If the current sample (which is smaller than or equal to the 1.5 times the real BDP) is
	// greater than or equal to 2/3rd our perceived bdp AND this is the maximum bandwidth seen so far, we
	// should update our perception of the network BDP.
	if float64(b.sample) >= beta*float64(b.bdp) && bwCurrent == b.bwMax && b.bdp != bdpLimit {
		sampleFloat := float64(b.sample)
		b.bdp = uint32(gamma * sampleFloat)
		if b.bdp > bdpLimit {
			b.bdp = bdpLimit
		}
		b.lowSamples = 0
		bdp := b.bdp
		b.mu.Unlock()
		b.updateFlowControl(bdp)
		return
	}
	if newBDP, ok := b.maybeShrinkLocked(); ok {
		b.bdp = newBDP
		bdp := b.bdp
		b.mu.Unlock()
		b.updateFlowControl(bdp)
		return
	}
	b.mu.Unlock()
}

// maybeShrinkLocked decides whether the flow control window can be reduced
// after a measurement cycle that did not justify a growth. Window reduction
// is only enabled when minWindowSize is set, and the window is only reduced
// once several consecutive cycles indicate that the connection is no longer
// saturated. Callers must hold b.mu.
func (b *bdpEstimator) maybeShrinkLocked() (uint32, bool) {
	if b.minWindowSize == 0 || b.bdp <= b.minWindowSize {
		return 0, false
	}
	// A cycle carrying at least beta of the current estimate still exercises
	// a meaningful part of the window; keep waiting instead of shrinking.
	if float64(b.sample) >= beta*float64(b.bdp) {
		b.lowSamples = 0
		return 0, false
	}
	b.lowSamples++
	if b.lowSamples < shrinkConsecutiveSamples {
		return 0, false
	}
	b.lowSamples = 0
	newBDP := uint32(float64(b.bdp) * shrinkFactor)
	// Snap to the floor when halving lands within one byte of it, since
	// repeated halving cannot reach every integer (e.g. 65536 -> 32768).
	if newBDP <= b.minWindowSize+1 {
		newBDP = b.minWindowSize
	}
	if newBDP >= b.bdp {
		return 0, false
	}
	return newBDP, true
}

// evaluateShrink is invoked periodically by the idle watchdog. When no
// measurement cycle is in flight (no outstanding BDP ping) and the window is
// above the configured floor, it returns the window straight to the floor.
// An in-flight cycle is left alone so that active traffic is measured
// instead of being penalized. At the production 15s interval a fully idle
// connection recovers within 30 seconds even from the 16MB maximum window.
func (b *bdpEstimator) evaluateShrink() {
	b.mu.Lock()
	if b.minWindowSize == 0 || b.bdp <= b.minWindowSize || b.isSent {
		b.mu.Unlock()
		return
	}
	// A watchdog tick with no in-flight measurement means no DATA frames are
	// flowing at all. There is no ambiguity about saturation, so return the
	// whole window to the configured floor immediately rather than waiting
	// through several halving steps. This keeps the peak-to-floor recovery
	// within the required 30 seconds even at the 16MB maximum window.
	b.bdp = b.minWindowSize
	b.lowSamples = 0
	bdp := b.bdp
	b.mu.Unlock()
	b.enqueueShrink(bdp)
}
