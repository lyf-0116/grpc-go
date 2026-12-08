/*
 *
 * Copyright 2026 gRPC authors.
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
	"sync/atomic"
	"time"
)

// memoryLimiter bounds the payload bytes that a single connection is allowed
// to buffer for streams whose application is not reading fast enough. It is
// an opt-in backpressure mechanism: a zero limit disables it entirely and
// preserves the historical behavior of reading frames as soon as they arrive.
//
// The accounting is based on DATA frame payload bytes. Bytes are reserved
// before a frame is dispatched to a stream and released once the application
// consumes them (via onRead) or the stream is closed. While the limit is
// exceeded, the connection reader stops pulling frames from the socket, which
// applies TCP/HTTP2 backpressure to the sender instead of growing the process
// heap without bounds.
type memoryLimiter struct {
	// limit is the maximum number of buffered payload bytes. Immutable.
	limit uint64
	// inFlight is the number of payload bytes currently buffered across all
	// streams of the connection.
	inFlight atomic.Uint64
	// waitTimeout is how long the reader may stay blocked before the
	// connection is closed. Zero means wait indefinitely.
	waitTimeout time.Duration

	mu     sync.Mutex
	signal chan struct{}
}

func newMemoryLimiter(limit uint32, waitTimeout time.Duration) *memoryLimiter {
	if limit == 0 {
		return nil
	}
	return &memoryLimiter{
		limit:       uint64(limit),
		waitTimeout: waitTimeout,
		signal:      make(chan struct{}),
	}
}

// acquire blocks until room is available for n payload bytes, then reserves
// it. It returns false if the wait exceeds the configured timeout. A nil or
// zero-size acquire always succeeds.
func (l *memoryLimiter) acquire(n uint32) bool {
	if l == nil || n == 0 {
		return true
	}
	need := uint64(n)
	var timer *time.Timer
	if l.waitTimeout > 0 {
		timer = time.NewTimer(l.waitTimeout)
		defer timer.Stop()
	}
	for {
		if l.inFlight.Load()+need <= l.limit {
			l.inFlight.Add(need)
			return true
		}
		ch := l.waitChan()
		if timer != nil {
			select {
			case <-ch:
			case <-timer.C:
				return false
			}
		} else {
			<-ch
		}
	}
}

// release returns n previously acquired payload bytes and wakes a blocked
// reader. A nil limiter is a no-op.
func (l *memoryLimiter) release(n uint32) {
	if l == nil || n == 0 {
		return
	}
	for {
		cur := l.inFlight.Load()
		if cur == 0 {
			return
		}
		dec := uint64(n)
		if dec > cur {
			dec = cur
		}
		if l.inFlight.CompareAndSwap(cur, cur-dec) {
			break
		}
	}
	l.wake()
}

// inFlightBytes reports the currently buffered payload bytes. It is intended
// for metrics and tests.
func (l *memoryLimiter) inFlightBytes() uint64 {
	if l == nil {
		return 0
	}
	return l.inFlight.Load()
}

// configured reports whether the limiter is enforcing a limit.
func (l *memoryLimiter) configured() bool {
	return l != nil
}

// waitChan returns a channel that is closed by the next wake. Replacing the
// channel under the mutex ensures that releases between waits do not get lost
// and that no goroutine is leaked.
func (l *memoryLimiter) waitChan() <-chan struct{} {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.signal
}

func (l *memoryLimiter) wake() {
	l.mu.Lock()
	close(l.signal)
	l.signal = make(chan struct{})
	l.mu.Unlock()
}
