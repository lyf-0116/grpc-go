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

func (s) TestMemoryLimiter_NilDisabled(t *testing.T) {
	var l *memoryLimiter
	if !l.acquire(1024) {
		t.Fatalf("nil limiter should allow acquire")
	}
	l.release(1024)
	if got := l.inFlightBytes(); got != 0 {
		t.Fatalf("nil limiter in-flight = %d, want 0", got)
	}
}

func (s) TestMemoryLimiter_AcquireRelease(t *testing.T) {
	l := newMemoryLimiter(1000, 0)
	if !l.acquire(600) {
		t.Fatalf("first acquire should succeed")
	}
	if got := l.inFlightBytes(); got != 600 {
		t.Fatalf("in-flight = %d, want 600", got)
	}
	if !l.acquire(400) {
		t.Fatalf("acquire up to the limit should succeed")
	}

	acquired := make(chan struct{})
	go func() {
		if l.acquire(1) {
			close(acquired)
		}
	}()
	select {
	case <-acquired:
		t.Fatalf("acquire over the limit should block")
	case <-time.After(50 * time.Millisecond):
	}

	l.release(400)
	select {
	case <-acquired:
	case <-time.After(time.Second):
		t.Fatalf("blocked acquire did not resume after release")
	}
	if got := l.inFlightBytes(); got != 601 {
		t.Fatalf("in-flight = %d, want 601", got)
	}
}

func (s) TestMemoryLimiter_Timeout(t *testing.T) {
	l := newMemoryLimiter(100, 50*time.Millisecond)
	if !l.acquire(100) {
		t.Fatalf("acquire up to the limit should succeed")
	}
	start := time.Now()
	if l.acquire(1) {
		t.Fatalf("acquire over the limit should fail after the timeout")
	}
	if elapsed := time.Since(start); elapsed < 40*time.Millisecond {
		t.Fatalf("returned after %v, want ~50ms", elapsed)
	}
}

func (s) TestMemoryLimiter_ReleaseUnderflow(t *testing.T) {
	l := newMemoryLimiter(100, 0)
	if !l.acquire(10) {
		t.Fatalf("acquire should succeed")
	}
	l.release(50) // more than acquired must not underflow
	if got := l.inFlightBytes(); got != 0 {
		t.Fatalf("in-flight = %d, want 0 after over-release", got)
	}
	if !l.acquire(100) {
		t.Fatalf("limiter should be fully available after over-release")
	}
}
