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

import "testing"

func (s) TestInFlow_OnReadThresholdDefault(t *testing.T) {
	f := &inFlow{limit: 4096}
	if err := f.onData(4096); err != nil {
		t.Fatalf("onData: %v", err)
	}
	// Below limit/4 (1024): no update yet.
	if w := f.onRead(1023); w != 0 {
		t.Fatalf("onRead below threshold returned %d, want 0", w)
	}
	if w := f.onRead(1); w != 1024 {
		t.Fatalf("onRead at threshold returned %d, want 1024", w)
	}
}

func (s) TestInFlow_OnReadThresholdCapped(t *testing.T) {
	f := &inFlow{limit: 4096, minWindowUpdate: 256}
	if err := f.onData(4096); err != nil {
		t.Fatalf("onData: %v", err)
	}
	// With the cap, the threshold is min(1024, 256) = 256.
	if w := f.onRead(255); w != 0 {
		t.Fatalf("onRead below capped threshold returned %d, want 0", w)
	}
	if w := f.onRead(1); w != 256 {
		t.Fatalf("onRead at capped threshold returned %d, want 256", w)
	}
}

func (s) TestInFlow_UpdateLimitShrink(t *testing.T) {
	f := &inFlow{limit: 1 << 20}
	f.updateLimit(65535)
	if f.limit != 65535 {
		t.Fatalf("limit after shrink = %d, want 65535", f.limit)
	}
	f.updateLimit(1 << 19)
	if f.limit != 1<<19 {
		t.Fatalf("limit after regrow = %d, want %d", f.limit, 1<<19)
	}
}

func (s) TestTrInFlow_UpdateLimit(t *testing.T) {
	f := &trInFlow{limit: 65535, minWindowSize: 65535}
	// Growth advertises a positive delta.
	if d := f.updateLimit(1 << 20); d != 1<<20-65535 {
		t.Fatalf("growth delta = %d, want %d", d, 1<<20-65535)
	}
	// Shrinking advertises no delta (HTTP/2 windows cannot be reclaimed on
	// the wire), but the effective limit must move down.
	if d := f.updateLimit(65535); d != 0 {
		t.Fatalf("shrink delta = %d, want 0", d)
	}
	if f.limit != 65535 {
		t.Fatalf("limit after shrink = %d, want 65535", f.limit)
	}
	// The floor is respected.
	f.updateLimit(1)
	if f.limit != 65535 {
		t.Fatalf("limit clamped below floor = %d, want 65535", f.limit)
	}
}

func (s) TestTrInFlow_NewLimitGrowthOnlyByDefault(t *testing.T) {
	f := &trInFlow{limit: 65535}
	d := f.newLimit(1 << 20)
	if d != 1<<20-65535 {
		t.Fatalf("newLimit delta = %d, want %d", d, 1<<20-65535)
	}
	if f.getSize() != 1<<20 {
		t.Fatalf("effective window = %d, want %d", f.getSize(), 1<<20)
	}
}
