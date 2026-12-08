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
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/mem"
)

// getServerTransport pulls the single http2Server out of the test server.
func getServerTransport(t *testing.T, server *server) *http2Server {
	t.Helper()
	waitWhileTrue(t, func() (bool, error) {
		server.mu.Lock()
		defer server.mu.Unlock()
		return len(server.conns) == 0, fmt.Errorf("waiting for server transport")
	})
	server.mu.Lock()
	defer server.mu.Unlock()
	for tr := range server.conns {
		return tr.(*http2Server)
	}
	return nil
}

// TestAdaptiveFlowControl_MemoryLimiterBackpressure verifies that a slow
// client stops pulling frames once the per-connection buffered-data cap is
// reached, and resumes after the application drains the stream.
func (s) TestAdaptiveFlowControl_MemoryLimiterBackpressure(t *testing.T) {
	const capBytes = uint32(256 * 1024)
	co := ConnectOptions{
		BufferPool:                 mem.DefaultBufferPool(),
		AdaptiveWindowSize:         true,
		MaxBufferedConnectionBytes: capBytes,
	}
	sc := &ServerConfig{
		BufferPool:                 mem.DefaultBufferPool(),
		AdaptiveWindowSize:         true,
		MaxBufferedConnectionBytes: capBytes,
	}
	server, client, cancel := setUpWithOptions(t, 0, sc, notifyCall, co)
	defer cancel()
	defer server.stop()
	defer client.Close(fmt.Errorf("closed manually by test"))

	st := getServerTransport(t, server)
	if st.memLimiter == nil {
		t.Fatalf("server-side memory limiter not configured")
	}
	if client.memLimiter == nil {
		t.Fatalf("client-side memory limiter not configured")
	}

	notifyChan := make(chan struct{})
	server.mu.Lock()
	server.h.notify = notifyChan
	server.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), defaultTestTimeout)
	defer cancel()
	cstream, err := client.NewStream(ctx, &CallHdr{}, nil)
	if err != nil {
		t.Fatalf("NewStream: %v", err)
	}
	<-notifyChan

	var sstream *ServerStream
	st.mu.Lock()
	for _, v := range st.activeStreams {
		if v.id == cstream.id {
			sstream = v
		}
	}
	st.mu.Unlock()
	if sstream == nil {
		t.Fatalf("server stream not found")
	}

	// Write more than the cap without the client reading. The data lands in
	// the stream's receive buffer and is charged to the memory limiter.
	payload := make([]byte, capBytes*2)
	if err := sstream.Write([]byte{}, newBufferSlice(payload), &WriteOptions{}); err != nil {
		t.Fatalf("server Write: %v", err)
	}

	// The buffered bytes must never exceed the cap: the reader blocks on the
	// limiter instead of growing the buffer without bounds.
	waitWhileTrue(t, func() (bool, error) {
		return client.memLimiter.inFlightBytes() == 0, nil
	})
	if got := client.memLimiter.inFlightBytes(); got > uint64(capBytes) {
		t.Fatalf("buffered bytes = %d, exceeds cap %d", got, capBytes)
	}

	// Draining the stream through reads releases the reservations and lets
	// the blocked reader continue.
	buf := make([]byte, len(payload))
	if _, err := cstream.readTo(buf); err != nil {
		t.Fatalf("readTo: %v", err)
	}
	waitWhileTrue(t, func() (bool, error) {
		return client.memLimiter.inFlightBytes() != 0, nil
	})
}

// TestAdaptiveFlowControl_WindowShrink verifies that the BDP estimator drives
// the advertised windows back down to the configured floor after the traffic
// stops, via the idle watchdog.
func (s) TestAdaptiveFlowControl_WindowShrink(t *testing.T) {
	const minWindow = uint32(65535)
	co := ConnectOptions{
		BufferPool:               mem.DefaultBufferPool(),
		AdaptiveWindowSize:       true,
		MinFlowControlWindowSize: minWindow,
	}
	sc := &ServerConfig{
		BufferPool:               mem.DefaultBufferPool(),
		AdaptiveWindowSize:       true,
		MinFlowControlWindowSize: minWindow,
	}
	server, client, cancel := setUpWithOptions(t, 0, sc, normal, co)
	defer cancel()
	defer server.stop()
	defer client.Close(fmt.Errorf("closed manually by test"))

	if client.bdpEst == nil || client.minWindowSize != minWindow {
		t.Fatalf("client adaptive estimator not configured: %+v", client)
	}
	st := getServerTransport(t, server)
	if st.bdpEst == nil || st.minWindowSize != minWindow {
		t.Fatalf("server adaptive estimator not configured")
	}
	// Replace the production watchdog with a fast test-only one. Stop the
	// original goroutine first so the two never run concurrently.
	client.bdpEst.stopIdleWatchdog()
	client.bdpEst.startIdleWatchdogWithInterval(20 * time.Millisecond)

	// Simulate a window that grew under peak load, routing the change through
	// the control buffer like a real BDP update so all window state stays on
	// the reader goroutine.
	client.controlBuf.put(&adaptiveWindowShrink{size: 1 << 20})

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if atomic.LoadInt32(&client.initialWindowSize) == int32(minWindow) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if got := atomic.LoadInt32(&client.initialWindowSize); got != int32(minWindow) {
		t.Fatalf("client window after idle = %d, want floor %d", got, minWindow)
	}
}

// TestAdaptiveFlowControl_DefaultsUnchanged verifies that without the option
// the transport keeps the historical grow-only estimator and no limiter.
func (s) TestAdaptiveFlowControl_DefaultsUnchanged(t *testing.T) {
	co := ConnectOptions{BufferPool: mem.DefaultBufferPool()}
	sc := &ServerConfig{BufferPool: mem.DefaultBufferPool()}
	server, client, cancel := setUpWithOptions(t, 0, sc, normal, co)
	defer cancel()
	defer server.stop()
	defer client.Close(fmt.Errorf("closed manually by test"))

	if client.memLimiter != nil {
		t.Fatalf("memory limiter should be disabled by default")
	}
	if client.bdpEst == nil || client.bdpEst.minWindowSize != 0 {
		t.Fatalf("window shrinking should be disabled by default")
	}
	st := getServerTransport(t, server)
	if st.memLimiter != nil || st.bdpEst.minWindowSize != 0 {
		t.Fatalf("server adaptive features should be disabled by default")
	}
}
