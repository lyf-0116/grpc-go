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

package experimental

import (
	"google.golang.org/grpc"
	"google.golang.org/grpc/internal"
)

// AdaptiveFlowControlOptions configures adaptive HTTP/2 flow control for a
// connection. Every field is optional; zero values disable the corresponding
// behavior and leave the historical defaults untouched, so existing
// deployments that set their own initial window or a static window size keep
// working unchanged.
//
// Adaptive flow control addresses three problems that appear when bulk
// transfers and small request/response streams share one HTTP/2 connection
// with a slow peer:
//
//   - Dynamic windows normally only grow. When MinFlowControlWindowSize is
//     set, the BDP estimator is allowed to shrink the window back towards
//     that floor once the traffic subsides, so the connection releases the
//     memory it reserved at peak.
//   - Window updates are historically batched until a quarter of a (possibly
//     very large) window is consumed, which can stall a small stream behind
//     a bulk transfer. MinWindowUpdate caps that batching threshold so small
//     streams get replenished promptly.
//   - MaxBufferedConnectionBytes bounds the payload buffered for streams
//     whose application is not reading. When the bound is reached, the
//     transport stops reading from the socket and applies backpressure
//     instead of growing process memory without limits.
type AdaptiveFlowControlOptions struct {
	// MinFlowControlWindowSize is the floor in bytes to which dynamic flow
	// control windows shrink after the traffic subsides. It must be at least
	// 64KiB (the HTTP/2 default window) to take effect. Zero disables window
	// shrinking and keeps the grow-only behavior.
	MinFlowControlWindowSize uint32
	// MinWindowUpdate caps, in bytes, how much consumed data is held back
	// before a stream-level window update is sent. The effective threshold is
	// min(window limit/4, MinWindowUpdate). Zero keeps the historical
	// limit/4 threshold.
	MinWindowUpdate uint32
	// MaxBufferedConnectionBytes bounds the DATA payload bytes buffered per
	// connection for slow streams. Zero disables the bound.
	MaxBufferedConnectionBytes uint32
}

// WithAdaptiveFlowControl returns a [grpc.DialOption] that enables adaptive
// flow control with the provided options. It does not change any default
// window size; explicitly configured initial or static window sizes are
// respected.
func WithAdaptiveFlowControl(opts AdaptiveFlowControlOptions) grpc.DialOption {
	return internal.WithAdaptiveFlowControl.(func(uint32, uint32, uint32) grpc.DialOption)(
		opts.MinFlowControlWindowSize, opts.MinWindowUpdate, opts.MaxBufferedConnectionBytes)
}

// AdaptiveFlowControl returns a [grpc.ServerOption] that enables adaptive
// flow control with the provided options. It does not change any default
// window size; explicitly configured initial or static window sizes are
// respected.
func AdaptiveFlowControl(opts AdaptiveFlowControlOptions) grpc.ServerOption {
	return internal.AdaptiveFlowControl.(func(uint32, uint32, uint32) grpc.ServerOption)(
		opts.MinFlowControlWindowSize, opts.MinWindowUpdate, opts.MaxBufferedConnectionBytes)
}
