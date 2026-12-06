/*
 * Copyright 2026 SentinelOne, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package buffer

import (
	"math"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
)

// asInt converts a test size to int. On a 32-bit target, int cannot hold a
// size beyond math.MaxInt32, so such a size cannot occur and the test skips.
func asInt(t *testing.T, v uint64) int {
	t.Helper()
	if strconv.IntSize < 64 && v > math.MaxInt32 {
		t.Skip("int is 32 bits wide here")
	}
	return int(v)
}

// Sizes beyond math.MaxInt32 used to wrap when converted to int32: 4 GiB + 5
// became 5, so the check passed. Allocating gigabytes in a test is not
// practical, so these drive the size bookkeeping directly.
func TestFitsInBufferDoesNotWrap(t *testing.T) {
	cases := []struct {
		name string
		used uint64
		n    uint64
		fits bool
	}{
		{"empty buffer, small data", 0, 10, true},
		{"just below the limit", 0, LimitBufferSize - 2, true},
		{"at the limit", 0, LimitBufferSize - 1, false},
		{"over the limit", 0, LimitBufferSize, false},
		{"MaxInt32", 0, math.MaxInt32, false},
		{"MaxInt32 + 1, wraps to negative", 0, math.MaxInt32 + 1, false},
		{"4 GiB + 5, wraps to 5", 0, 1<<32 + 5, false},
		{"full buffer", LimitBufferSize - 1, 1, false},
		{"used beyond MaxInt32", 1<<32 + 5, 1, false},
		{"used and data, total just below the limit", LimitBufferSize - 12, 10, true},
		{"used and data, total at the limit", LimitBufferSize - 11, 10, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.fits, fitsInBuffer(asInt(t, tc.used), asInt(t, tc.n)))
		})
	}
}

// Session info is built from the groupBy values, which senders control.
func TestHugeSessionInfoLengthRejectsEvents(t *testing.T) {
	buf := createEmptyBuffer()
	require.NotNil(t, buf)
	buf.lenSessionInfo = asInt(t, 1<<32+5)

	assert.Equal(t, int32(math.MaxInt32), buf.BufferLengths())
	status, err := buf.AddBundle(&add_events.EventBundle{Event: &add_events.Event{
		Thread: "T", Sev: 3, Ts: "0", Attrs: map[string]interface{}{"message": "m"},
	}})
	// There is no room even for a trimmed event. addEvent reports TooMuch with
	// an error, and AddBundle turns every error into Skipped. Pin the exact
	// status so that a change to how this case is reported shows up here.
	require.Error(t, err)
	assert.Equal(t, Skipped, status)
	assert.Equal(t, int32(0), buf.CountEvents())
}

// A huge session info must also stop a new thread or log from being added, and
// leave nothing of the bundle behind.
func TestHugeSessionInfoRejectsThreadAndLog(t *testing.T) {
	event := &add_events.Event{Thread: "t", Log: "l", Sev: 3, Ts: "0", Attrs: map[string]interface{}{"message": "m"}}
	cases := []struct {
		name   string
		bundle *add_events.EventBundle
	}{
		{"thread and log", &add_events.EventBundle{
			Thread: &add_events.Thread{Id: "t", Name: "T"},
			Log:    &add_events.Log{Id: "l", Attrs: map[string]interface{}{"a": "b"}},
			Event:  event,
		}},
		{"log only", &add_events.EventBundle{
			Log:   &add_events.Log{Id: "l", Attrs: map[string]interface{}{"a": "b"}},
			Event: event,
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			buf := createEmptyBuffer()
			require.NotNil(t, buf)
			buf.lenSessionInfo = asInt(t, 1<<32+5)

			status, err := buf.AddBundle(tc.bundle)
			require.NoError(t, err)
			assert.Equal(t, TooMuch, status)
			assert.Empty(t, buf.threads)
			assert.Empty(t, buf.logs)
			assert.Equal(t, int32(0), buf.lenThreads)
			assert.Equal(t, int32(0), buf.lenLogs)
			assert.Equal(t, int32(0), buf.CountEvents())
		})
	}
}
