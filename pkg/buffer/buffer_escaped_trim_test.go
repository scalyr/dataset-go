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
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
)

// escapedOversizedAttrs are attributes whose JSON encoding is several times
// longer than their raw bytes. Each one alone exceeds LimitBufferSize once
// escaped.
func escapedOversizedAttrs() map[string]map[string]interface{} {
	// the trim cut lands inside the run of escapable characters
	nearCut := strings.Repeat("a", LimitBufferSize-2000) + strings.Repeat("<", 4000) + strings.Repeat("a", 1000)
	return map[string]map[string]interface{}{
		"key of <":                {strings.Repeat("<", 1_200_000): "v"},
		"key of &":                {strings.Repeat("&", 1_200_000): "v"},
		"key of control chars":    {strings.Repeat("\x01", 1_200_000): "v"},
		"key of invalid UTF-8":    {strings.Repeat("\xff", 1_200_000): "v"},
		"key of quotes":           {strings.Repeat(`"`, 3_100_000): "v"},
		"key of backslashes":      {strings.Repeat(`\`, 3_100_000): "v"},
		"message with < near cut": {"message": nearCut},
		"escaped key and message": {strings.Repeat("<", 1000): nearCut},
		"many escaped keys": func() map[string]interface{} {
			attrs := map[string]interface{}{}
			for i := 0; i < 20; i++ {
				attrs[strings.Repeat("<", 100_000)+string(rune('a'+i))] = "v"
			}
			return attrs
		}(),
	}
}

func TestAddBundleTrimsEventsWithEscapedAttributes(t *testing.T) {
	for name, attrs := range escapedOversizedAttrs() {
		t.Run(name, func(t *testing.T) {
			buf := createEmptyBuffer()
			require.NotNil(t, buf)
			bundle := &add_events.EventBundle{
				Thread: &add_events.Thread{Id: "T", Name: "thread"},
				Event:  &add_events.Event{Thread: "T", Sev: 3, Ts: "0", Attrs: attrs},
			}

			status, err := buf.AddBundle(bundle)
			require.NoError(t, err)
			// every input is trimmed once and added, not recursed on or dropped
			require.Equal(t, Added, status)
			assert.Equal(t, int32(1), buf.CountEvents())

			payload, err := buf.Payload()
			require.NoError(t, err)
			assert.True(t, json.Valid(payload))
			assert.Less(t, buf.BufferLengths(), int32(LimitBufferSize))
			// the accounting matches what is serialised: only the request
			// envelope is on top, and the payload stays under the 6 MB API limit
			assert.LessOrEqual(t, len(payload), int(buf.BufferLengths())+200)
			assert.Less(t, len(payload), 6*1024*1024)
		})
	}
}

// When the buffer already holds events, an oversized escaped event is not
// trimmed: it is reported as TooMuch, every time, so the caller publishes the
// buffer and retries on an empty one.
func TestAddBundleOnFullBufferWithEscapedAttributesIsStable(t *testing.T) {
	buf := createEmptyBuffer()
	require.NotNil(t, buf)
	// fill the buffer so that almost nothing remains for the trimmed event
	filler := &add_events.EventBundle{Event: &add_events.Event{
		Thread: "T", Sev: 3, Ts: "0",
		Attrs: map[string]interface{}{"message": strings.Repeat("a", LimitBufferSize-1000)},
	}}
	status, err := buf.AddBundle(filler)
	require.NoError(t, err)
	require.Equal(t, Added, status)

	for i := 0; i < 2; i++ {
		status, err = buf.AddBundle(&add_events.EventBundle{Event: &add_events.Event{
			Thread: "T", Sev: 3, Ts: "0",
			Attrs: map[string]interface{}{strings.Repeat("<", 1_200_000): "v"},
		}})
		require.NoError(t, err)
		assert.Equal(t, TooMuch, status)
	}
	assert.Equal(t, int32(1), buf.CountEvents())
}

// The trimmed event keeps the log of the original event: it reaches the
// payload with the original log id, and the log itself is in the payload.
func TestAddBundleTrimmedEventKeepsItsLog(t *testing.T) {
	buf := createEmptyBuffer()
	require.NotNil(t, buf)
	status, err := buf.AddBundle(&add_events.EventBundle{
		Log: &add_events.Log{Id: "L1", Attrs: map[string]interface{}{"file": "f"}},
		Event: &add_events.Event{
			Sev: 3, Ts: "12345", Log: "L1",
			Attrs: map[string]interface{}{"message": strings.Repeat("<", 1_200_000)},
		},
	})
	require.NoError(t, err)
	require.Equal(t, Added, status)

	payload, err := buf.Payload()
	require.NoError(t, err)
	var req struct {
		Events []struct {
			Ts    string                 `json:"ts"`
			Log   string                 `json:"log"`
			Attrs map[string]interface{} `json:"attrs"`
		} `json:"events"`
		Logs []struct {
			Id string `json:"id"`
		} `json:"logs"`
	}
	require.NoError(t, json.Unmarshal(payload, &req))
	require.Len(t, req.Events, 1)
	assert.Equal(t, "12345", req.Events[0].Ts)
	assert.Equal(t, "L1", req.Events[0].Log)
	assert.Less(t, len(req.Events[0].Attrs["message"].(string)), 1_200_000, "the event was trimmed")
	require.Len(t, req.Logs, 1)
	assert.Equal(t, "L1", req.Logs[0].Id)
}
