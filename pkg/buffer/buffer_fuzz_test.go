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
	"math"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
)

// fuzzPadSizes are the sizes the fuzzer input is repeated up to. Fuzzers favour
// small inputs, and the input that broke trimming was a few MB of escapable
// characters, so the harness builds those from a small seed.
var fuzzPadSizes = [...]int{1_200_000, 3_100_000, LimitBufferSize + 300_000}

// maxPayloadSize is the largest request body the addEvents API accepts.
const maxPayloadSize = 6 * 1024 * 1024

// maxEnvelopeSize bounds the bytes of the request that BufferLengths does not
// count, besides the session id. It is 32-53 bytes today.
const maxEnvelopeSize = 128

// fuzzMaxIteration is far above what one iteration needs, even with -race and
// a 6 MB input: it only separates a slow input from one that never ends.
const fuzzMaxIteration = 30 * time.Second

// repeatTo repeats s until it is size bytes long. An empty s gives "".
func repeatTo(s string, size int) string {
	if s == "" {
		return ""
	}
	return strings.Repeat(s, size/len(s)+1)[:size]
}

// fuzzBundle builds a bundle from the fuzzer input. mode picks the shape of
// the attributes (low two bits) and which optional parts are present, pad
// picks how much a is repeated: for most values not at all.
func fuzzBundle(a, b string, mode, pad uint8) *add_events.EventBundle {
	big := a
	if pad%16 >= 13 {
		big = repeatTo(a, fuzzPadSizes[pad%16-13])
	}

	var value interface{} = b
	switch {
	case mode&64 != 0:
		value = nil
	case mode&128 != 0:
		value = map[string]interface{}{a: []interface{}{b, 1, math.MaxInt64, 1.5}}
	}

	attrs := map[string]interface{}{}
	switch mode % 4 {
	case 0: // oversized or escapable key
		attrs[big] = value
	case 1: // oversized or escapable value
		attrs["message"] = big
		attrs["other"] = value
	case 2: // both
		attrs[big] = big
	default: // an escapable run at the point where the event is cut
		if pad%16 >= 13 {
			attrs["message"] = repeatTo("a", LimitBufferSize-2000) + repeatTo(a, 4000) + repeatTo("a", 1000)
		} else {
			attrs["message"] = a
		}
		attrs[b] = value
	}

	bundle := &add_events.EventBundle{Event: &add_events.Event{
		Thread: a, Sev: int(mode), Ts: b, Log: a, Attrs: attrs,
	}}
	if mode&4 != 0 {
		bundle.Thread = &add_events.Thread{Id: a, Name: b}
	}
	if mode&8 != 0 {
		bundle.Log = &add_events.Log{Id: a, Attrs: map[string]interface{}{a: value}}
	}
	return bundle
}

// FuzzAddBundle adds fuzzer built bundles to a buffer and checks that the
// payload it builds stays within the API limit and is valid JSON. The harness
// repeats the input up to the limit in a few runs (see fuzzBundle).
func FuzzAddBundle(f *testing.F) {
	// Regression seeds are files in testdata/fuzz/FuzzAddBundle, with the sizes
	// of escapedOversizedAttrs. These are the plain shapes.
	f.Add("message", "value", uint8(1), uint8(0), uint8(0))
	f.Add("", "", uint8(0), uint8(0), uint8(0))
	f.Add("T", "thread", uint8(12), uint8(0), uint8(0))
	f.Add("é\xff\x00 ", "\"\\", uint8(0xff), uint8(0), uint8(0))

	f.Fuzz(func(t *testing.T, a, b string, mode, pad, sessionInfoMode uint8) {
		start := time.Now()
		var sessionInfo *add_events.SessionInfo
		if sessionInfoMode%4 != 0 {
			si := add_events.SessionInfo{"serverHost": b}
			if sessionInfoMode%4 >= 2 {
				si[a] = b
			}
			sessionInfo = &si
		}
		buf, err := NewBuffer("session", "token", sessionInfo)
		require.NoError(t, err)

		// a second bundle follows the fuzzed one, so a bundle that was cut or
		// rolled back leaves the buffer in a state that accepts the next one
		bundles := []*add_events.EventBundle{
			fuzzBundle(a, b, mode, pad),
			{Event: &add_events.Event{Ts: "1", Attrs: map[string]interface{}{"message": "next"}}},
		}
		for i, bundle := range bundles {
			status, err := buf.AddBundle(bundle)
			require.LessOrEqual(t, int(status), int(TooMuch))
			if err != nil {
				// rejected input is reported, never silently added
				require.NotEqual(t, Added, status)
			}
			// An event that is too large is trimmed to fit an empty buffer, so
			// the first one is added unless a thread or a log took the room, or
			// the event is rejected with an error. TooMuch without an error
			// would mean that the trimmed event still does not fit.
			if i == 0 && mode&(4|8) == 0 {
				require.False(t, status == TooMuch && err == nil, "an event trimmed for an empty buffer does not fit")
			}
		}

		if !buf.HasEvents() {
			return
		}
		payload, err := buf.Payload()
		require.NoError(t, err)
		// The buffer accounts for the session info, threads, logs and events,
		// and not for the request envelope around them (the keys, the session
		// id and the braces), which adds a fixed number of bytes. A drift
		// between the accounting and the payload shows as more than that.
		require.Less(t, int(buf.BufferLengths()), LimitBufferSize)
		require.LessOrEqual(t, len(payload)-int(buf.BufferLengths()), maxEnvelopeSize+len(buf.Session))
		require.LessOrEqual(t, len(payload), maxPayloadSize)
		require.True(t, json.Valid(payload), "payload is not valid JSON")
		require.Less(t, time.Since(start), fuzzMaxIteration)
	})
}
