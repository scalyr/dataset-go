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
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
)

func serialisedLen(t *testing.T, info *add_events.SessionInfo) int {
	t.Helper()
	ser, err := json.Marshal(*info)
	require.NoError(t, err)
	return len(ser)
}

func smallEventBundle() *add_events.EventBundle {
	return &add_events.EventBundle{Event: &add_events.Event{
		Thread: "T", Sev: 3, Ts: "0", Attrs: map[string]interface{}{"message": "m"},
	}}
}

// The session info is built from the groupBy values, which senders control.
// It is never trimmed with the events, so one value larger than the buffer
// used to make every event of the session fail to fit.
func TestSetSessionInfoTrimsOversizedValue(t *testing.T) {
	huge := strings.Repeat("x", LimitBufferSize+10)
	info := add_events.SessionInfo{"v": huge, add_events.AttrServerHost: "host", add_events.AttrLogFile: "/var/log/a"}
	buf, err := NewBuffer("session", "token", &info)
	require.NoError(t, err)

	assert.True(t, buf.SessionInfoTrimmed())
	trimmed := buf.SessionInfo()
	require.NotNil(t, trimmed)
	assert.LessOrEqual(t, serialisedLen(t, trimmed), MaxSessionInfoSize)
	assert.Equal(t, serialisedLen(t, trimmed), int(buf.BufferLengths()), "the buffer must count what it sends")
	// the small values are kept as they are, the large one is cut
	assert.Equal(t, "host", (*trimmed)[add_events.AttrServerHost])
	assert.Equal(t, "/var/log/a", (*trimmed)[add_events.AttrLogFile])
	v, ok := (*trimmed)["v"].(string)
	require.True(t, ok)
	assert.True(t, strings.HasPrefix(huge, v))
	assert.Greater(t, len(v), MaxSessionInfoSize/2, "the cut value keeps most of the budget")
	// the caller's map is not modified
	assert.Equal(t, huge, info["v"])

	// events fit now, and the payload is within the API limit
	status, err := buf.AddBundle(smallEventBundle())
	require.NoError(t, err)
	assert.Equal(t, Added, status)
	payload, err := buf.Payload()
	require.NoError(t, err)
	assert.Less(t, len(payload), LimitBufferSize)
	parsed := add_events.AddEventsRequest{}
	require.NoError(t, json.Unmarshal(payload, &parsed))
	require.NotNil(t, parsed.SessionInfo)
	assert.Equal(t, v, (*parsed.SessionInfo)["v"])
}

func TestSetSessionInfoKeepsSmallSessionInfo(t *testing.T) {
	info := add_events.SessionInfo{"v": "value", add_events.AttrServerHost: "host"}
	buf, err := NewBuffer("session", "token", &info)
	require.NoError(t, err)
	assert.False(t, buf.SessionInfoTrimmed())
	assert.Same(t, &info, buf.SessionInfo())

	buf, err = NewBuffer("session", "token", nil)
	require.NoError(t, err)
	assert.False(t, buf.SessionInfoTrimmed())
	assert.Nil(t, buf.SessionInfo())
	assert.Equal(t, int32(0), buf.BufferLengths())
}

func TestSetSessionInfoAtTheLimit(t *testing.T) {
	// {"v":"..."} is the value plus 8 bytes
	for name, tc := range map[string]struct {
		valueLen int
		trimmed  bool
	}{
		"one below": {MaxSessionInfoSize - 9, false},
		"at":        {MaxSessionInfoSize - 8, false},
		"one above": {MaxSessionInfoSize - 7, true},
	} {
		t.Run(name, func(t *testing.T) {
			info := add_events.SessionInfo{"v": strings.Repeat("x", tc.valueLen)}
			buf, err := NewBuffer("session", "token", &info)
			require.NoError(t, err)
			assert.Equal(t, tc.trimmed, buf.SessionInfoTrimmed())
			assert.LessOrEqual(t, int(buf.BufferLengths()), MaxSessionInfoSize)
		})
	}
}

func TestSetSessionInfoTrimsUnusualValues(t *testing.T) {
	over := MaxSessionInfoSize + 1
	for name, value := range map[string]interface{}{
		// every byte is escaped to six bytes, so the raw length understates
		// the size
		"control characters": strings.Repeat("\x01", over/6+1),
		"html characters":    strings.Repeat("<", over/6+1),
		"multi-byte":         strings.Repeat("č", over/2+1),
		"invalid utf-8":      strings.Repeat("\xff", over/3+1),
	} {
		t.Run(name, func(t *testing.T) {
			info := add_events.SessionInfo{"v": value, add_events.AttrServerHost: "host"}
			buf, err := NewBuffer("session", "token", &info)
			require.NoError(t, err)
			assert.True(t, buf.SessionInfoTrimmed())
			assert.LessOrEqual(t, serialisedLen(t, buf.SessionInfo()), MaxSessionInfoSize)
			assert.Equal(t, "host", (*buf.SessionInfo())[add_events.AttrServerHost])
			if s, ok := value.(string); ok && utf8.ValidString(s) {
				assert.True(t, utf8.ValidString((*buf.SessionInfo())["v"].(string)), "a cut must not split a character")
			}
		})
	}
}

// A purged and reopened session gets the same session id and trims its session
// info again, so the trim must not depend on map iteration order: with values
// of the same length, which ones are kept, cut and left out used to be random.
func TestSetSessionInfoTrimIsDeterministicForEqualLengths(t *testing.T) {
	third := strings.Repeat("x", MaxSessionInfoSize/3)
	info := add_events.SessionInfo{
		"d": third, "b": third, "a": third, "c": third,
		add_events.AttrServerHost: "host",
	}
	// compare the length of each kept value, so a failure does not print
	// megabytes; every value is a prefix of "x"s, so the length is the value
	lengths := func(info add_events.SessionInfo) map[string]int {
		out := make(map[string]int, len(info))
		for k, v := range info {
			out[k] = len(v.(string))
		}
		return out
	}
	expected := map[string]int{add_events.AttrServerHost: len("host"), "a": len(third), "b": len(third)}
	for i := 0; i < 20; i++ {
		buf, err := NewBuffer("session", "token", &info)
		require.NoError(t, err)
		require.True(t, buf.SessionInfoTrimmed())
		got := lengths(*buf.SessionInfo())
		// keys of equal length are taken in key order: a and b fit, c is
		// cut, d is left out
		c, ok := got["c"]
		require.True(t, ok, "run %d: c must be the cut value, got %v", i, got)
		require.Less(t, c, len(third))
		delete(got, "c")
		require.Equal(t, expected, got, "run %d", i)
		require.LessOrEqual(t, serialisedLen(t, buf.SessionInfo()), MaxSessionInfoSize)
	}
}

// Only strings can be cut. A larger value of another type is left out.
func TestSetSessionInfoLeavesOutOversizedNonStringValue(t *testing.T) {
	list := make([]string, MaxSessionInfoSize/4)
	for i := range list {
		list[i] = "ab"
	}
	info := add_events.SessionInfo{"list": list, add_events.AttrServerHost: "host"}
	buf, err := NewBuffer("session", "token", &info)
	require.NoError(t, err)
	assert.True(t, buf.SessionInfoTrimmed())
	assert.Equal(t, add_events.SessionInfo{add_events.AttrServerHost: "host"}, *buf.SessionInfo())
}

// The next buffer of a session takes the session info of the previous one, so
// the session info is trimmed once per session start, not once per buffer.
func TestNewEmptyKeepsTrimmedSessionInfo(t *testing.T) {
	info := add_events.SessionInfo{"v": strings.Repeat("x", LimitBufferSize)}
	buf, err := NewBuffer("session", "token", &info)
	require.NoError(t, err)
	require.True(t, buf.SessionInfoTrimmed())

	next, err := buf.NewEmpty()
	require.NoError(t, err)
	assert.Same(t, buf.SessionInfo(), next.SessionInfo())
	assert.False(t, next.SessionInfoTrimmed())
}

// The error used to blame the Thread or Log even when the session info took
// the space.
func TestEventWithoutRoomNamesTheSessionInfo(t *testing.T) {
	buf := createEmptyBuffer()
	require.NotNil(t, buf)
	buf.lenSessionInfo = LimitBufferSize - 10

	_, err := buf.AddBundle(smallEventBundle())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "session info")
	assert.NotContains(t, err.Error(), "Thread or Log is too large")
}
