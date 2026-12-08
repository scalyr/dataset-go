/*
 * Copyright 2023 SentinelOne, Inc.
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

package add_events

import (
	"encoding/json"
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTrimAttrsKeepEverything(t *testing.T) {
	attrs := map[string]interface{}{
		"foo": "aaaaaa",
		"bar": "bbbb",
		"baz": "cc",
	}

	assert.Equal(t, attrs, TrimAttrs(attrs, 10000))
}

func TestTrimAttrsTrimLongest(t *testing.T) {
	attrs := map[string]interface{}{
		"foo": "aaaaaa",
		"bar": "bbbb",
		"baz": "cc",
	}

	expected := map[string]interface{}{
		"foo": "aaaa",
		"bar": "bbbb",
		"baz": "cc",
	}

	assert.Equal(t, expected, TrimAttrs(attrs, 44))
}

func TestTrimAttrsSkipLongest(t *testing.T) {
	attrs := map[string]interface{}{
		"foo": "aaaaaa",
		"bar": "bbbb",
		"baz": "cc",
	}

	expected := map[string]interface{}{
		"bar": "bbbb",
		"baz": "cc",
	}

	assert.Equal(t, expected, TrimAttrs(attrs, 36))
}

func TestTrimAttrsSkipLongestAndTrim(t *testing.T) {
	attrs := map[string]interface{}{
		"foo": "aaaaaa",
		"bar": "bbbb",
		"baz": "cc",
	}

	expected := map[string]interface{}{
		"bar": "bb",
		"baz": "cc",
	}

	assert.Equal(t, expected, TrimAttrs(attrs, 26))
}

func TestTrimAttrsSkipLongestAndTrimFully(t *testing.T) {
	attrs := map[string]interface{}{
		"foo": "aaaaaa",
		"bar": "bbbb",
		"baz": "cc",
	}

	expected := map[string]interface{}{
		"bar": "",
		"baz": "cc",
	}

	assert.Equal(t, expected, TrimAttrs(attrs, 24))
}

func TestTrimAttrsSkipAll(t *testing.T) {
	attrs := map[string]interface{}{
		"foo": "aaaaaa",
		"bar": "bbbb",
		"baz": "cc",
	}

	expected := map[string]interface{}{}

	assert.Equal(t, expected, TrimAttrs(attrs, 1))
}

// The trimmed attributes must fit the budget once serialised. JSON escaping
// makes keys and values longer than their raw bytes, so a budget that counts
// raw bytes overflows.
func TestTrimAttrsBudgetsEscapedKeysAndValues(t *testing.T) {
	const remaining = 1000
	cases := map[string]map[string]interface{}{
		"plain value":           {"message": strings.Repeat("a", 5000)},
		"value of <":            {"message": strings.Repeat("<", 5000)},
		"value with < near cut": {"message": strings.Repeat("a", 980) + strings.Repeat("<", 100)},
		// the first cut keeps two < and lands just under the raw budget
		"value with < at cut":    {"message": strings.Repeat("a", 984) + strings.Repeat("<", 10)},
		"value of invalid UTF-8": {"message": strings.Repeat("\xff", 5000)},
		"value of quotes":        {"message": strings.Repeat(`"`, 5000)},
		"key of <":               {strings.Repeat("<", 400): "v"},
		"key of < and value":     {strings.Repeat("<", 100): strings.Repeat("a", 5000)},
		"key of control chars":   {strings.Repeat("\x01", 100): strings.Repeat("a", 5000)},
		"several escaped keys": {
			strings.Repeat("&", 50) + "a": "v",
			strings.Repeat("&", 50) + "b": "v",
			strings.Repeat("&", 50) + "c": strings.Repeat("<", 1000),
		},
	}
	for name, attrs := range cases {
		t.Run(name, func(t *testing.T) {
			trimmed := TrimAttrs(attrs, remaining)
			ser, err := json.Marshal(trimmed)
			require.NoError(t, err)
			// the caller reserves 2 bytes for the braces
			assert.LessOrEqual(t, len(ser), remaining+2, string(ser[:min(len(ser), 200)]))
			// trimming is a fixed point: trimming again changes nothing
			assert.Equal(t, trimmed, TrimAttrs(trimmed, remaining))
		})
	}
}

func TestTrimAttrsSkipsKeyLongerThanBudgetOnceEscaped(t *testing.T) {
	// 100 raw bytes fit a budget of 200, but escaped they take 600
	attrs := map[string]interface{}{strings.Repeat("<", 100): "v", "ok": "v"}
	assert.Equal(t, map[string]interface{}{"ok": "v"}, TrimAttrs(attrs, 200))
}

// Values of the same length are taken in key order. Map iteration order is
// random, and sorting by length alone made the kept, cut and left-out values
// differ between calls with the same input.
func TestTrimAttrsBreaksLengthTiesOnKey(t *testing.T) {
	attrs := map[string]interface{}{}
	for _, k := range []string{"h", "c", "f", "a", "e", "b", "g", "d"} {
		attrs[k] = "vvvvvvvvvv"
	}
	attrs["short"] = "s"
	// each 10-character value costs 1+12+7 = 20 and "short" costs 5+3+7 = 15,
	// so short, a, b and c fit (75 of 90), d is cut to the 15-7-1 = 7
	// characters left, and e to h are left out
	expected := map[string]interface{}{
		"short": "s", "a": "vvvvvvvvvv", "b": "vvvvvvvvvv", "c": "vvvvvvvvvv", "d": "vvvvvvv",
	}
	for i := 0; i < 50; i++ {
		require.Equal(t, expected, TrimAttrs(attrs, 90), "run %d", i)
	}
}

// When every value fits, ties do not matter and nothing changes.
func TestTrimAttrsTiesThatFitAreKept(t *testing.T) {
	attrs := map[string]interface{}{"a": "vv", "b": "vv", "c": "vv"}
	assert.Equal(t, attrs, TrimAttrs(attrs, 1000))
}

func TestTrimAttrsEmpty(t *testing.T) {
	assert.Equal(t, map[string]interface{}{}, TrimAttrs(map[string]interface{}{}, 100))
	assert.Equal(t, map[string]interface{}{}, TrimAttrs(nil, 100))
	assert.Equal(t, map[string]interface{}{}, TrimAttrs(map[string]interface{}{"a": "b"}, 0))
}

// escapedPrefixLen must agree with what encoding/json writes, or the trimmed
// event can still overflow the buffer.
func TestEscapedPrefixLenMatchesEncodingJSON(t *testing.T) {
	var all strings.Builder
	for b := 0; b < 256; b++ {
		all.WriteByte(byte(b))
	}
	samples := []string{
		"",
		"plain ascii",
		all.String(),
		"<>&\"\\\b\f\n\r\t\x00\x1f\x7f",
		"čeština € 日本語 😀",
		"  ",
		"a\xffb\xc3",            // invalid and truncated UTF-8
		"€"[:2] + "x" + "€"[1:], // broken rune in the middle
	}
	for _, s := range samples {
		ser, err := json.Marshal(s)
		require.NoError(t, err)
		full := len(ser) - 2
		assert.Equal(t, len(s), escapedPrefixLen(s, full), "%q fits its own escaped length", s)
		if full > 0 {
			assert.Less(t, escapedPrefixLen(s, full-1), len(s), "%q", s)
		}
		for budget := 0; budget <= full; budget++ {
			p := escapedPrefixLen(s, budget)
			prefix, err := json.Marshal(s[:p])
			require.NoError(t, err)
			assert.LessOrEqual(t, len(prefix)-2, budget, "%q budget %d", s, budget)
		}
	}
	assert.Equal(t, 0, escapedPrefixLen("abc", -5))
}

// A cut never splits a valid multi-byte rune.
func TestEscapedPrefixLenCutsOnRuneBoundary(t *testing.T) {
	s := "€€€" // 3 bytes each
	assert.Equal(t, 0, escapedPrefixLen(s, 2))
	assert.Equal(t, 3, escapedPrefixLen(s, 5))
	assert.Equal(t, 6, escapedPrefixLen(s, 6))
}

func TestCloneWithoutAttrsKeepsEveryFieldButAttrs(t *testing.T) {
	event := &Event{
		Thread: "T1", Sev: 3, Ts: "12345", Log: "L1",
		Attrs: EventAttrs{"message": "m"}, ServerHost: "host",
	}
	clone := event.CloneWithoutAttrs()
	assert.Equal(t, &Event{Thread: "T1", Sev: 3, Ts: "12345", Log: "L1", Attrs: EventAttrs{}}, clone)

	// the clone gets its own map, so trimming it does not touch the original
	clone.Attrs["new"] = 1
	assert.Equal(t, EventAttrs{"message": "m"}, event.Attrs)
}

func TestCloneWithoutAttrsOfEmptyEvent(t *testing.T) {
	clone := (&Event{}).CloneWithoutAttrs()
	assert.Equal(t, &Event{Attrs: EventAttrs{}}, clone)
	// Attrs has no omitempty: the API expects the field even when empty
	ser, err := json.Marshal(clone)
	require.NoError(t, err)
	assert.JSONEq(t, `{"attrs":{}}`, string(ser))
}

// A trimmed event must refer to the log of the original event, not to a log
// whose id is its timestamp.
func TestCloneWithoutAttrsSerialisesTheOriginalLog(t *testing.T) {
	clone := (&Event{Ts: "12345", Log: "L1"}).CloneWithoutAttrs()
	ser, err := json.Marshal(clone)
	require.NoError(t, err)
	assert.JSONEq(t, `{"ts":"12345","log":"L1","attrs":{}}`, string(ser))
}

// A value that encoding/json rejects cannot be sent, so trimming leaves it out
// and keeps the attributes that can be sent.
func TestTrimAttrsDropsValueThatCannotBeEncoded(t *testing.T) {
	attrs := map[string]interface{}{
		"ok":     "value",
		"chan":   make(chan int),
		"nan":    math.NaN(),
		"nested": map[string]interface{}{"f": func() {}},
	}
	trimmed := TrimAttrs(attrs, 1000)
	assert.Equal(t, map[string]interface{}{"ok": "value"}, trimmed)
	_, err := json.Marshal(trimmed)
	assert.NoError(t, err)
}

func TestTrimAttrsOnlyUnencodableValues(t *testing.T) {
	assert.Empty(t, TrimAttrs(map[string]interface{}{"chan": make(chan int)}, 1000))
}
