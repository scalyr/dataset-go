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

package client

import (
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
)

func keyOf(t *testing.T, groupBy []string, attrs map[string]interface{}) string {
	t.Helper()
	bundle := &add_events.EventBundle{Event: &add_events.Event{ServerHost: "h", Attrs: attrs}}
	return NewEventWithMeta(bundle, groupBy, "default", false).Key
}

// keyFromEncoding is the md5 of the documented session key encoding (see
// extractKeyAndUpdateInfo). The key decides which session an event goes to,
// so a change to it moves every event to a new session: this pins it.
func keyFromEncoding(enc string) string {
	hash := md5.Sum([]byte(enc))
	return hex.EncodeToString(hash[:])
}

func TestSessionKeyEncoding(t *testing.T) {
	groupBy := []string{"app", "logfile", "serverHost"}
	for name, tc := range map[string]struct {
		attrs map[string]interface{}
		enc   string
	}{
		"strings":         {map[string]interface{}{"app": "web", "logfile": "/var/log/a"}, "s3:webs10:/var/log/as1:h"},
		"missing":         {map[string]interface{}{"app": "web"}, "s3:web-s1:h"},
		"empty string":    {map[string]interface{}{"app": "", "logfile": ""}, "s0:s0:s1:h"},
		"multi-byte":      {map[string]interface{}{"app": "čšž"}, "s6:čšž-s1:h"},
		"number":          {map[string]interface{}{"app": 42}, "j2:42-s1:h"},
		"negative number": {map[string]interface{}{"app": int64(-7)}, "j2:-7-s1:h"},
		"bool":            {map[string]interface{}{"app": false}, "j5:false-s1:h"},
		"nil":             {map[string]interface{}{"app": nil}, "j4:null-s1:h"},
		"map":             {map[string]interface{}{"app": map[string]interface{}{"a": 1}}, `j7:{"a":1}-s1:h`},
		"unencodable":     {map[string]interface{}{"app": math.NaN()}, "u-s1:h"},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, keyFromEncoding(tc.enc), keyOf(t, groupBy, tc.attrs))
		})
	}
	// with an empty groupBy every event shares the key of the empty encoding
	bundle := &add_events.EventBundle{Event: &add_events.Event{Attrs: map[string]interface{}{"app": "web"}}}
	assert.Equal(t, keyFromEncoding(""), NewEventWithMeta(bundle, nil, "", false).Key)
}

// Events with one key share a session and are sent with the session info of
// the first of them. So inputs with different session info must never share a
// key, however their values are crafted.
func TestSessionKeyDiffersWhenSessionInfoDiffers(t *testing.T) {
	groupBy := []string{add_events.AttrLogFile, add_events.AttrServerHost}
	for name, pair := range map[string][2]map[string]interface{}{
		"delimiter in value": {
			{add_events.AttrLogFile: "a", add_events.AttrServerHost: "___DELIM___serverHost:c"},
			{add_events.AttrLogFile: "a___DELIM___serverHost:", add_events.AttrServerHost: "c"},
		},
		"missing vs empty": {
			{add_events.AttrServerHost: "h"},
			{add_events.AttrLogFile: "", add_events.AttrServerHost: "h"},
		},
		"missing marker in value": {
			{add_events.AttrServerHost: "h"},
			{add_events.AttrLogFile: "-", add_events.AttrServerHost: "h"},
		},
		"length prefix in value": {
			{add_events.AttrLogFile: "ab", add_events.AttrServerHost: "s1:c"},
			{add_events.AttrLogFile: "ab" + "s1:c", add_events.AttrServerHost: ""},
		},
		"part boundary moved": {
			{add_events.AttrLogFile: "s1:a", add_events.AttrServerHost: "b"},
			{add_events.AttrLogFile: "s", add_events.AttrServerHost: "1:ab"},
		},
		"string vs number": {
			{add_events.AttrLogFile: "42", add_events.AttrServerHost: "h"},
			{add_events.AttrLogFile: 42, add_events.AttrServerHost: "h"},
		},
		"string looks like encoded number": {
			{add_events.AttrLogFile: "j2:42", add_events.AttrServerHost: "h"},
			{add_events.AttrLogFile: 42, add_events.AttrServerHost: "h"},
		},
		"string looks like unencodable": {
			{add_events.AttrLogFile: "u", add_events.AttrServerHost: "h"},
			{add_events.AttrLogFile: math.NaN(), add_events.AttrServerHost: "h"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			a := NewEventWithMeta(&add_events.EventBundle{Event: &add_events.Event{Attrs: pair[0]}}, groupBy, "d", false)
			b := NewEventWithMeta(&add_events.EventBundle{Event: &add_events.Event{Attrs: pair[1]}}, groupBy, "d", false)
			require.NotEqual(t, a.SessionInfo, b.SessionInfo, "the pair must differ in session info")
			assert.NotEqual(t, a.Key, b.Key, "different session info must not share a session")
		})
	}
}

// FuzzSessionKey checks that two events with the same key have the same
// session info, for arbitrary string values, with each attribute present or
// missing.
func FuzzSessionKey(f *testing.F) {
	f.Add("a", "___DELIM___b:c", "a___DELIM___b:", "c", uint8(0xf))
	f.Add("", "h", "", "h", uint8(0b1110))
	f.Add("ab", "s1:c", "abs1:c", "", uint8(0xf))
	f.Add("s1:a", "b", "s", "1:ab", uint8(0xf))
	f.Add("-", "h", "", "h", uint8(0b1110))
	groupBy := []string{"a", "b"}
	f.Fuzz(func(t *testing.T, a1, b1, a2, b2 string, present uint8) {
		attrs := func(a, b string, presentA, presentB bool) map[string]interface{} {
			m := map[string]interface{}{}
			if presentA {
				m["a"] = a
			}
			if presentB {
				m["b"] = b
			}
			return m
		}
		e1 := NewEventWithMeta(&add_events.EventBundle{Event: &add_events.Event{
			ServerHost: "h",
			Attrs:      attrs(a1, b1, present&1 != 0, present&2 != 0),
		}}, groupBy, "d", false)
		e2 := NewEventWithMeta(&add_events.EventBundle{Event: &add_events.Event{
			ServerHost: "h",
			Attrs:      attrs(a2, b2, present&4 != 0, present&8 != 0),
		}}, groupBy, "d", false)
		if e1.Key == e2.Key {
			assert.Equal(t, e1.SessionInfo, e2.SessionInfo)
		} else {
			assert.NotEqual(t, e1.SessionInfo, e2.SessionInfo)
		}
	})
}

func TestSessionKeyForOtherValues(t *testing.T) {
	groupBy := []string{"v"}
	// the same number in different Go types is the same JSON value in the
	// session info, so it is the same session
	numberKey := keyOf(t, groupBy, map[string]interface{}{"v": 42})
	for _, n := range []interface{}{int64(42), uint(42), int32(42), float64(42)} {
		assert.Equal(t, numberKey, keyOf(t, groupBy, map[string]interface{}{"v": n}), "%T", n)
	}
	values := map[string]interface{}{
		"int":    42,
		"float":  4.2,
		"bool":   true,
		"nil":    nil,
		"slice":  []interface{}{"a", 1},
		"map":    map[string]interface{}{"a": 1},
		"[]byte": []byte("ab"),
	}
	seen := map[string]string{}
	for name, value := range values {
		key := keyOf(t, groupBy, map[string]interface{}{"v": value})
		// stable for equal values
		assert.Equal(t, key, keyOf(t, groupBy, map[string]interface{}{"v": value}), name)
		if other, dup := seen[key]; dup {
			t.Errorf("%s and %s share a session key", name, other)
		}
		seen[key] = name
	}
	// a string never shares a key with a value that encodes the same
	for _, pair := range [][2]interface{}{{"42", 42}, {"true", true}, {"[1]", []interface{}{1}}, {"null", nil}, {"4.2", 4.2}} {
		assert.NotEqual(t, keyOf(t, groupBy, map[string]interface{}{"v": pair[0]}), keyOf(t, groupBy, map[string]interface{}{"v": pair[1]}), "%v", pair)
	}
	// nor does a string crafted to look like the encoding of another value,
	// in the current or in the earlier marker-based encoding
	for _, pair := range [][2]interface{}{
		{"j2:42", 42},
		{"j4:true", true},
		{"u", math.NaN()},
		{"___JSON___42", 42},
		{"___JSON___true", true},
		{"___JSON___UNENCODABLE", math.NaN()},
		{"___JSON___S42", "___JSON___42"},
	} {
		assert.NotEqual(t, keyOf(t, groupBy, map[string]interface{}{"v": pair[0]}), keyOf(t, groupBy, map[string]interface{}{"v": pair[1]}), "%v", pair)
	}
	// distinct values of one type get distinct keys
	assert.NotEqual(t, keyOf(t, groupBy, map[string]interface{}{"v": 1}), keyOf(t, groupBy, map[string]interface{}{"v": 2}))
	assert.NotEqual(t, keyOf(t, groupBy, map[string]interface{}{"v": 1.5}), keyOf(t, groupBy, map[string]interface{}{"v": 2.5}))
}

// Events with one session key share a buffer, and the buffer keeps the session
// info of the event that opened it. So any two values that share a key must
// serialise their session info to the same bytes (or both fail to serialise,
// in which case the buffer goes without session info).
func TestSessionKeySameKeyMeansSameSessionInfo(t *testing.T) {
	values := []interface{}{
		"42", 42, int64(42), 42.0, uint8(42), int32(42), "true", true, false, nil, "null", "", 4.2,
		[]interface{}{1},
		[]int{1},
		"[1]",
		map[string]interface{}{"a": 1},
		map[string]int{"a": 1},
		[]byte("ab"), "ab", "YWI=", "___JSON___42", "___JSON___S42", "___JSON___UNENCODABLE",
		math.Inf(1), math.NaN(),
	}
	byKey := map[string][]byte{}
	for _, v := range values {
		bundle := &add_events.EventBundle{Event: &add_events.Event{ServerHost: "h", Attrs: map[string]interface{}{"v": v}}}
		ewm := NewEventWithMeta(bundle, []string{"v"}, "default", false)
		ser, err := json.Marshal(ewm.SessionInfo)
		if err != nil {
			ser = nil
		}
		if prev, ok := byKey[ewm.Key]; ok {
			assert.Equal(t, string(prev), string(ser), "%#v", v)
		}
		byKey[ewm.Key] = ser
	}
	// the corpus has values of distinct session info, so it must produce
	// more than one key; a constant key would pass the loop above trivially
	assert.Greater(t, len(byKey), 10)
}

// fmt does not detect cycles, so a cyclic map or slice in a groupBy attribute
// used to recurse until the process died of a stack overflow.
func TestSessionKeyForCyclicValues(t *testing.T) {
	cyclicMap := map[string]interface{}{}
	cyclicMap["self"] = cyclicMap
	cyclicSlice := []interface{}{nil}
	cyclicSlice[0] = cyclicSlice

	for name, value := range map[string]interface{}{"map": cyclicMap, "slice": cyclicSlice} {
		t.Run(name, func(t *testing.T) {
			key := keyOf(t, []string{"v"}, map[string]interface{}{"v": value})
			assert.Len(t, key, 32)
		})
	}
}

// End to end: an event with a cyclic groupBy value is still sent. Its session
// info cannot be encoded, so the buffer goes without it.
func TestAddEventsWithCyclicGroupByValue(t *testing.T) {
	rec := &oversizedRecorder{}
	server := httptest.NewServer(rec.handler(t))
	defer server.Close()

	cyclic := map[string]interface{}{}
	cyclic["self"] = cyclic
	cfg := newDataSetConfig(server.URL, *newBufferSettings(), *newDataSetServerHostSettings())
	cfg.BufferSettings.GroupBy = []string{"v"}
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)

	bundle := smallBundle("cyclic")
	bundle.Event.Attrs["v"] = cyclic
	require.NoError(t, client.AddEvents([]*add_events.EventBundle{bundle}))
	require.NoError(t, client.Shutdown())

	rec.mu.Lock()
	defer rec.mu.Unlock()
	assert.Equal(t, []string{"cyclic"}, rec.messages)
}

func BenchmarkNewEventWithMetaStringGroupBy(b *testing.B) {
	groupBy := []string{"app", "logfile", "serverHost"}
	b.ReportAllocs()
	for b.Loop() {
		bundle := &add_events.EventBundle{Event: &add_events.Event{
			ServerHost: "host-1",
			Attrs:      map[string]interface{}{"app": "web", "logfile": "/var/log/app.log", "message": "m"},
		}}
		NewEventWithMeta(bundle, groupBy, "default", false)
	}
}
