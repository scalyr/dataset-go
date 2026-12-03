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

// String values are by far the common case. Their session key must stay
// exactly what it was, so that an upgrade does not move events to new sessions.
func TestSessionKeyForStringValuesIsUnchanged(t *testing.T) {
	legacy := func(parts ...string) string {
		key := ""
		for i := 0; i < len(parts); i += 2 {
			key += parts[i] + ":" + parts[i+1] + "___DELIM___"
		}
		hash := md5.Sum([]byte(key))
		return hex.EncodeToString(hash[:])
	}
	groupBy := []string{"app", "serverHost"}

	assert.Equal(t, legacy("app", "web", "serverHost", "h"), keyOf(t, groupBy, map[string]interface{}{"app": "web"}))
	assert.Equal(t, legacy("app", "", "serverHost", "h"), keyOf(t, groupBy, map[string]interface{}{"app": ""}))
	assert.Equal(t, legacy("app", "čšž <&>", "serverHost", "h"), keyOf(t, groupBy, map[string]interface{}{"app": "čšž <&>"}))
	// a missing attribute contributes only its name
	missing := md5.Sum([]byte("app:___DELIM___serverHost:h___DELIM___"))
	assert.Equal(t, hex.EncodeToString(missing[:]), keyOf(t, groupBy, map[string]interface{}{}))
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
	// nor does a crafted string that starts with the marker
	for _, pair := range [][2]interface{}{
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
