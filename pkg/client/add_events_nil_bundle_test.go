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
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
)

// A nil bundle, or a bundle without an Event, cannot be sent. AddEvents must
// skip it and count it as dropped, and still deliver the rest of the batch.
func TestAddEventsSkipsNilBundlesAndEvents(t *testing.T) {
	threadOnly := &add_events.EventBundle{Thread: &add_events.Thread{Id: "T", Name: "thread"}}
	batches := map[string]struct {
		batch    []*add_events.EventBundle
		expected []string
		invalid  int
	}{
		"nil bundle": {
			batch:    []*add_events.EventBundle{smallBundle("first"), nil, smallBundle("second")},
			expected: []string{"first", "second"},
			invalid:  1,
		},
		"bundle without event": {
			batch:    []*add_events.EventBundle{threadOnly, smallBundle("first")},
			expected: []string{"first"},
			invalid:  1,
		},
		"only invalid bundles": {
			batch:   []*add_events.EventBundle{nil, {}, threadOnly},
			invalid: 3,
		},
		"nil batch": {},
		"empty batch": {
			batch: []*add_events.EventBundle{},
		},
	}
	for name, tc := range batches {
		t.Run(name, func(t *testing.T) {
			rec := &oversizedRecorder{}
			server := httptest.NewServer(rec.handler(t))
			defer server.Close()

			cfg := newDataSetConfig(server.URL, *newBufferSettings(), *newDataSetServerHostSettings())
			client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
			require.NoError(t, err)

			assert.NoError(t, client.AddEvents(tc.batch))
			require.NoError(t, client.Shutdown())

			// Statistics() is nil when nothing was processed, so read the counters
			stats := client.statistics
			assert.Equal(t, uint64(len(tc.expected)+tc.invalid), stats.EventsEnqueued())
			assert.Equal(t, uint64(len(tc.expected)), stats.EventsProcessed())
			assert.Equal(t, uint64(tc.invalid), stats.EventsDropped())
			assert.Equal(t, uint64(0), stats.EventsBroken())

			rec.mu.Lock()
			defer rec.mu.Unlock()
			assert.ElementsMatch(t, tc.expected, rec.messages)
		})
	}
}

// Skipped bundles are reported with one Warn per AddEvents call that carries
// the number of skipped bundles, never one per bundle and never for a valid batch.
func TestAddEventsWarnsOncePerBatchForInvalidBundles(t *testing.T) {
	rec := &oversizedRecorder{}
	server := httptest.NewServer(rec.handler(t))
	defer server.Close()

	logs := &logRecorder{}
	cfg := newDataSetConfig(server.URL, *newBufferSettings(), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, logs.logger(), nil, nil)
	require.NoError(t, err)

	require.NoError(t, client.AddEvents([]*add_events.EventBundle{smallBundle("valid")}))
	require.NoError(t, client.AddEvents([]*add_events.EventBundle{nil, {}, smallBundle("first"), nil}))
	require.NoError(t, client.Shutdown())

	var warns []map[string]interface{}
	for _, e := range logs.entries(t) {
		if e["msg"] == "Dropping bundles without an event" {
			warns = append(warns, e)
		}
	}
	require.Len(t, warns, 1)
	assert.Equal(t, "warn", warns[0]["level"])
	assert.EqualValues(t, 3, warns[0]["count"])
}
