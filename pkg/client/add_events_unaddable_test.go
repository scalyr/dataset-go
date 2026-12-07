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
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
	"github.com/scalyr/dataset-go/pkg/buffer"
)

// A bundle that AddBundle rejects with an error is never sent, and it has to
// be counted as dropped. Each case is sent together with a valid event, which
// must still arrive.
func TestAddEventsCountsUnaddableBundleAsDropped(t *testing.T) {
	cases := map[string]*add_events.Event{
		// the event without attributes does not fit, so it cannot be trimmed
		"huge thread string": {Thread: strings.Repeat("a", buffer.LimitBufferSize), Ts: "1", Attrs: map[string]interface{}{}},
		"huge ts":            {Ts: strings.Repeat("1", buffer.LimitBufferSize), Attrs: map[string]interface{}{}},
		// encoding/json rejects NaN
		"NaN attribute": {Ts: "1", Attrs: map[string]interface{}{"v": math.NaN()}},
	}
	for name, bad := range cases {
		t.Run(name, func(t *testing.T) {
			var received atomic.Int64
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				parsed, err := extract(req)
				if assert.NoError(t, err) {
					received.Add(int64(len(parsed.Events)))
				}
				_, _ = w.Write([]byte(`{"status":"success","bytesCharged":42}`))
			}))
			defer server.Close()

			cfg := newDataSetConfig(server.URL, *newBufferSettings(), *newDataSetServerHostSettings())
			client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
			require.NoError(t, err)

			require.NoError(t, client.AddEvents([]*add_events.EventBundle{
				{Event: bad},
				{Event: &add_events.Event{Ts: "2", Attrs: map[string]interface{}{"ok": "yes"}}},
			}))
			// Shutdown reports a drop as an error only when it happens during
			// Shutdown, which depends on timing, so its result is not checked.
			// It returns once every enqueued event is counted.
			_ = client.Shutdown()

			s := client.statistics
			assert.Equal(t, uint64(2), s.EventsEnqueued())
			assert.Equal(t, uint64(1), s.EventsDropped())
			assert.Equal(t, uint64(1), s.EventsProcessed())
			assert.Equal(t, uint64(0), s.EventsBroken())
			assert.Equal(t, int64(1), received.Load())
		})
	}
}

// The cases above send the bad bundle first, into an empty buffer. Here it
// comes after a valid one, or its Thread is added before its Log fails to
// marshal, so AddBundle has to roll back what it already wrote: the valid
// event arrives, the bad one is counted once, and no orphan thread is sent.
func TestAddEventsCountsUnaddableBundleInNonEmptyBuffer(t *testing.T) {
	cases := map[string][]*add_events.EventBundle{
		"NaN event after a valid one": {
			{Event: &add_events.Event{Ts: "1", Attrs: map[string]interface{}{"ok": "yes"}}},
			{Event: &add_events.Event{Ts: "2", Attrs: map[string]interface{}{"v": math.NaN()}}},
		},
		"Inf in Log attrs after a new Thread": {
			{
				Event:  &add_events.Event{Ts: "1", Thread: "T1", Log: "L1", Attrs: map[string]interface{}{"x": "y"}},
				Thread: &add_events.Thread{Id: "T1", Name: "t"},
				Log:    &add_events.Log{Id: "L1", Attrs: map[string]interface{}{"v": math.Inf(1)}},
			},
			{Event: &add_events.Event{Ts: "2", Attrs: map[string]interface{}{"ok": "yes"}}},
		},
	}
	for name, bundles := range cases {
		t.Run(name, func(t *testing.T) {
			var events, threads, logs atomic.Int64
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				parsed, err := extract(req)
				if assert.NoError(t, err) {
					events.Add(int64(len(parsed.Events)))
					threads.Add(int64(len(parsed.Threads)))
					logs.Add(int64(len(parsed.Logs)))
				}
				_, _ = w.Write([]byte(`{"status":"success","bytesCharged":42}`))
			}))
			defer server.Close()

			cfg := newDataSetConfig(server.URL, *newBufferSettings(), *newDataSetServerHostSettings())
			client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
			require.NoError(t, err)

			require.NoError(t, client.AddEvents(bundles))
			// See TestAddEventsCountsUnaddableBundleAsDropped for why the
			// result of Shutdown is not checked.
			_ = client.Shutdown()

			s := client.statistics
			assert.Equal(t, uint64(2), s.EventsEnqueued())
			assert.Equal(t, uint64(1), s.EventsDropped())
			assert.Equal(t, uint64(1), s.EventsProcessed())
			assert.Equal(t, uint64(0), s.EventsBroken())
			assert.Equal(t, int64(1), events.Load())
			assert.Equal(t, int64(0), threads.Load())
			assert.Equal(t, int64(0), logs.Load())
		})
	}
}
