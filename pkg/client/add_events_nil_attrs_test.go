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
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
)

// An Event built without Attrs is valid: the serverHost still has to end up
// in the session info, and the event is sent.
func TestNewEventWithMetaWithNilAttrs(t *testing.T) {
	for name, eventHost := range map[string]string{"default host": "", "event host": "event"} {
		t.Run(name, func(t *testing.T) {
			bundle := &add_events.EventBundle{Event: &add_events.Event{ServerHost: eventHost}}

			eWM := NewEventWithMeta(bundle, []string{add_events.AttrServerHost, "other"}, "default", false)

			expected := eventHost
			if expected == "" {
				expected = "default"
			}
			assert.Equal(t, add_events.SessionInfo{add_events.AttrServerHost: expected}, eWM.SessionInfo)
			assert.NotNil(t, bundle.Event.Attrs)
			assert.Empty(t, bundle.Event.Attrs)
		})
	}
}

// When serverHost is not grouped by (only possible through the exported
// NewEventWithMeta, NewClient always adds it), the created map keeps the host.
func TestNewEventWithMetaWithNilAttrsHostNotGrouped(t *testing.T) {
	for name, groupBy := range map[string][]string{"no groupBy": nil, "other key": {"other"}} {
		t.Run(name, func(t *testing.T) {
			bundle := &add_events.EventBundle{Event: &add_events.Event{}}

			eWM := NewEventWithMeta(bundle, groupBy, "default", false)

			assert.Empty(t, eWM.SessionInfo)
			assert.Equal(t, add_events.EventAttrs{add_events.AttrServerHost: "default"}, bundle.Event.Attrs)
		})
	}
}

func TestAddEventsWithNilAttrsIsDelivered(t *testing.T) {
	var (
		mu    sync.Mutex
		hosts []string
		count int
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		parsed, err := extract(req)
		if !assert.NoError(t, err) {
			return
		}
		for _, ev := range parsed.Events {
			// "attrs" must be an object, not null, and serverHost must have
			// moved to the session info
			assert.NotNil(t, ev.Attrs)
			assert.NotContains(t, ev.Attrs, add_events.AttrServerHost)
		}
		mu.Lock()
		count += len(parsed.Events)
		if parsed.SessionInfo != nil {
			host, _ := (*parsed.SessionInfo)[add_events.AttrServerHost].(string)
			hosts = append(hosts, host)
		}
		mu.Unlock()
		_, _ = w.Write([]byte(`{"status":"success","bytesCharged":42}`))
	}))
	defer server.Close()

	cfg := newDataSetConfig(server.URL, *newBufferSettings(), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)

	require.NoError(t, client.AddEvents([]*add_events.EventBundle{
		{Event: &add_events.Event{Thread: "T", Sev: 3, Ts: "0"}},
	}))
	require.NoError(t, client.Shutdown())

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, 1, count)
	// newDataSetServerHostSettings configures "foo"
	assert.Equal(t, []string{"foo"}, hosts)
	assert.Equal(t, uint64(0), client.statistics.EventsDropped())
}
