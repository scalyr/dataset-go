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
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
	"github.com/scalyr/dataset-go/pkg/buffer_config"
)

// pollUntil polls cond until it holds or the deadline passes. It yields instead
// of sleeping.
func pollUntil(t *testing.T, deadline time.Duration, cond func() bool) bool {
	t.Helper()
	end := time.Now().Add(deadline)
	for !cond() {
		if time.Now().After(end) {
			return false
		}
		runtime.Gosched()
	}
	return true
}

// An idle session unsubscribes itself. If AddEvents publishes an event for the
// same key at that moment, the session manager blocks handing the event to the
// session, while the session blocks sending Unsub to the manager. Neither may
// wait for the other: the event must be delivered and AddEvents keeps working.
func TestPurgeRacingPubDoesNotDeadlock(t *testing.T) {
	rec := &oversizedRecorder{}
	server := httptest.NewServer(rec.handler(t))
	defer server.Close()

	cfg := newDataSetConfig(server.URL, *newBufferSettings(
		buffer_config.WithMaxLifetime(10*time.Millisecond),
		buffer_config.WithPurgeOlderThan(30*time.Millisecond),
	), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)

	var (
		once      sync.Once
		racingErr = make(chan error, 1)
		// set once the first AddEvents has returned, so the hook does not
		// mistake its late counter update for the racing one
		baseline atomic.Uint64
	)
	client.beforePurgeHook = func(string) {
		once.Do(func() {
			if !pollUntil(t, 10*time.Second, func() bool { return baseline.Load() > 0 }) {
				t.Error("the first AddEvents did not return")
				return
			}
			enqueued := baseline.Load()
			go func() {
				racingErr <- client.AddEvents([]*add_events.EventBundle{smallBundle("during purge")})
			}()
			// AddEvents counts the event only after the session manager has
			// taken the Pub, so from here on the manager is waiting for this
			// session to read its channel.
			if !pollUntil(t, 10*time.Second, func() bool {
				return client.statistics.EventsEnqueued() > enqueued
			}) {
				t.Error("the racing AddEvents never reached the session manager")
			}
		})
	}

	require.NoError(t, client.AddEvents([]*add_events.EventBundle{smallBundle("before purge")}))
	baseline.Store(client.statistics.EventsEnqueued())

	select {
	case err := <-racingErr:
		require.NoError(t, err)
	case <-time.After(30 * time.Second):
		t.Fatal("AddEvents during the purge did not return: the session manager is deadlocked")
	}

	// the manager still serves new events after the purge
	done := make(chan error, 1)
	go func() { done <- client.AddEvents([]*add_events.EventBundle{smallBundle("after purge")}) }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("AddEvents after the purge did not return: the session manager is deadlocked")
	}
	require.NoError(t, client.Shutdown())

	rec.mu.Lock()
	defer rec.mu.Unlock()
	assert.ElementsMatch(t, []string{"before purge", "during purge", "after purge"}, rec.messages)
	assert.Equal(t, uint64(3), client.statistics.EventsProcessed())
	assert.Equal(t, uint64(0), client.statistics.EventsDropped())
}
