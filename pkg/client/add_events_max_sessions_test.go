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
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
	"github.com/scalyr/dataset-go/pkg/buffer_config"
)

func bundleForHost(host, message string) *add_events.EventBundle {
	b := smallBundle(message)
	b.Event.ServerHost = host
	return b
}

// Senders control serverHost and logfile, and each distinct value opens a
// session with its own goroutine and buffer. Above MaxSessions, events for new
// sessions are dropped and counted, while existing sessions keep working.
func TestAddEventsDropsEventsAboveMaxSessions(t *testing.T) {
	rec := &oversizedRecorder{}
	server := httptest.NewServer(rec.handler(t))
	defer server.Close()

	logs := &logRecorder{}
	cfg := newDataSetConfig(server.URL, *newBufferSettings(
		buffer_config.WithMaxSessions(2),
	), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, logs.logger(), nil, nil)
	require.NoError(t, err)

	require.NoError(t, client.AddEvents([]*add_events.EventBundle{
		bundleForHost("host-1", "host-1 first"),
		bundleForHost("host-2", "host-2 first"),
	}))
	// every host above the limit is dropped, but warned about only once
	for i := 3; i <= 7; i++ {
		host := fmt.Sprintf("host-%d", i)
		require.NoError(t, client.AddEvents([]*add_events.EventBundle{bundleForHost(host, host)}))
	}
	// the open sessions still accept events
	require.NoError(t, client.AddEvents([]*add_events.EventBundle{bundleForHost("host-1", "host-1 second")}))
	require.NoError(t, client.Shutdown())

	rec.mu.Lock()
	defer rec.mu.Unlock()
	assert.ElementsMatch(t, []string{"host-1 first", "host-2 first", "host-1 second"}, rec.messages)
	assert.Equal(t, uint64(8), client.statistics.EventsEnqueued())
	assert.Equal(t, uint64(3), client.statistics.EventsProcessed())
	assert.Equal(t, uint64(5), client.statistics.EventsDropped())
	assert.Equal(t, uint64(2), client.statistics.SessionsOpened())

	var warnings []map[string]interface{}
	for _, e := range logs.entries(t) {
		if e["msg"] == "Too many sessions, dropping events for new sessions" {
			warnings = append(warnings, e)
		}
	}
	require.Len(t, warnings, 1)
	assert.Equal(t, "warn", warnings[0]["level"])
	assert.Equal(t, float64(2), warnings[0]["maxSessions"])
}

// A struct literal without MaxSessions, as contrib builds it, gets the default.
func TestAddEventsDefaultMaxSessions(t *testing.T) {
	cfg := newDataSetConfig("https://example.com", *newBufferSettings(), *newDataSetServerHostSettings())
	cfg.BufferSettings.MaxSessions = 0
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)
	shutdownAtEnd(t, client)
	assert.Equal(t, buffer_config.DefaultMaxSessions, client.Config.BufferSettings.EffectiveMaxSessions())
}

const tooManySessionsMsg = "Too many sessions, dropping events for new sessions"

func countTooManySessionsWarnings(t *testing.T, logs *logRecorder) int {
	n := 0
	for _, e := range logs.entries(t) {
		if e["msg"] == tooManySessionsMsg {
			n++
		}
	}
	return n
}

// The warning is rate limited by sessionClock, not by the wall clock. The test
// hands the clock a value for each rejection, so it controls time without
// sleeping, and the manager goroutine waits for each value.
func TestSessionRejectedWarningIsRateLimitedByClock(t *testing.T) {
	rec := &oversizedRecorder{}
	server := httptest.NewServer(rec.handler(t))
	defer server.Close()

	logs := &logRecorder{}
	cfg := newDataSetConfig(server.URL, *newBufferSettings(
		buffer_config.WithMaxSessions(1),
	), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, logs.logger(), nil, nil)
	require.NoError(t, err)
	ticks := make(chan time.Duration)
	client.sessionClock = func() time.Duration { return <-ticks }

	require.NoError(t, client.AddEvents([]*add_events.EventBundle{bundleForHost("open", "open")}))

	steps := []struct {
		at       time.Duration
		warnings int
	}{
		// the first rejection warns, even at the very start of the clock
		{0, 1},
		{time.Second, 1},
		{time.Minute - time.Nanosecond, 1},
		// exactly one minute after the last warning warns again
		{time.Minute, 2},
		{time.Minute + 30*time.Second, 2},
		{3 * time.Minute, 3},
	}
	for i, step := range steps {
		host := fmt.Sprintf("rejected-%d", i)
		require.NoError(t, client.AddEvents([]*add_events.EventBundle{bundleForHost(host, host)}))
		ticks <- step.at
		// the next Pub is handled only after the callback returned
		require.NoError(t, client.AddEvents([]*add_events.EventBundle{bundleForHost("open", "sync")}))
		assert.Equal(t, step.warnings, countTooManySessionsWarnings(t, logs), "at %v", step.at)
	}
	require.NoError(t, client.Shutdown())
	assert.Equal(t, uint64(len(steps)), client.statistics.EventsDropped())
}

// The default clock is monotonic and starts at the client's creation, so the
// first rejection warns and a wall-clock step back cannot delay a warning.
func TestSessionClockIsMonotonicSinceCreation(t *testing.T) {
	cfg := newDataSetConfig("https://example.com", *newBufferSettings(), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)
	shutdownAtEnd(t, client)
	first := client.sessionClock()
	second := client.sessionClock()
	assert.GreaterOrEqual(t, first, time.Duration(0))
	assert.GreaterOrEqual(t, second, first)
	assert.Less(t, first, time.Minute)
	assert.Equal(t, -int64(time.Minute), client.sessionRejectedWarnAt.Load())
}

// A rejected event is dropped on the manager goroutine, possibly before Pub
// returns, so AddEvents must count it as enqueued before calling Pub. The
// clock is read right after the drop is counted, so it checks the invariant
// at that moment.
func TestSessionRejectedEventIsEnqueuedBeforeDropped(t *testing.T) {
	rec := &oversizedRecorder{}
	server := httptest.NewServer(rec.handler(t))
	defer server.Close()

	cfg := newDataSetConfig(server.URL, *newBufferSettings(
		buffer_config.WithMaxSessions(1),
	), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)
	var violations atomic.Int64
	client.sessionClock = func() time.Duration {
		s := client.statistics
		if s.EventsEnqueued() < s.EventsProcessed()+s.EventsDropped()+s.EventsBroken() {
			violations.Add(1)
		}
		return 0
	}

	require.NoError(t, client.AddEvents([]*add_events.EventBundle{bundleForHost("open", "open")}))
	const rejected = 200
	for i := 0; i < rejected; i++ {
		host := fmt.Sprintf("rejected-%d", i)
		require.NoError(t, client.AddEvents([]*add_events.EventBundle{bundleForHost(host, host)}))
	}
	// the manager goroutine can drop the last ones after AddEvents returned;
	// Shutdown would report a drop after it started as lost during shutdown
	require.Eventually(t, func() bool { return client.statistics.EventsDropped() == rejected },
		10*time.Second, time.Millisecond)
	require.NoError(t, client.Shutdown())

	assert.Equal(t, int64(0), violations.Load())
	assert.Equal(t, uint64(rejected), client.statistics.EventsDropped())
	assert.Equal(t, uint64(rejected+1), client.statistics.EventsEnqueued())
	assert.Equal(t, uint64(1), client.statistics.EventsProcessed())
}

// Once an idle session is purged, its slot is free for a new session.
func TestAddEventsPurgedSessionFreesSlot(t *testing.T) {
	rec := &oversizedRecorder{}
	server := httptest.NewServer(rec.handler(t))
	defer server.Close()

	cfg := newDataSetConfig(server.URL, *newBufferSettings(
		buffer_config.WithMaxSessions(1),
		buffer_config.WithMaxLifetime(10*time.Millisecond),
		buffer_config.WithPurgeOlderThan(50*time.Millisecond),
	), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)

	require.NoError(t, client.AddEvents([]*add_events.EventBundle{bundleForHost("a", "a")}))
	require.NoError(t, client.AddEvents([]*add_events.EventBundle{bundleForHost("b", "b-rejected")}))
	require.Eventually(t, func() bool { return client.statistics.SessionsClosed() == 1 }, 10*time.Second, 5*time.Millisecond)
	require.NoError(t, client.AddEvents([]*add_events.EventBundle{bundleForHost("b", "b-accepted")}))
	require.NoError(t, client.Shutdown())

	rec.mu.Lock()
	defer rec.mu.Unlock()
	assert.ElementsMatch(t, []string{"a", "b-accepted"}, rec.messages)
	assert.Equal(t, uint64(1), client.statistics.EventsDropped())
	assert.Equal(t, uint64(2), client.statistics.SessionsOpened())
}
