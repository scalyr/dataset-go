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
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
	"github.com/scalyr/dataset-go/pkg/buffer_config"
)

// assertEventsAccounted checks Enqueued = Processed + Dropped + Broken and the
// expected split between processed and dropped.
func assertEventsAccounted(t *testing.T, client *DataSetClient, processed, dropped uint64) {
	t.Helper()
	s := client.Statistics()
	require.NotNil(t, s)
	assert.Equal(t, processed+dropped, s.Events.Enqueued(), "enqueued")
	assert.Equal(t, processed, s.Events.Processed(), "processed")
	assert.Equal(t, dropped, s.Events.Dropped(), "dropped")
	assert.Equal(t, uint64(0), s.Events.Broken(), "broken")
	assert.Equal(t, uint64(0), s.Events.Waiting(), "waiting")
}

func waitForBuffersDone(t *testing.T, client *DataSetClient, n uint64) {
	t.Helper()
	require.Eventually(t, func() bool {
		return client.statistics.BuffersProcessed()+client.statistics.BuffersDropped() >= n
	}, 10*time.Second, 5*time.Millisecond)
}

func threeBundles() []*add_events.EventBundle {
	return []*add_events.EventBundle{smallBundle("e1"), smallBundle("e2"), smallBundle("e3")}
}

// Events of a buffer that the server rejects are lost, so they are dropped,
// not processed. All events of the buffer are moved, not just one.
func TestEventsOfRejectedBufferAreCountedAsDropped(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"status":"error/client/badParam","message":"bad"}`))
	}))
	defer server.Close()

	cfg := newDataSetConfig(server.URL, *newBufferSettings(
		buffer_config.WithMaxLifetime(10*time.Millisecond),
		buffer_config.WithPurgeOlderThan(time.Hour),
	), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)

	require.NoError(t, client.AddEvents(threeBundles()))
	waitForBuffersDone(t, client, 1)

	assert.Equal(t, uint64(1), client.Statistics().Buffers.Dropped())
	assertEventsAccounted(t, client, 0, 3)
	// the drop happened before Shutdown, so Shutdown does not report it
	require.NoError(t, client.Shutdown())
	assertEventsAccounted(t, client, 0, 3)
}

// Events of a buffer that is dropped after its retries ran out (an outage)
// are dropped too.
func TestEventsOfBufferDroppedAfterRetriesAreCountedAsDropped(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"status":"error/server/backoff"}`))
	}))
	defer server.Close()

	cfg := newDataSetConfig(server.URL, *newBufferSettings(
		buffer_config.WithMaxLifetime(10*time.Millisecond),
		buffer_config.WithPurgeOlderThan(time.Hour),
		buffer_config.WithRetryInitialInterval(buffer_config.MinimalInitialInterval),
		buffer_config.WithRetryRandomizationFactor(0.1),
	), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)

	require.NoError(t, client.AddEvents(threeBundles()))
	waitForBuffersDone(t, client, 1)

	assert.Greater(t, requests.Load(), int32(1), "the buffer was not retried")
	assert.Equal(t, uint64(1), client.Statistics().Buffers.Dropped())
	assertEventsAccounted(t, client, 0, 3)
	require.NoError(t, client.Shutdown())
}

// Only the events of the dropped buffer move: those of a delivered buffer
// stay processed.
func TestOnlyEventsOfDroppedBufferAreCountedAsDropped(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) == 1 {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"status":"error/client/badParam","message":"bad"}`))
			return
		}
		writeSuccess(t, w)
	}))
	defer server.Close()

	cfg := newDataSetConfig(server.URL, *newBufferSettings(
		buffer_config.WithMaxLifetime(10*time.Millisecond),
		buffer_config.WithPurgeOlderThan(time.Hour),
	), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)

	require.NoError(t, client.AddEvents([]*add_events.EventBundle{smallBundle("lost")}))
	waitForBuffersDone(t, client, 1)
	require.NoError(t, client.AddEvents(threeBundles()))
	waitForBuffersDone(t, client, 2)

	s := client.Statistics()
	assert.Equal(t, uint64(1), s.Buffers.Dropped())
	assert.Equal(t, uint64(1), s.Buffers.Processed())
	assertEventsAccounted(t, client, 3, 1)
	require.NoError(t, client.Shutdown())
}

// A buffer dropped while Shutdown runs makes Shutdown count its events as
// dropped during finishing. The error carries the buffer message, which
// replaces the events message, so the events count is read from the log.
func TestShutdownCountsEventsOfBufferDroppedDuringShutdown(t *testing.T) {
	seen := make(chan struct{}, 1)
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		seen <- struct{}{}
		<-release
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"status":"error/client/badParam","message":"bad"}`))
	}))
	defer server.Close()

	cfg := newDataSetConfig(server.URL, *newBufferSettings(
		buffer_config.WithMaxLifetime(10*time.Millisecond),
		buffer_config.WithPurgeOlderThan(time.Hour),
	), *newDataSetServerHostSettings())
	logs := &logRecorder{}
	client, err := NewClient(cfg, &http.Client{}, logs.logger(), nil, nil)
	require.NoError(t, err)

	require.NoError(t, client.AddEvents(threeBundles()))
	<-seen

	done := make(chan error, 1)
	go func() { done <- client.Shutdown() }()
	for !logs.has("Shutting down - BEGIN") { // logged after the snapshots
		runtime.Gosched()
	}
	close(release)

	err = <-done
	assert.ErrorContains(t, err, "some buffers were dropped during finishing - 1")
	assertEventsAccounted(t, client, 0, 3)

	found := false
	for _, e := range logs.entries(t) {
		if e["msg"] == "Shutting down - events were dropped during shutdown" {
			found = true
			assert.Equal(t, float64(3), e["eventsDropped"])
		}
	}
	assert.True(t, found, "Shutdown did not report the dropped events")
}

// The client in the next two tests is not shut down: the counters are set by
// hand, so Shutdown would wait for events that never come.

// The number in "not all events have been processed" is what is still
// waiting, so dropped and broken events are not part of it, and it never
// wraps when a snapshot reads the counters out of order.
func TestEventsWaiting(t *testing.T) {
	cases := []struct {
		name                                 string
		enqueued, processed, dropped, broken uint64
		want                                 uint64
	}{
		{"nothing", 0, 0, 0, 0, 0},
		{"all waiting", 5, 0, 0, 0, 5},
		{"all processed", 5, 5, 0, 0, 0},
		{"dropped and broken are done", 10, 3, 2, 1, 4},
		{"all done without processing", 3, 0, 2, 1, 0},
		{"done read ahead of enqueued", 3, 2, 2, 0, 0},
		{"max values", math.MaxUint64, math.MaxUint64 - 1, 0, 0, 1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			cfg := newDataSetConfig("https://example.com", *newBufferSettings(), *newDataSetServerHostSettings())
			client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
			require.NoError(t, err)
			client.statistics.EventsEnqueuedAdd(c.enqueued)
			client.statistics.EventsProcessedAdd(c.processed)
			client.statistics.EventsDroppedAdd(c.dropped)
			client.statistics.EventsBrokenAdd(c.broken)
			assert.Equal(t, c.want, client.eventsWaiting())
		})
	}
}

func TestBuffersWaiting(t *testing.T) {
	cfg := newDataSetConfig("https://example.com", *newBufferSettings(), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)
	assert.Equal(t, uint64(0), client.buffersWaiting())
	client.statistics.BuffersEnqueuedAdd(10)
	client.statistics.BuffersProcessedAdd(3)
	client.statistics.BuffersDroppedAdd(2)
	client.statistics.BuffersBrokenAdd(1)
	assert.Equal(t, uint64(4), client.buffersWaiting())
	client.statistics.BuffersProcessedAdd(10)
	assert.Equal(t, uint64(0), client.buffersWaiting(), "must not wrap")
}

// Statistics is never nil, also before anything was received or sent, so a
// caller can read it right after NewClient.
func TestStatisticsBeforeAnythingWasProcessed(t *testing.T) {
	cfg := newDataSetConfig("https://example.com", *newBufferSettings(), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)

	s := client.Statistics()
	require.NotNil(t, s)
	assert.Equal(t, uint64(0), s.Events.Enqueued())
	assert.Equal(t, uint64(0), s.Buffers.Enqueued())
	assert.Equal(t, uint64(0), s.Sessions.SessionsActive())
	assert.Equal(t, time.Duration(0), s.Events.ProcessingTime())
	assert.Equal(t, float64(0), s.Transfer.ThroughputBpS())
	assert.NoError(t, client.Shutdown())
}

// Events were received but nothing was sent yet: the counters are visible,
// and the processing time is not negative.
func TestStatisticsBeforeAnythingWasSent(t *testing.T) {
	cfg := newDataSetConfig("https://example.com", *newBufferSettings(), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)

	// a nil bundle is dropped in AddEvents, so nothing reaches a buffer
	require.NoError(t, client.AddEvents([]*add_events.EventBundle{nil}))

	s := client.Statistics()
	require.NotNil(t, s)
	assert.Equal(t, uint64(1), s.Events.Enqueued())
	assert.Equal(t, uint64(1), s.Events.Dropped())
	assert.Equal(t, time.Duration(0), s.Events.ProcessingTime())
	assert.Equal(t, float64(0), s.Transfer.ThroughputBpS())
	assert.NoError(t, client.Shutdown())
}
