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

package client

import (
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
	"github.com/scalyr/dataset-go/pkg/buffer_config"
)

// noMoreWithin is how long a test waits to see that a request does not
// arrive. Proving a negative needs a wait. A request that should be held back
// arrives within milliseconds when it is not, so this is ample.
const noMoreWithin = 300 * time.Millisecond

// gateServer holds every request until release is closed, and records how
// many requests are in flight at once, in total and per session.
type gateServer struct {
	*httptest.Server
	arrived     chan string // the session of every request, when it arrives
	release     chan struct{}
	releaseOnce sync.Once
	// free is how many of the first requests are answered at once
	free atomic.Int32

	mu            sync.Mutex
	inFlight      int
	maxInFlight   int
	perSession    map[string]int
	sessionReused int // a request arrived while its session had one in flight
	requests      int
}

func newGateServer(t *testing.T) *gateServer {
	t.Helper()
	gs := &gateServer{
		arrived:    make(chan string, 10_000),
		release:    make(chan struct{}),
		perSession: map[string]int{},
	}
	gs.Server = httptest.NewServer(http.HandlerFunc(gs.handle))
	// cleanups run last in, first out: release the handlers, then close
	t.Cleanup(gs.Close)
	t.Cleanup(gs.open)
	return gs
}

func (gs *gateServer) handle(w http.ResponseWriter, r *http.Request) {
	session := requestSession(r)
	gs.mu.Lock()
	gs.requests++
	gs.inFlight++
	gs.maxInFlight = max(gs.maxInFlight, gs.inFlight)
	if gs.perSession[session] > 0 {
		gs.sessionReused++
	}
	gs.perSession[session]++
	gs.mu.Unlock()
	gs.arrived <- session

	if gs.free.Add(-1) < 0 {
		select {
		case <-gs.release:
		case <-r.Context().Done():
		}
	}

	gs.mu.Lock()
	gs.inFlight--
	gs.perSession[session]--
	gs.mu.Unlock()
	if r.Context().Err() == nil {
		_, _ = w.Write([]byte(`{"status":"success","bytesCharged":42}`))
	}
}

// open lets every held request and every later one answer.
func (gs *gateServer) open() { gs.releaseOnce.Do(func() { close(gs.release) }) }

// waitArrivals waits until n more requests have arrived and returns their sessions.
func (gs *gateServer) waitArrivals(t *testing.T, n int) []string {
	t.Helper()
	sessions := make([]string, 0, n)
	timeout := time.After(10 * time.Second)
	for len(sessions) < n {
		select {
		case s := <-gs.arrived:
			sessions = append(sessions, s)
		case <-timeout:
			t.Fatalf("only %d of %d requests arrived", len(sessions), n)
		}
	}
	return sessions
}

// assertNoArrival checks that no more request arrives for a while.
func (gs *gateServer) assertNoArrival(t *testing.T, why string) {
	t.Helper()
	select {
	case s := <-gs.arrived:
		t.Errorf("%s: a request of session %s arrived", why, s)
	case <-time.After(noMoreWithin):
	}
}

func (gs *gateServer) stats() (maxInFlight, sessionReused, requests int) {
	gs.mu.Lock()
	defer gs.mu.Unlock()
	return gs.maxInFlight, gs.sessionReused, gs.requests
}

func requestSession(r *http.Request) string {
	gz, err := gzip.NewReader(r.Body)
	if err != nil {
		return "unreadable: " + err.Error()
	}
	body, err := io.ReadAll(gz)
	if err != nil {
		return "unreadable: " + err.Error()
	}
	var req add_events.AddEventsRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return "unparsable: " + err.Error()
	}
	return req.Session
}

// parallelClient creates a client whose sessions are the values of the "s"
// attribute, and whose buffers are sent 20 ms after their first event.
func parallelClient(t *testing.T, url string, parallel int, opts ...buffer_config.DataSetBufferSettingsOption) *DataSetClient {
	t.Helper()
	settings := newBufferSettings(append([]buffer_config.DataSetBufferSettingsOption{
		buffer_config.WithMaxLifetime(20 * time.Millisecond),
		buffer_config.WithPurgeOlderThan(time.Minute),
		buffer_config.WithGroupBy([]string{"s"}),
		buffer_config.WithMaxParallelOutgoing(parallel),
		buffer_config.WithRetryShutdownTimeout(10 * time.Second),
	}, opts...)...)
	require.Equal(t, parallel, settings.MaxParallelOutgoing)
	cfg := newDataSetConfig(url, *settings, *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, zap.NewNop(), nil, nil)
	require.NoError(t, err)
	return client
}

// sessionEvents returns one event for each of sessions s0, s1, ...
func sessionEvents(sessions int, message string) []*add_events.EventBundle {
	bundles := make([]*add_events.EventBundle, sessions)
	for i := range bundles {
		bundles[i] = &add_events.EventBundle{
			Event:  &add_events.Event{Thread: "T", Sev: 3, Ts: "0", Attrs: map[string]interface{}{"s": fmt.Sprintf("s%d", i), "message": message}},
			Thread: &add_events.Thread{Id: "T", Name: "thread"},
		}
	}
	return bundles
}

func assertCounted(t *testing.T, client *DataSetClient) {
	t.Helper()
	client.sendGatesMu.Lock()
	assert.Empty(t, client.sendGates, "a session gate outlived its buffers")
	client.sendGatesMu.Unlock()
	stats := client.statistics
	assert.Equal(t, stats.EventsEnqueued(), stats.EventsProcessed()+stats.EventsDropped()+stats.EventsBroken())
	assert.Equal(t, stats.BuffersEnqueued(), stats.BuffersProcessed()+stats.BuffersDropped()+stats.BuffersBroken())
}

// Buffers of different sessions are sent in parallel, up to
// MaxParallelOutgoing at a time, so one slow session does not hold up the
// others. Every buffer is still sent.
func TestMaxParallelOutgoingSendsSessionsInParallel(t *testing.T) {
	const parallel, sessions = 4, 10
	server := newGateServer(t)
	client := parallelClient(t, server.URL, parallel)

	require.NoError(t, client.AddEvents(sessionEvents(sessions, "parallel")))
	first := server.waitArrivals(t, parallel)
	assert.Len(t, uniq(first), parallel, "the requests in flight belong to different sessions")
	server.assertNoArrival(t, "more than MaxParallelOutgoing requests in flight")

	server.open()
	server.waitArrivals(t, sessions-parallel)
	require.NoError(t, client.Shutdown())

	maxInFlight, reused, requests := server.stats()
	assert.Equal(t, parallel, maxInFlight)
	assert.Zero(t, reused, "a session had two requests in flight")
	assert.Equal(t, sessions, requests)
	assert.Equal(t, uint64(sessions), client.statistics.EventsProcessed())
	assert.Equal(t, uint64(sessions), client.statistics.BuffersProcessed())
	assertCounted(t, client)
}

// DataSet accepts one request at a time per session (D1 in ARCHITECTURE.md).
// While a buffer of a session is in flight, the next buffer of that session
// waits, both when it is full and when its MaxLifetime passes, even though
// other senders are free.
func TestMaxParallelOutgoingOneRequestPerSession(t *testing.T) {
	server := newGateServer(t)
	client := parallelClient(t, server.URL, 8)

	require.NoError(t, client.AddEvents(sessionEvents(1, "first")))
	server.waitArrivals(t, 1)

	// MaxLifetime passes for a small buffer, then buffers fill up: about
	// three buffers of 5 MB. AddEvents may block until the first request is
	// answered, as the session does not take events while its full buffer
	// waits.
	big := strings.Repeat("x", 1024*1024)
	added := make(chan error, 1)
	go func() {
		err := client.AddEvents(sessionEvents(1, "second"))
		for i := 0; err == nil && i < 15; i++ {
			err = client.AddEvents(sessionEvents(1, big))
		}
		added <- err
	}()
	server.assertNoArrival(t, "a second request of the session while the first is in flight")

	server.open()
	require.NoError(t, <-added)
	require.NoError(t, client.Shutdown())

	maxInFlight, reused, requests := server.stats()
	assert.Equal(t, 1, maxInFlight)
	assert.Zero(t, reused, "the session had two requests in flight")
	assert.GreaterOrEqual(t, requests, 3, "the big events need more than one buffer")
	assert.Equal(t, uint64(17), client.statistics.EventsProcessed())
	assert.Zero(t, client.statistics.EventsDropped())
	assertCounted(t, client)
}

// With MaxParallelOutgoing 1 the client sends one buffer at a time, as it did
// before the setting had an effect.
func TestMaxParallelOutgoingOneIsSerial(t *testing.T) {
	const sessions = 4
	server := newGateServer(t)
	client := parallelClient(t, server.URL, 1)

	require.NoError(t, client.AddEvents(sessionEvents(sessions, "serial")))
	server.waitArrivals(t, 1)
	server.assertNoArrival(t, "a second request while one is in flight")

	server.open()
	server.waitArrivals(t, sessions-1)
	require.NoError(t, client.Shutdown())

	maxInFlight, _, requests := server.stats()
	assert.Equal(t, 1, maxInFlight)
	assert.Equal(t, sessions, requests)
	assert.Equal(t, uint64(sessions), client.statistics.BuffersProcessed())
	assertCounted(t, client)
}

// Shutdown waits for every sender. When they all hang on a server that never
// answers, Shutdown cancels them at its deadline, drops and counts the buffers
// in flight and the ones still waiting, and returns only after every sender
// has returned.
func TestMaxParallelOutgoingShutdownWithHangingServer(t *testing.T) {
	const parallel, sessions = 3, 7
	server := newGateServer(t)
	client := parallelClient(t, server.URL, parallel,
		buffer_config.WithRetryShutdownTimeout(buffer_config.MinimalRetryShutdownTimeout))

	require.NoError(t, client.AddEvents(sessionEvents(sessions, "hang")))
	server.waitArrivals(t, parallel)

	err := shutdownWithin(t, client)

	assert.ErrorContains(t, err, fmt.Sprintf("some buffers were dropped during finishing - %d", sessions))
	stats := client.statistics
	assert.Equal(t, uint64(sessions), stats.BuffersDropped())
	assert.Equal(t, uint64(sessions), stats.EventsDropped())
	assert.Zero(t, stats.EventsProcessed())
	assertCounted(t, client)
	select {
	case <-client.mainLoopDone:
	default:
		t.Error("mainLoop is still running after Shutdown returned")
	}
	maxInFlight, reused, _ := server.stats()
	assert.Equal(t, parallel, maxInFlight)
	assert.Zero(t, reused)
}

// An event can reach a session after it decided to purge: a Pub the session
// manager had already started is drained, and its buffer is sent after the
// session goroutine has returned. The next event for the key opens a new
// session, which must not send while that buffer is still in flight (D1).
func TestSessionReopenedAfterPurgeWaitsForTheDrainedBuffer(t *testing.T) {
	server := newGateServer(t)
	server.free.Store(1) // the first buffer is answered, later ones are held
	client := parallelClient(t, server.URL, 4, buffer_config.WithPurgeOlderThan(60*time.Millisecond))

	var (
		once      sync.Once
		racingErr = make(chan error, 1)
		baseline  atomic.Uint64
	)
	client.beforePurgeHook = func(string) {
		once.Do(func() {
			if !pollUntil(t, 10*time.Second, func() bool { return baseline.Load() > 0 }) {
				t.Error("the first AddEvents did not return")
				return
			}
			enqueued := baseline.Load()
			go func() { racingErr <- client.AddEvents(sessionEvents(1, "during purge")) }()
			// counted only after the session manager has taken the Pub
			if !pollUntil(t, 10*time.Second, func() bool {
				return client.statistics.EventsEnqueued() > enqueued
			}) {
				t.Error("the racing AddEvents never reached the session manager")
			}
		})
	}

	require.NoError(t, client.AddEvents(sessionEvents(1, "before purge")))
	baseline.Store(client.statistics.EventsEnqueued())
	// "before purge" is answered, the drained "during purge" is held
	server.waitArrivals(t, 2)
	require.NoError(t, <-racingErr)

	require.NoError(t, client.AddEvents(sessionEvents(1, "after purge")))
	server.assertNoArrival(t, "the reopened session sent while the drained buffer was in flight")

	server.open()
	server.waitArrivals(t, 1)
	require.NoError(t, client.Shutdown())

	_, reused, requests := server.stats()
	assert.Zero(t, reused, "the session had two requests in flight")
	assert.Equal(t, 3, requests)
	assert.Equal(t, uint64(3), client.statistics.EventsProcessed())
	assertCounted(t, client)
}

func uniq(values []string) map[string]struct{} {
	set := make(map[string]struct{}, len(values))
	for _, v := range values {
		set[v] = struct{}{}
	}
	return set
}

// A gate is free again once its buffer is released, and the map holds only
// sessions with a buffer in flight or waiting.
func TestSendGate(t *testing.T) {
	client := &DataSetClient{sendGates: map[string]*sendGate{}}

	held := client.acquireSendGate("a")
	assert.Nil(t, client.tryAcquireSendGate("a"), "the slot of a is taken")
	other := client.tryAcquireSendGate("b")
	require.NotNil(t, other, "sessions do not share a gate")
	assert.Len(t, client.sendGates, 2)

	waited := make(chan *sendGate)
	go func() { waited <- client.acquireSendGate("a") }()
	select {
	case <-waited:
		t.Fatal("acquired the slot of a while it was held")
	case <-time.After(noMoreWithin):
	}
	client.releaseSendGate(held)
	next := <-waited
	assert.Same(t, held, next, "the waiter used the same gate")

	client.releaseSendGate(next)
	client.releaseSendGate(other)
	assert.Empty(t, client.sendGates)
	again := client.tryAcquireSendGate("a")
	require.NotNil(t, again)
	client.releaseSendGate(again)
	assert.Empty(t, client.sendGates)
}

// The Retry-After the server gives one session holds for the others: a
// sender already retrying another session waits for it too, instead of its
// own shorter backoff.
func TestRetryHonoursRetryAfterOfAnotherSession(t *testing.T) {
	const retryAfter = 5 * time.Second
	var (
		mu       sync.Mutex
		first    string
		limitAt  time.Time
		retryAt  time.Time
		attempts = map[string]int{}
		client   *DataSetClient
	)
	bothIn := make(chan struct{})
	var bothOnce sync.Once
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		session := requestSession(r)
		mu.Lock()
		attempts[session]++
		n := attempts[session]
		if first == "" {
			first = session
		}
		isFirst := session == first
		if !isFirst && n == 2 && retryAt.IsZero() {
			retryAt = time.Now()
		}
		if len(attempts) == 2 {
			bothOnce.Do(func() { close(bothIn) })
		}
		mu.Unlock()

		switch {
		case isFirst && n == 1:
			// the other session's first request is in flight
			<-bothIn
			mu.Lock()
			limitAt = time.Now()
			mu.Unlock()
			w.Header().Set("Retry-After", "5")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"status":"error/server/backoff","message":"slow down"}`))
		case !isFirst && n == 1:
			// answer only once the client knows it has to wait
			for !client.RetryAfter().After(time.Now()) {
				select {
				case <-r.Context().Done():
					return
				case <-time.After(time.Millisecond):
				}
			}
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"status":"error/server","message":"unavailable"}`))
		default:
			_, _ = w.Write([]byte(`{"status":"success"}`))
		}
	}))
	t.Cleanup(server.Close)
	client = parallelClient(t, server.URL, 4,
		buffer_config.WithRetryInitialInterval(time.Second),
		buffer_config.WithRetryMaxInterval(time.Second),
		buffer_config.WithRetryMaxElapsedTime(20*time.Second),
		buffer_config.WithRetryShutdownTimeout(30*time.Second),
	)

	require.NoError(t, client.AddEvents(sessionEvents(2, "retry-after")))
	waitFor(t, "the second session was never retried", 20*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return !retryAt.IsZero()
	})
	require.NoError(t, client.Shutdown())

	mu.Lock()
	defer mu.Unlock()
	assert.GreaterOrEqual(t, retryAt.Sub(limitAt), retryAfter-time.Second,
		"the second session retried before the Retry-After of the first one")
	assert.Equal(t, uint64(2), client.statistics.EventsProcessed())
	assertCounted(t, client)
}
