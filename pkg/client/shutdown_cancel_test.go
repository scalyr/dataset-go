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
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
	"github.com/scalyr/dataset-go/pkg/buffer_config"
)

// shutdownSlack is how much longer than RetryShutdownTimeout Shutdown may
// take. It covers the backoff steps of Shutdown and a slow CI machine; the bug
// it guards against is a Shutdown or a sender that never returns.
const shutdownSlack = 5 * time.Second

// assertDeadlineDrop checks that Shutdown dropped the one buffer with the one
// event the test sent, counted it, and reported it.
func assertDeadlineDrop(t *testing.T, client *DataSetClient, err error) {
	t.Helper()
	stats := client.statistics
	assert.ErrorContains(t, err, "some buffers were dropped during finishing - 1")
	assert.Equal(t, uint64(1), stats.BuffersDropped())
	assert.Equal(t, uint64(0), stats.BuffersProcessed())
	assert.Equal(t, uint64(1), stats.EventsDropped())
	assert.Equal(t, uint64(0), stats.EventsProcessed())
	assert.Equal(t, stats.EventsEnqueued(), stats.EventsProcessed()+stats.EventsDropped()+stats.EventsBroken())
	assert.Equal(t, stats.BuffersEnqueued(), stats.BuffersProcessed()+stats.BuffersDropped()+stats.BuffersBroken())
	// the sender has returned, so nothing is sent after Shutdown
	select {
	case <-client.mainLoopDone:
	default:
		t.Error("mainLoop is still running after Shutdown returned")
	}
}

// shutdownWithin runs Shutdown and fails the test if it takes longer than
// RetryShutdownTimeout plus shutdownSlack.
func shutdownWithin(t *testing.T, client *DataSetClient) error {
	t.Helper()
	limit := client.Config.BufferSettings.RetryShutdownTimeout + shutdownSlack
	done := make(chan error, 1)
	start := time.Now()
	go func() { done <- client.Shutdown() }()
	select {
	case err := <-done:
		assert.Less(t, time.Since(start), limit)
		return err
	case <-time.After(limit):
		t.Fatalf("Shutdown did not return within %s", limit)
		return nil
	}
}

// A server that accepts the request and never answers, with an http.Client
// without a timeout: Shutdown cancels the request at its deadline, drops the
// buffer and reports it.
func TestShutdownCancelsHangingRequest(t *testing.T) {
	seen := make(chan struct{}, 1)
	cancelled := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		// net/http notices a closed connection only once the body is read
		_, _ = io.Copy(io.Discard, r.Body)
		seen <- struct{}{}
		<-r.Context().Done()
		cancelled <- struct{}{}
	}))
	defer server.Close()

	cfg := newDataSetConfig(server.URL, *newBufferSettings(
		buffer_config.WithMaxLifetime(10*time.Millisecond),
		buffer_config.WithPurgeOlderThan(time.Hour),
		buffer_config.WithRetryShutdownTimeout(buffer_config.MinimalRetryShutdownTimeout),
	), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)

	require.NoError(t, client.AddEvents([]*add_events.EventBundle{smallBundle("hanging")}))
	<-seen

	err = shutdownWithin(t, client)
	assertDeadlineDrop(t, client, err)
	select {
	case <-cancelled:
	case <-time.After(shutdownSlack):
		t.Fatal("the server did not see the request cancelled")
	}
}

// retryingServer answers every request with 503, with the given Retry-After
// header when it is not empty, and counts the requests.
func retryingServer(t *testing.T, retryAfter string) (*httptest.Server, *atomic.Int32, chan struct{}) {
	t.Helper()
	var requests atomic.Int32
	seen := make(chan struct{}, 100)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		if retryAfter != "" {
			w.Header().Set("Retry-After", retryAfter)
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"status":"error/server/backoff","message":"busy"}`))
		seen <- struct{}{}
	}))
	t.Cleanup(server.Close)
	return server, &requests, seen
}

// Retry-After asks the client to wait for an hour. Shutdown interrupts that
// sleep at its deadline instead of returning while the sender sleeps on.
func TestShutdownInterruptsRetryAfterSleep(t *testing.T) {
	server, requests, seen := retryingServer(t, "3600")

	cfg := newDataSetConfig(server.URL, *newBufferSettings(
		buffer_config.WithMaxLifetime(10*time.Millisecond),
		buffer_config.WithPurgeOlderThan(time.Hour),
		buffer_config.WithRetryMaxElapsedTime(2*time.Hour),
		buffer_config.WithRetryShutdownTimeout(buffer_config.MinimalRetryShutdownTimeout),
	), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)

	require.NoError(t, client.AddEvents([]*add_events.EventBundle{smallBundle("retry-after")}))
	<-seen

	err = shutdownWithin(t, client)
	assertDeadlineDrop(t, client, err)
	assert.Equal(t, int32(1), requests.Load())
}

// Without Retry-After the client waits for the backoff, here an hour. Shutdown
// interrupts that sleep too.
func TestShutdownInterruptsBackoffSleep(t *testing.T) {
	server, requests, seen := retryingServer(t, "")

	cfg := newDataSetConfig(server.URL, *newBufferSettings(
		buffer_config.WithMaxLifetime(10*time.Millisecond),
		buffer_config.WithPurgeOlderThan(time.Hour),
		buffer_config.WithRetryInitialInterval(time.Hour),
		buffer_config.WithRetryMaxInterval(time.Hour),
		buffer_config.WithRetryMaxElapsedTime(2*time.Hour),
		buffer_config.WithRetryRandomizationFactor(0.001),
		buffer_config.WithRetryShutdownTimeout(buffer_config.MinimalRetryShutdownTimeout),
	), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)

	require.NoError(t, client.AddEvents([]*add_events.EventBundle{smallBundle("backoff")}))
	<-seen

	err = shutdownWithin(t, client)
	assertDeadlineDrop(t, client, err)
	assert.Equal(t, int32(1), requests.Load())
}

// A server that answers: Shutdown sends everything before the deadline, drops
// nothing, and only then cancels the context, which no request uses any more.
func TestShutdownWithHealthyServerDropsNothing(t *testing.T) {
	rec := &oversizedRecorder{}
	server := httptest.NewServer(rec.handler(t))
	defer server.Close()

	cfg := newDataSetConfig(server.URL, *newBufferSettings(), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)
	require.NoError(t, client.AddEvents([]*add_events.EventBundle{
		bundleForHost("host-1", "one"),
		bundleForHost("host-2", "two"),
	}))

	require.NoError(t, shutdownWithin(t, client))
	stats := client.statistics
	assert.Equal(t, uint64(2), stats.EventsProcessed())
	assert.Equal(t, uint64(0), stats.EventsDropped())
	assert.Equal(t, uint64(0), stats.BuffersDropped())
	assert.Error(t, client.sendCtx.Err(), "Shutdown must cancel the send context")
	rec.mu.Lock()
	defer rec.mu.Unlock()
	assert.ElementsMatch(t, []string{"one", "two"}, rec.messages)
}

// A client that never got an event shuts down at once and without an error.
func TestShutdownWithoutEventsReturnsAtOnce(t *testing.T) {
	cfg := newDataSetConfig("https://example.com", *newBufferSettings(), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)

	start := time.Now()
	require.NoError(t, client.Shutdown())
	assert.Less(t, time.Since(start), cfg.BufferSettings.RetryShutdownTimeout)
	<-client.mainLoopDone
}

// A buffer that reaches the sender after the context was cancelled is dropped
// without a request, and does not put the client into the error state: the
// drop is the client's decision, not a failure of the server.
func TestBufferAfterCancelIsDroppedWithoutRequest(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		_, _ = w.Write([]byte(`{"status":"success"}`))
	}))
	defer server.Close()

	cfg := newDataSetConfig(server.URL, *newBufferSettings(), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)

	bundle := smallBundle("late")
	event := NewEventWithMeta(bundle, cfg.BufferSettings.GroupBy, client.serverHost, false)
	buf := client.newBufferForEvents("late-session", &event.SessionInfo)
	_, err = buf.AddBundle(event.EventBundle)
	require.NoError(t, err)

	client.cancelSend()
	client.statistics.EventsEnqueuedAdd(1)
	client.publishBuffer(buf, client.acquireSendGate("late-session"))
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	deadline := time.After(10 * time.Second)
	for client.statistics.BuffersDropped() == 0 {
		select {
		case <-tick.C:
		case <-deadline:
			t.Fatal("the buffer was not dropped")
		}
	}

	assert.Equal(t, int32(0), requests.Load())
	assert.Equal(t, uint64(1), client.statistics.EventsDropped())
	assert.Equal(t, uint64(0), client.statistics.EventsProcessed())
	assert.NoError(t, client.LastError())
	assert.Equal(t, uint32(0), client.LastHttpStatus.Load())
	shouldReject, _ := client.isInErrorState()
	assert.False(t, shouldReject)
	// dropped before Shutdown started, so Shutdown does not report it
	require.NoError(t, client.Shutdown())
}

// Two sessions against a server that never answers, sent one at a time: the
// first buffer is in flight, the second waits in publishBuffer behind it. At the deadline
// Shutdown cancels the first request, drops the second buffer without sending
// it, and reports both.
func TestShutdownDropsEveryPendingBuffer(t *testing.T) {
	var requests atomic.Int32
	seen := make(chan struct{}, 10)
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		seen <- struct{}{}
		<-r.Context().Done()
	}))
	defer server.Close()

	cfg := newDataSetConfig(server.URL, *newBufferSettings(
		buffer_config.WithMaxLifetime(10*time.Millisecond),
		buffer_config.WithPurgeOlderThan(time.Hour),
		buffer_config.WithMaxParallelOutgoing(1),
		buffer_config.WithRetryShutdownTimeout(buffer_config.MinimalRetryShutdownTimeout),
	), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)

	require.NoError(t, client.AddEvents([]*add_events.EventBundle{
		bundleForHost("host-1", "one"),
		bundleForHost("host-2", "two"),
	}))
	<-seen
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	wait := time.After(10 * time.Second)
	for client.statistics.BuffersEnqueued() < 2 {
		select {
		case <-tick.C:
		case <-wait:
			t.Fatal("the second buffer was not published")
		}
	}

	err = shutdownWithin(t, client)
	stats := client.statistics
	assert.ErrorContains(t, err, "some buffers were dropped during finishing - 2")
	assert.Equal(t, uint64(2), stats.BuffersDropped())
	assert.Equal(t, uint64(2), stats.EventsDropped())
	assert.Equal(t, uint64(0), stats.EventsProcessed())
	assert.Equal(t, stats.EventsEnqueued(), stats.EventsProcessed()+stats.EventsDropped()+stats.EventsBroken())
	assert.Equal(t, stats.BuffersEnqueued(), stats.BuffersProcessed()+stats.BuffersDropped()+stats.BuffersBroken())
	// the second buffer was dropped without a request
	assert.Equal(t, int32(1), requests.Load())
}

// ctxIgnoringTransport blocks every round trip until release is closed,
// whatever happens to the request's context.
type ctxIgnoringTransport struct{ seen, release chan struct{} }

func (tr *ctxIgnoringTransport) RoundTrip(_ *http.Request) (*http.Response, error) {
	tr.seen <- struct{}{}
	<-tr.release
	return nil, errors.New("released")
}

// A caller-supplied transport that ignores the request context cannot make
// Shutdown hang: it gives up on the sender shortly after the cancel and says
// so, and the buffer still in flight is reported as not processed.
func TestShutdownBoundedWhenTransportIgnoresContext(t *testing.T) {
	tr := &ctxIgnoringTransport{seen: make(chan struct{}, 1), release: make(chan struct{})}
	release := sync.OnceFunc(func() { close(tr.release) })
	t.Cleanup(release)

	cfg := newDataSetConfig("https://example.invalid", *newBufferSettings(
		buffer_config.WithMaxLifetime(10*time.Millisecond),
		buffer_config.WithPurgeOlderThan(time.Hour),
		buffer_config.WithRetryShutdownTimeout(buffer_config.MinimalRetryShutdownTimeout),
	), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{Transport: tr}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)

	require.NoError(t, client.AddEvents([]*add_events.EventBundle{smallBundle("stuck")}))
	<-tr.seen

	err = shutdownWithin(t, client)
	require.ErrorIs(t, err, errSenderDidNotStop)
	assert.ErrorContains(t, err, "not all buffers have been processed - 1")
	select {
	case <-client.mainLoopDone:
		t.Fatal("mainLoop returned although the transport is still blocked")
	default:
	}

	// once the transport returns, the sender counts the buffer as dropped
	// and stops
	release()
	select {
	case <-client.mainLoopDone:
	case <-time.After(shutdownSlack):
		t.Fatal("mainLoop did not return after the transport was released")
	}
	stats := client.statistics
	assert.Equal(t, uint64(1), stats.BuffersDropped())
	assert.Equal(t, uint64(1), stats.EventsDropped())
	assert.Equal(t, stats.EventsEnqueued(), stats.EventsProcessed()+stats.EventsDropped()+stats.EventsBroken())
}
