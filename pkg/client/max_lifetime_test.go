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
	"compress/gzip"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
	"github.com/scalyr/dataset-go/pkg/buffer"
	"github.com/scalyr/dataset-go/pkg/buffer_config"
)

// lifetimeRequest is a request received by lifetimeServer: when it arrived,
// and the "at" attribute of each of its events, the time it was added.
type lifetimeRequest struct {
	arrived time.Time
	added   []time.Time
}

// lifetimeServer accepts every request and records when it arrived.
type lifetimeServer struct {
	*httptest.Server
	arrived chan lifetimeRequest
}

func newLifetimeServer(t *testing.T) *lifetimeServer {
	t.Helper()
	ls := &lifetimeServer{arrived: make(chan lifetimeRequest, 10_000)}
	ls.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got := lifetimeRequest{arrived: time.Now()}
		var req add_events.AddEventsRequest
		gz, err := gzip.NewReader(r.Body)
		if assert.NoError(t, err) {
			body, err := io.ReadAll(gz)
			assert.NoError(t, err)
			assert.NoError(t, json.Unmarshal(body, &req))
		}
		for _, ev := range req.Events {
			at, ok := ev.Attrs["at"].(string)
			if assert.True(t, ok, "event without at: %v", ev.Attrs) {
				ts, err := time.Parse(time.RFC3339Nano, at)
				assert.NoError(t, err)
				got.added = append(got.added, ts)
			}
		}
		ls.arrived <- got
		_, _ = w.Write([]byte(`{"status":"success","bytesCharged":42}`))
	}))
	t.Cleanup(ls.Close)
	return ls
}

// next waits for the next request.
func (ls *lifetimeServer) next(t *testing.T) lifetimeRequest {
	t.Helper()
	select {
	case r := <-ls.arrived:
		return r
	case <-time.After(10 * time.Second):
		t.Fatal("no request arrived")
		return lifetimeRequest{}
	}
}

// received returns the requests that have arrived so far.
func (ls *lifetimeServer) received() []lifetimeRequest {
	var got []lifetimeRequest
	for {
		select {
		case r := <-ls.arrived:
			got = append(got, r)
		default:
			return got
		}
	}
}

func lifetimeClient(t *testing.T, url string, lifetime time.Duration) *DataSetClient {
	t.Helper()
	settings := newBufferSettings(
		buffer_config.WithMaxLifetime(lifetime),
		buffer_config.WithPurgeOlderThan(time.Minute),
	)
	require.Equal(t, lifetime, settings.MaxLifetime)
	client, err := NewClient(newDataSetConfig(url, *settings, *newDataSetServerHostSettings()), &http.Client{}, zap.NewNop(), nil, nil)
	require.NoError(t, err)
	return client
}

// addStamped adds one event to the only session, stamped with the time it
// was added.
func addStamped(t *testing.T, client *DataSetClient) time.Time {
	t.Helper()
	return addStampedPadded(t, client, "")
}

// addStampedPadded is addStamped with a "pad" attribute, to make the event
// large.
func addStampedPadded(t *testing.T, client *DataSetClient, pad string) time.Time {
	t.Helper()
	now := time.Now()
	attrs := map[string]interface{}{"at": now.Format(time.RFC3339Nano)}
	if pad != "" {
		attrs["pad"] = pad
	}
	require.NoError(t, client.AddEvents([]*add_events.EventBundle{{
		Event:  &add_events.Event{Thread: "T", Sev: 3, Ts: "0", Attrs: attrs},
		Thread: &add_events.Thread{Id: "T", Name: "thread"},
	}}))
	return now
}

// stream adds an event every interval until it has added n, and returns the
// requests that arrived while it was adding.
func stream(t *testing.T, client *DataSetClient, server *lifetimeServer, n int, interval time.Duration) []lifetimeRequest {
	t.Helper()
	pace := time.NewTicker(interval)
	defer pace.Stop()
	for i := 0; i < n; i++ {
		addStamped(t, client)
		<-pace.C
	}
	return server.received()
}

// assertEveryEventOnce checks that the requests hold n events, none of them
// twice, and that no request is empty.
func assertEveryEventOnce(t *testing.T, requests []lifetimeRequest, n int) {
	t.Helper()
	seen := make(map[time.Time]bool, n)
	for _, r := range requests {
		assert.NotEmpty(t, r.added, "an empty buffer was sent")
		for _, at := range r.added {
			assert.False(t, seen[at], "event added at %s was sent twice", at)
			seen[at] = true
		}
	}
	assert.Len(t, seen, n)
}

// MaxLifetime is the maximum age of a buffer, measured from its first event
// (I2.3). A session that gets an event more often than MaxLifetime still sends
// its buffer when it is MaxLifetime old, and does not wait until the buffer is
// full.
func TestMaxLifetimeIsMeasuredFromTheFirstEvent(t *testing.T) {
	const lifetime = 100 * time.Millisecond
	const events, interval = 120, 10 * time.Millisecond
	server := newLifetimeServer(t)
	client := lifetimeClient(t, server.URL, lifetime)

	during := stream(t, client, server, events, interval)
	require.NoError(t, client.Shutdown())
	all := append(during, server.received()...)

	// the stream takes 12 lifetimes, so about 12 buffers are sent while it
	// runs; a loaded machine sends fewer, but never none
	assert.GreaterOrEqual(t, len(during), 4, "buffers sent during a stream of %d events every %s", events, interval)
	assertEveryEventOnce(t, all, events)
	// the bounds leave room for a slow machine; a session whose ticker
	// restarts with every event keeps one buffer for the whole stream, 1.2 s
	for i, r := range during {
		if len(r.added) == 0 {
			continue // reported by assertEveryEventOnce
		}
		first, last := r.added[0], r.added[len(r.added)-1]
		assert.Less(t, last.Sub(first), 3*lifetime, "request %d: its events span", i)
		assert.Less(t, r.arrived.Sub(first), 5*lifetime, "request %d: age of its first event when it arrived", i)
	}
	assertCounted(t, client)
}

// A single event is sent once MaxLifetime has passed since it was added, not
// earlier, and a session that is idle afterwards sends nothing more: the ticks
// that find an empty buffer send no request.
func TestMaxLifetimeSingleEventThenIdle(t *testing.T) {
	const lifetime = 50 * time.Millisecond
	server := newLifetimeServer(t)
	client := lifetimeClient(t, server.URL, lifetime)

	added := addStamped(t, client)
	r := server.next(t)
	assert.GreaterOrEqual(t, r.arrived.Sub(added), lifetime, "sent before MaxLifetime passed")
	assert.Len(t, r.added, 1)

	// six more ticks of an empty buffer
	select {
	case extra := <-server.arrived:
		t.Errorf("an idle session sent a request with %d events", len(extra.added))
	case <-time.After(6 * lifetime):
	}
	require.NoError(t, client.Shutdown())
	assert.Empty(t, server.received(), "Shutdown sent an empty buffer")
	assert.Equal(t, uint64(1), client.statistics.BuffersProcessed())
	assertCounted(t, client)
}

// Each new buffer gets a full MaxLifetime: after a buffer is sent, the age of
// the next one starts at its first event, not at the previous tick.
func TestMaxLifetimeRestartsWithTheNextBuffer(t *testing.T) {
	const lifetime = 50 * time.Millisecond
	server := newLifetimeServer(t)
	client := lifetimeClient(t, server.URL, lifetime)

	for i := 0; i < 3; i++ {
		// add the event in the middle between two ticks of the previous
		// buffer, so a ticker that was not restarted would send it early
		added := addStamped(t, client)
		r := server.next(t)
		assert.GreaterOrEqual(t, r.arrived.Sub(added), lifetime, "buffer %d sent before MaxLifetime passed", i)
		assert.Len(t, r.added, 1)
		time.Sleep(lifetime / 2)
	}
	require.NoError(t, client.Shutdown())
	assertCounted(t, client)
}

// An event that does not fit sends the buffer and starts a new one, which
// gets a full MaxLifetime from that event, not what was left of the old
// buffer's.
func TestMaxLifetimeRestartsWhenAnEventDoesNotFit(t *testing.T) {
	const lifetime = 2 * time.Second
	server := newLifetimeServer(t)
	client := lifetimeClient(t, server.URL, lifetime)
	// each is below ShouldSentBufferSize, both are above LimitBufferSize
	pad := strings.Repeat("x", 3*1024*1024)
	require.Less(t, len(pad), buffer.ShouldSentBufferSize)
	require.Greater(t, 2*len(pad), buffer.LimitBufferSize)

	addStampedPadded(t, client, pad)
	// A ticker left running from the first event would send the second
	// buffer half a MaxLifetime after its first event, plus the time the
	// first event took to process. The first buffer must be sent by then, or
	// the send gate skips that tick and the next one comes a MaxLifetime
	// later; 3 MB events take a few hundred milliseconds under -race, so
	// MaxLifetime is long.
	time.Sleep(lifetime / 2)
	second := addStampedPadded(t, client, pad)

	first := server.next(t)
	assert.Len(t, first.added, 1, "the full buffer is sent when the event does not fit")
	r := server.next(t)
	require.Len(t, r.added, 1)
	assert.True(t, r.added[0].Equal(second))
	// the ticker restarts after the second event is processed, and a timer
	// never fires early; both times are monotonic
	assert.GreaterOrEqual(t, r.arrived.Sub(second), lifetime, "the new buffer was sent before MaxLifetime passed")

	require.NoError(t, client.Shutdown())
	assert.Empty(t, server.received())
	assertCounted(t, client)
}

// Events that arrive exactly every MaxLifetime meet the tick of their buffer:
// either the tick or the event is handled first. Either way every event is
// sent once and no empty buffer is sent, and the buffers are still sent while
// the events keep coming.
func TestMaxLifetimeEventsAtTheTick(t *testing.T) {
	const lifetime = 30 * time.Millisecond
	const events = 20
	server := newLifetimeServer(t)
	client := lifetimeClient(t, server.URL, lifetime)

	during := stream(t, client, server, events, lifetime)
	require.NoError(t, client.Shutdown())

	assert.GreaterOrEqual(t, len(during), 3, "buffers sent during a stream with an event every MaxLifetime")
	assertEveryEventOnce(t, append(during, server.received()...), events)
	assertCounted(t, client)
}

// Sessions keep their own age: a busy session does not hold back or speed up
// the buffer of a quiet one.
func TestMaxLifetimePerSession(t *testing.T) {
	const lifetime = 60 * time.Millisecond
	server := newLifetimeServer(t)
	settings := newBufferSettings(
		buffer_config.WithMaxLifetime(lifetime),
		buffer_config.WithPurgeOlderThan(time.Minute),
		buffer_config.WithGroupBy([]string{"s"}),
	)
	client, err := NewClient(newDataSetConfig(server.URL, *settings, *newDataSetServerHostSettings()), &http.Client{}, zap.NewNop(), nil, nil)
	require.NoError(t, err)

	add := func(session string) time.Time {
		now := time.Now()
		require.NoError(t, client.AddEvents([]*add_events.EventBundle{{
			Event:  &add_events.Event{Thread: "T", Sev: 3, Ts: "0", Attrs: map[string]interface{}{"s": session, "at": now.Format(time.RFC3339Nano)}},
			Thread: &add_events.Thread{Id: "T", Name: "thread"},
		}}))
		return now
	}

	quiet := add("quiet")
	pace := time.NewTicker(lifetime / 6)
	defer pace.Stop()
	var quietSent lifetimeRequest
	for quietSent.added == nil {
		add("busy")
		<-pace.C
		for _, r := range server.received() {
			if len(r.added) == 1 && r.added[0].Equal(quiet) {
				quietSent = r
			}
		}
		require.Less(t, time.Since(quiet), 10*time.Second, "the quiet session was never sent")
	}
	assert.GreaterOrEqual(t, quietSent.arrived.Sub(quiet), lifetime)
	require.NoError(t, client.Shutdown())
	assertCounted(t, client)
}
