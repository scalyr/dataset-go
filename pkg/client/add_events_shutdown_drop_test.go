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
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
	"github.com/scalyr/dataset-go/pkg/buffer"
	"github.com/scalyr/dataset-go/pkg/buffer_config"
)

// A buffer dropped after Shutdown has started, but before Shutdown reaches
// the step that sends the buffers, must still make Shutdown return an error.
func TestShutdownReportsBufferDroppedWhileWaitingForAddEvents(t *testing.T) {
	seen := make(chan struct{}, 1)
	release := make(chan struct{})
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) == 1 {
			seen <- struct{}{}
			<-release
			// not retryable: the buffer is dropped, and err stays nil
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"status":"error/client/badParam","message":"bad"}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":"success","bytesCharged":1}`))
	}))
	defer server.Close()

	cfg := newDataSetConfig(server.URL, *newBufferSettings(
		buffer_config.WithMaxLifetime(10*time.Millisecond),
		buffer_config.WithPurgeOlderThan(time.Hour),
	), *newDataSetServerHostSettings())
	logs := &logRecorder{}
	client, err := NewClient(cfg, &http.Client{}, logs.logger(), nil, nil)
	require.NoError(t, err)

	// buffer 1 is in flight, and the server holds it
	require.NoError(t, client.AddEvents([]*add_events.EventBundle{smallBundle("e1")}))
	<-seen
	// buffer 2 is full and waits until buffer 1 is answered, as a session
	// has one request in flight at a time, so the session cannot take a new
	// event
	require.NoError(t, client.AddEvents([]*add_events.EventBundle{fullBufferBundle("e2")}))
	// this AddEvents is in flight when Shutdown starts
	third := make(chan error, 1)
	go func() { third <- client.AddEvents([]*add_events.EventBundle{smallBundle("e3")}) }()
	// counted before Pub, so the call has passed the finished check
	for client.statistics.EventsEnqueued() < 3 {
		runtime.Gosched()
	}

	done := make(chan error, 1)
	go func() { done <- client.Shutdown() }()
	for !logs.has("Shutting down - BEGIN") { // logged after the snapshots
		runtime.Gosched()
	}
	assert.Equal(t, uint64(0), client.statistics.BuffersDropped())
	close(release)
	require.NoError(t, <-third)

	err = <-done
	assert.Equal(t, uint64(1), client.statistics.BuffersDropped())
	assert.ErrorContains(t, err, "some buffers were dropped during finishing - 1")
}

// An event dropped by the session goroutine while Shutdown waits for an
// in-flight AddEvents must make Shutdown return an error. The buffer test
// above cannot show this: its buffer message replaces the events message.
func TestShutdownReportsEventDroppedWhileWaitingForAddEvents(t *testing.T) {
	seen := make(chan struct{}, 1)
	release := make(chan struct{})
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) == 1 {
			seen <- struct{}{}
			<-release
		}
		_, _ = w.Write([]byte(`{"status":"success","bytesCharged":1}`))
	}))
	defer server.Close()

	logs := &logRecorder{}
	cfg := newDataSetConfig(server.URL, *newBufferSettings(
		buffer_config.WithMaxLifetime(10*time.Millisecond),
		buffer_config.WithPurgeOlderThan(time.Hour),
	), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, logs.logger(), nil, nil)
	require.NoError(t, err)

	// buffer 1 is in flight, and the server holds it
	require.NoError(t, client.AddEvents([]*add_events.EventBundle{smallBundle("e1")}))
	<-seen
	// buffer 2 is full and waits until buffer 1 is answered, as a session
	// has one request in flight at a time, so the session cannot take a new
	// event
	require.NoError(t, client.AddEvents([]*add_events.EventBundle{fullBufferBundle("e2")}))
	// the session goroutine drops the oversized bundle before it takes e4,
	// and the manager takes e5 only after the session has taken e4, so the
	// drop happens before this AddEvents returns
	oversized := smallBundle("e3")
	oversized.Thread = &add_events.Thread{Id: "T-big", Name: strings.Repeat("X", buffer.LimitBufferSize)}
	oversized.Event.Thread = "T-big"
	third := make(chan error, 1)
	go func() {
		third <- client.AddEvents([]*add_events.EventBundle{oversized, smallBundle("e4"), smallBundle("e5")})
	}()
	// counted before Pub, so the call has passed the finished check
	for client.statistics.EventsEnqueued() < 3 {
		runtime.Gosched()
	}

	done := make(chan error, 1)
	go func() { done <- client.Shutdown() }()
	for !logs.has("Shutting down - BEGIN") { // logged after the snapshots
		runtime.Gosched()
	}
	assert.Equal(t, uint64(0), client.statistics.EventsDropped())
	close(release)
	require.NoError(t, <-third)

	err = <-done
	assert.Equal(t, uint64(1), client.statistics.EventsDropped())
	assert.Equal(t, uint64(0), client.statistics.BuffersDropped())
	assert.ErrorContains(t, err, "some events were dropped during finishing - 1")
}

// fullBufferBundle returns a bundle that is sent in a buffer of its own: it
// fills the buffer past ShouldSentBufferSize, and still fits LimitBufferSize.
func fullBufferBundle(message string) *add_events.EventBundle {
	return smallBundle(message + strings.Repeat("x", buffer.ShouldSentBufferSize+64*1024))
}
