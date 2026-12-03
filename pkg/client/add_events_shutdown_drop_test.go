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
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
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
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)

	// buffer 1 is in flight, and the server holds it
	require.NoError(t, client.AddEvents([]*add_events.EventBundle{smallBundle("e1")}))
	<-seen
	// buffer 2 waits for the sender, so the session cannot take a new event
	require.NoError(t, client.AddEvents([]*add_events.EventBundle{smallBundle("e2")}))
	for client.statistics.BuffersEnqueued() < 2 {
		runtime.Gosched()
	}
	// this AddEvents is in flight when Shutdown starts
	third := make(chan error, 1)
	go func() { third <- client.AddEvents([]*add_events.EventBundle{smallBundle("e3")}) }()
	for client.statistics.AddEventsEntered() < 3 {
		runtime.Gosched()
	}

	done := make(chan error, 1)
	go func() { done <- client.Shutdown() }()
	for !client.finished.Load() {
		runtime.Gosched()
	}
	close(release)
	require.NoError(t, <-third)

	err = <-done
	assert.Equal(t, uint64(1), client.statistics.BuffersDropped())
	assert.ErrorContains(t, err, "some buffers were dropped during finishing - 1")
}
