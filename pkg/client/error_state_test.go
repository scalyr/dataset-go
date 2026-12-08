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
	"go.uber.org/zap"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
	"github.com/scalyr/dataset-go/pkg/buffer_config"
	"github.com/scalyr/dataset-go/pkg/server_host_config"
)

// statusServer answers every request with the current status and a JSON body,
// as DataSet does, so the failure is a status code and not a transport error.
// A 200 comes with a success body: an error status in it is a failure too.
func statusServer(t *testing.T, status *atomic.Int32, body string) *httptest.Server {
	t.Helper()
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		code := int(status.Load())
		w.WriteHeader(code)
		if code == http.StatusOK {
			_, _ = w.Write([]byte(`{"status":"success"}`))
			return
		}
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(s.Close)
	return s
}

func errorStateClient(t *testing.T, url string, maxElapsed time.Duration) *DataSetClient {
	t.Helper()
	cfg := newDataSetConfig(url, *newBufferSettings(
		buffer_config.WithMaxLifetime(50*time.Millisecond),
		buffer_config.WithPurgeOlderThan(time.Minute),
		buffer_config.WithRetryInitialInterval(50*time.Millisecond),
		buffer_config.WithRetryMaxInterval(time.Second),
		buffer_config.WithRetryMaxElapsedTime(maxElapsed),
		buffer_config.WithRetryShutdownTimeout(20*time.Second),
	), server_host_config.NewDefaultDataSetServerHostSettings())
	c, err := NewClient(cfg, &http.Client{}, zap.NewNop(), nil, nil)
	require.NoError(t, err)
	return c
}

func oneEvent(i int) []*add_events.EventBundle {
	return []*add_events.EventBundle{{
		Event:  &add_events.Event{Thread: "5", Sev: 3, Ts: "0", Attrs: map[string]interface{}{"message": fmt.Sprintf("test - %d", i)}},
		Thread: &add_events.Thread{Id: "5", Name: "fred"},
	}}
}

func waitFor(t *testing.T, what string, within time.Duration, cond func() bool) {
	t.Helper()
	require.Eventually(t, cond, within, 10*time.Millisecond, what)
}

const jsonError = `{"status":"error/server/busy","message":"busy"}`

// A retryable status with a well-formed JSON body must put the client in the
// error state, so AddEvents rejects batches until the server recovers (C5).
func TestRetryableStatusWithJSONBodyPutsClientInErrorState(t *testing.T) {
	for _, code := range []int{http.StatusTooManyRequests, http.StatusInternalServerError, http.StatusServiceUnavailable, 530} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			var status atomic.Int32
			status.Store(int32(code))
			server := statusServer(t, &status, jsonError)
			c := errorStateClient(t, server.URL, 30*time.Second)

			require.NoError(t, c.AddEvents(oneEvent(1)))
			waitFor(t, "client never saw the error status", 10*time.Second, func() bool {
				return c.LastHttpStatus.Load() == uint32(code)
			})

			err := c.AddEvents(oneEvent(2))
			require.Error(t, err, "AddEvents must reject while the server is failing")
			assert.Contains(t, err.Error(), "reject")

			// the server recovers: the pending buffer is delivered and
			// AddEvents accepts again
			status.Store(http.StatusOK)
			waitFor(t, "AddEvents kept rejecting after recovery", 10*time.Second, func() bool {
				return c.AddEvents(oneEvent(3)) == nil
			})
			require.NoError(t, c.Shutdown())
			assert.Zero(t, c.statistics.BuffersDropped())
		})
	}
}

// A status that is not retryable must not make AddEvents reject.
func TestNonRetryableStatusDoesNotPutClientInErrorState(t *testing.T) {
	var status atomic.Int32
	status.Store(http.StatusBadRequest)
	server := statusServer(t, &status, `{"status":"error/client/badParam","message":"bad"}`)
	c := errorStateClient(t, server.URL, 30*time.Second)

	require.NoError(t, c.AddEvents(oneEvent(1)))
	waitFor(t, "buffer was not dropped", 10*time.Second, func() bool { return c.statistics.BuffersDropped() == 1 })
	assert.NoError(t, c.AddEvents(oneEvent(2)))
	_ = c.Shutdown()
}

// Once the retry budget is spent and the buffer dropped, nothing is retried
// any more, so the client must stop rejecting at once and let the next batch
// probe the server, rather than reject for another budget.
func TestErrorStateEndsWhenBufferIsDropped(t *testing.T) {
	var status atomic.Int32
	status.Store(http.StatusServiceUnavailable)
	server := statusServer(t, &status, jsonError)
	c := errorStateClient(t, server.URL, time.Second)

	require.NoError(t, c.AddEvents(oneEvent(1)))
	waitFor(t, "client never saw the error status", 10*time.Second, func() bool {
		return c.LastHttpStatus.Load() == http.StatusServiceUnavailable
	})
	rejecting, _ := c.isInErrorState()
	require.True(t, rejecting, "the client must reject while the retries run")

	waitFor(t, "the buffer was never dropped", 15*time.Second, func() bool { return c.statistics.BuffersDropped() == 1 })
	rejecting, err := c.isInErrorState()
	assert.False(t, rejecting, "still rejecting after the buffer was dropped: %v", err)
	assert.NoError(t, c.AddEvents(oneEvent(2)))
	_ = c.Shutdown()
}

// The timestamp of the last error is written and read from different
// goroutines, so both sides must use the same lock.
func TestLastErrorTimestampIsRaceFree(t *testing.T) {
	c := errorStateClient(t, "http://127.0.0.1:1", time.Second)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 1000 {
			c.setLastErrorTimestamp(time.Now())
		}
	}()
	for range 1000 {
		_ = c.isLastRetryableErrorTimedOut()
	}
	<-done
	_ = c.Shutdown()
}
