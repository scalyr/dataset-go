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
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scalyr/dataset-go/pkg/buffer_config"
)

// The timestamp is written by the goroutine sending buffers and read by
// AddEvents callers, so both sides must use the same lock. Run with -race.
func TestLastErrorTimestampConcurrentAccess(t *testing.T) {
	cfg := newDataSetConfig("https://example.com", *newBufferSettings(), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)
	defer func() { require.NoError(t, client.Shutdown()) }()

	start := time.Now()
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := range 1000 {
			client.setLastErrorTimestamp(start.Add(time.Duration(i) * time.Millisecond))
		}
	}()
	go func() {
		defer wg.Done()
		for range 1000 {
			_ = client.isLastRetryableErrorTimedOut()
			_ = client.lastErrorTimestamp()
		}
	}()
	wg.Wait()

	assert.Equal(t, start.Add(999*time.Millisecond), client.lastErrorTimestamp())
}

// A timestamp older than RetryMaxElapsedTime is timed out, a fresh one is
// not. The zero value, which the sender sets when its retries give up, must
// count as timed out so the next batch probes the server again. The budget is
// an hour so the fresh case does not depend on how fast the test runs.
func TestIsLastRetryableErrorTimedOut(t *testing.T) {
	cfg := newDataSetConfig("https://example.com",
		*newBufferSettings(buffer_config.WithRetryMaxElapsedTime(time.Hour)),
		*newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)
	defer func() { require.NoError(t, client.Shutdown()) }()

	client.setLastErrorTimestamp(time.Now())
	assert.False(t, client.isLastRetryableErrorTimedOut(), "fresh error")
	client.setLastErrorTimestamp(time.Now().Add(time.Minute))
	assert.False(t, client.isLastRetryableErrorTimedOut(), "timestamp in the future")
	client.setLastErrorTimestamp(time.Now().Add(-time.Hour - time.Second))
	assert.True(t, client.isLastRetryableErrorTimedOut(), "older than the budget")
	client.setLastErrorTimestamp(time.Time{})
	assert.True(t, client.isLastRetryableErrorTimedOut(), "reset after giving up")
}

// The race was between AddEvents callers reading the error state and the
// goroutine sending buffers, which writes the status, the error, its timestamp
// and retryAfter. This drives both sides for real under -race. It is a smoke
// test, not a pin: the other locks both sides take (lastErrorMu in LastError,
// retryAfterMu) order most accesses, so a lost lock is caught only in some
// runs. TestLastErrorTimestampConcurrentAccess pins the timestamp lock.
func TestIsInErrorStateConcurrentWithSender(t *testing.T) {
	var calls, failed atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if calls.Add(1)%2 == 1 {
			failed.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"status":"error/server/busy","message":"busy"}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":"success","bytesCharged":1}`))
	}))
	defer server.Close()

	client := errorStateClient(t, server.URL, time.Minute)

	stop := make(chan struct{})
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		for {
			select {
			case <-stop:
				return
			default:
				_, _ = client.isInErrorState()
			}
		}
	}()

	// Send one event per server call, so each buffer the sender handles is a
	// fresh one, until the sender has gone through two failures and two
	// successes. AddEvents rejects batches while the client is in the error
	// state, so only events it accepted are counted.
	accepted := 0
	for i, sentAt := 0, int32(-1); calls.Load() < 4; i++ {
		if c := calls.Load(); c != sentAt && client.AddEvents(oneEvent(i)) == nil {
			accepted++
			sentAt = c
		}
		runtime.Gosched()
	}
	close(stop)
	<-readerDone

	require.NoError(t, client.Shutdown())
	assert.GreaterOrEqual(t, failed.Load(), int32(2), "the sender saw retryable failures")
	stats := client.Statistics()
	assert.Equal(t, uint64(accepted), stats.Events.Enqueued(), "every accepted event was enqueued")
	assert.Zero(t, stats.Events.Dropped(), "retries recovered every buffer")
	assert.Zero(t, stats.Events.Broken())
}
