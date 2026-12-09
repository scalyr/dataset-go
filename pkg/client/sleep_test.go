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
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
	"github.com/scalyr/dataset-go/pkg/buffer"
	"github.com/scalyr/dataset-go/pkg/buffer_config"
)

// The wait must depend only on the distance to the deadline, never on where
// in the second "now" falls.
func TestSleepDuration(t *testing.T) {
	base := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	for _, frac := range []time.Duration{0, time.Millisecond, 500 * time.Millisecond, 999 * time.Millisecond, 999999999 * time.Nanosecond} {
		now := base.Add(frac)
		for _, tc := range []struct {
			name  string
			ahead time.Duration
			want  time.Duration
		}{
			{"50ms", 50 * time.Millisecond, 50 * time.Millisecond},
			{"sub-millisecond", 500 * time.Microsecond, 500 * time.Microsecond},
			{"one nanosecond", 1, 1},
			{"exactly now", 0, 0},
			{"one second", time.Second, time.Second},
			{"in the past", -3 * time.Second, 0},
			{"just past", -1, 0},
			{"very large", 1000 * time.Hour, 1000 * time.Hour},
		} {
			t.Run(frac.String()+"/"+tc.name, func(t *testing.T) {
				assert.Equal(t, tc.want, sleepDuration(now.Add(tc.ahead), now))
			})
		}
	}
	assert.Equal(t, time.Duration(0), sleepDuration(time.Time{}, base), "zero deadline")
}

func newSleepClient(t *testing.T, url string, rec *logRecorder, opts ...buffer_config.DataSetBufferSettingsOption) *DataSetClient {
	t.Helper()
	opts = append([]buffer_config.DataSetBufferSettingsOption{
		buffer_config.WithMaxLifetime(10 * time.Millisecond),
		buffer_config.WithPurgeOlderThan(time.Hour),
	}, opts...)
	cfg := newDataSetConfig(url, *newBufferSettings(opts...), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, rec.logger(), nil, nil)
	require.NoError(t, err)
	return client
}

func testBuffer() *buffer.Buffer {
	return buffer.NewEmptyBuffer("session", "token")
}

func TestSleepReturnsAtOnceForPastDeadline(t *testing.T) {
	rec := &logRecorder{}
	client := newSleepClient(t, "http://127.0.0.1:1", rec)
	defer func() { _ = client.Shutdown() }()
	for _, d := range []time.Duration{0, -time.Second, -time.Hour} {
		assert.True(t, client.sleep(time.Now().Add(d), testBuffer()))
	}
	// The computed wait is exactly zero. A wall-clock bound cannot tell a
	// 0-1 s rounding error from a slow machine.
	waits := 0
	for _, e := range rec.entries(t) {
		if e["msg"] == "RetryAfter is in the future, waiting..." {
			waits++
			assert.Equal(t, float64(0), e["sleepFor"])
		}
	}
	assert.Equal(t, 3, waits)
}

func TestSleepWaitsUntilDeadline(t *testing.T) {
	client := newSleepClient(t, "http://127.0.0.1:1", &logRecorder{})
	defer func() { _ = client.Shutdown() }()
	deadline := time.Now().Add(30 * time.Millisecond)
	assert.True(t, client.sleep(deadline, testBuffer()))
	assert.False(t, time.Now().Before(deadline))
}

func TestSleepCancelledBySendCtx(t *testing.T) {
	client := newSleepClient(t, "http://127.0.0.1:1", &logRecorder{})
	defer func() { _ = client.Shutdown() }()
	done := make(chan bool, 1)
	go func() { done <- client.sleep(time.Now().Add(time.Hour), testBuffer()) }()
	client.cancelSend()
	select {
	case ok := <-done:
		assert.False(t, ok)
	case <-time.After(shutdownSlack):
		t.Fatal("sleep was not cancelled")
	}
	// an already-past deadline with a cancelled context reports the cancellation
	assert.False(t, client.sleep(time.Now().Add(-time.Second), testBuffer()))
}

// waitForSecondFraction blocks until the wall clock is between lo and hi into
// the current second, so a rounding-down of "now" would add at least lo.
func waitForSecondFraction(t *testing.T, lo, hi time.Duration) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		f := time.Duration(time.Now().Nanosecond())
		if f >= lo && f <= hi {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("could not align to the wanted part of the second")
}

// A 503 followed by a 200 with a 50 ms backoff: the wait before the retry is
// the backoff, not the backoff plus the part of the second already gone.
func TestRetryWaitsForBackoffOnly(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"success","bytesCharged":1}`))
	}))
	defer server.Close()

	rec := &logRecorder{}
	client := newSleepClient(t, server.URL, rec,
		buffer_config.WithRetryInitialInterval(50*time.Millisecond),
		buffer_config.WithRetryRandomizationFactor(0.01),
	)
	waitForSecondFraction(t, 400*time.Millisecond, 600*time.Millisecond)
	require.NoError(t, client.AddEvents([]*add_events.EventBundle{smallBundle("retry")}))
	require.NoError(t, shutdownWithin(t, client))

	assert.Equal(t, int32(2), requests.Load())
	var waits []float64
	for _, e := range rec.entries(t) {
		if e["msg"] == "RetryAfter is in the future, waiting..." {
			waits = append(waits, e["sleepFor"].(float64))
		}
	}
	require.Len(t, waits, 1)
	// zap's production encoder writes durations as seconds; 50 ms (+-1%) plus slack
	// for a slow machine, far below the 0.4 s+ the rounding added
	assert.LessOrEqual(t, waits[0], 0.06)
	assert.Greater(t, waits[0], 0.0)
}
