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
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
	"github.com/scalyr/dataset-go/pkg/buffer_config"
)

// Retry-After comes from the server or anything on the path to it. It makes
// AddEvents reject every batch until then, so it must not exceed how long the
// client retries anyway (RetryMaxElapsedTime), and must not lie in the past.
func TestGetRetryAfterIsClamped(t *testing.T) {
	const maxElapsed = 10 * time.Second
	const def = 3 * time.Second
	cfg := newDataSetConfig("https://example.com", *newBufferSettings(
		buffer_config.WithRetryMaxElapsedTime(maxElapsed),
	), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, zap.NewNop(), nil, nil)
	require.NoError(t, err)
	shutdownAtEnd(t, client)

	cases := []struct {
		name      string
		header    string
		offset    time.Duration
		specified bool
	}{
		{"seconds within the limit", "5", 5 * time.Second, true},
		{"zero seconds", "0", 0, true},
		{"seconds at the limit", strconv.Itoa(int(maxElapsed / time.Second)), maxElapsed, true},
		{"seconds above the limit", "99999999", maxElapsed, true},
		{"seconds overflowing a Duration", "99999999999999", maxElapsed, true},
		{"negative seconds", "-5", 0, true},
		{"negative seconds overflowing a Duration", "-9223372036854775000", 0, true},
		{"date within the limit", time.Now().Add(5 * time.Second).UTC().Format(time.RFC1123), 5 * time.Second, true},
		{"far-future date", time.Now().AddDate(10, 0, 0).UTC().Format(time.RFC1123), maxElapsed, true},
		{"past date", time.Now().AddDate(-1, 0, 0).UTC().Format(time.RFC1123), 0, true},
		{"missing", "", def, false},
		{"garbage", "soon", def, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp := &http.Response{Header: http.Header{}}
			if tc.header != "" {
				resp.Header.Set("Retry-After", tc.header)
			}

			before := time.Now()
			got, specified := client.getRetryAfter(resp, def)
			after := time.Now()

			assert.Equal(t, tc.specified, specified)
			// RFC1123 dates have a resolution of one second, and the header was
			// built before this subtest started
			assert.WithinRange(t, got, before.Add(tc.offset).Add(-2*time.Second), after.Add(tc.offset).Add(time.Second))
			assert.False(t, got.After(after.Add(maxElapsed)), "never later than RetryMaxElapsedTime")
		})
	}
}

// The seconds path compares against whole seconds of RetryMaxElapsedTime, so a
// limit that is not a whole number of seconds must still cap at the exact limit.
func TestGetRetryAfterFractionalMaxElapsedTime(t *testing.T) {
	const maxElapsed = 1500 * time.Millisecond
	cfg := newDataSetConfig("https://example.com", *newBufferSettings(
		buffer_config.WithRetryMaxElapsedTime(maxElapsed),
	), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, zap.NewNop(), nil, nil)
	require.NoError(t, err)
	shutdownAtEnd(t, client)

	cases := []struct {
		name   string
		header string
		offset time.Duration
	}{
		{"seconds below the limit", "1", time.Second},
		{"seconds above the limit", "2", maxElapsed},
		{"date above the limit", time.Now().Add(time.Hour).UTC().Format(time.RFC1123), maxElapsed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp := &http.Response{Header: http.Header{}}
			resp.Header.Set("Retry-After", tc.header)

			before := time.Now()
			got, specified := client.getRetryAfter(resp, time.Second)

			assert.True(t, specified)
			// tight enough to tell 1 s from 1.5 s
			assert.WithinDuration(t, before.Add(tc.offset), got, 100*time.Millisecond)
		})
	}
}

// Seam through AddEvents and the retry loop: a huge Retry-After leads to one
// capped wait and a retry, and RetryAfter() never reports a time past the cap.
func TestAddEventsHugeRetryAfterIsCapped(t *testing.T) {
	const maxElapsed = time.Second
	var calls atomic.Int32
	firstAnswered := make(chan time.Time, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) == 1 {
			w.Header().Set("Retry-After", "99999999")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"status":"error"}`))
			firstAnswered <- time.Now()
			return
		}
		_, _ = w.Write([]byte(`{"status":"success","bytesCharged":42}`))
	}))
	defer server.Close()

	cfg := newDataSetConfig(server.URL, *newBufferSettings(
		buffer_config.WithRetryMaxElapsedTime(maxElapsed),
		// a short backoff, so the first failure is retried rather than
		// dropped because the backoff alone would exceed maxElapsed
		buffer_config.WithRetryInitialInterval(50*time.Millisecond),
		buffer_config.WithRetryRandomizationFactor(0.5),
		buffer_config.WithRetryShutdownTimeout(10*time.Second),
	), *newDataSetServerHostSettings())
	sc, err := NewClient(cfg, &http.Client{}, zap.NewNop(), nil, nil)
	require.NoError(t, err)

	ev := &add_events.Event{Thread: "5", Ts: "0", Attrs: map[string]interface{}{"message": "m"}}
	require.NoError(t, sc.AddEvents([]*add_events.EventBundle{{Event: ev, Thread: &add_events.Thread{Id: "5"}}}))

	// Shutdown flushes the buffer and returns once it was sent or dropped
	require.NoError(t, sc.Shutdown())
	answeredAt := <-firstAnswered
	assert.False(t, sc.RetryAfter().After(answeredAt.Add(maxElapsed+time.Second)), "AddEvents rejected for at most RetryMaxElapsedTime")
	assert.Equal(t, int32(2), calls.Load(), "retried after the capped wait")
	assert.Equal(t, uint64(1), sc.Statistics().Buffers.Processed())
	assert.Equal(t, uint64(0), sc.Statistics().Buffers.Dropped())
}

func TestGetRetryAfterWithoutResponse(t *testing.T) {
	cfg := newDataSetConfig("https://example.com", *newBufferSettings(), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, zap.NewNop(), nil, nil)
	require.NoError(t, err)
	shutdownAtEnd(t, client)

	before := time.Now()
	got, specified := client.getRetryAfter(nil, 2*time.Second)

	assert.False(t, specified)
	assert.WithinRange(t, got, before.Add(2*time.Second), time.Now().Add(2*time.Second))
}
