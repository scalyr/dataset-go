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
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// firstThenSuccessServer answers the first request with code and body, and
// every later one with 200 and "success".
func firstThenSuccessServer(t *testing.T, code int, body string) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) == 1 {
			w.WriteHeader(code)
			_, _ = w.Write([]byte(body))
			return
		}
		_, _ = w.Write([]byte(`{"status":"success","bytesCharged":42}`))
	}))
	t.Cleanup(server.Close)
	return server, &requests
}

// The addEvents API can answer 200 and still report in the body that the
// request was not accepted. An error/server status (the server is busy or
// restarting) is retried as a 5xx is. Every other error status is a problem
// with the request, which a retry cannot fix, so the buffer is dropped, as for
// a 400. A 200 without an error status is accepted, as before. The HTTP status
// decides when it is not 200.
func TestAddEventsStatusInBody(t *testing.T) {
	tests := []struct {
		name    string
		code    int
		status  string
		retried bool
	}{
		{name: "server busy", code: http.StatusOK, status: "error/server/busy", retried: true},
		{name: "server backoff", code: http.StatusOK, status: "error/server/backoff", retried: true},
		{name: "server without detail", code: http.StatusOK, status: "error/server", retried: true},
		{name: "client bad param", code: http.StatusOK, status: "error/client/badParam", retried: false},
		{name: "client no permission", code: http.StatusOK, status: "error/client/noPermission", retried: false},
		{name: "bare error", code: http.StatusOK, status: "error", retried: false},
		{name: "server prefix of another word", code: http.StatusOK, status: "error/serverless", retried: false},
		{name: "unknown error kind", code: http.StatusOK, status: "error/other/thing", retried: false},
		// the HTTP status decides when it is not 200
		{name: "503 with a client status", code: http.StatusServiceUnavailable, status: "error/client/badParam", retried: true},
		{name: "400 with a server status", code: http.StatusBadRequest, status: "error/server/busy", retried: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			body := fmt.Sprintf(`{"status":%q,"message":"from the test server"}`, tt.status)
			server, requests := firstThenSuccessServer(t, tt.code, body)

			res := sendOneEvent(t, server.URL, &http.Client{})

			events := res.stats.Events
			buffers := res.stats.Buffers
			assert.Equal(t, events.Enqueued(), events.Processed()+events.Dropped()+events.Broken())
			if tt.retried {
				require.NoError(t, res.err)
				assert.Equal(t, int32(2), requests.Load(), "retried once, then accepted")
				assert.Equal(t, uint64(1), buffers.Processed())
				assert.Equal(t, uint64(0), buffers.Dropped())
				assert.Equal(t, uint64(1), events.Processed())
				assert.Equal(t, uint64(0), events.Dropped())
				return
			}
			assert.Equal(t, int32(1), requests.Load(), "dropped without a retry")
			assert.Equal(t, uint64(0), buffers.Processed())
			assert.Equal(t, uint64(1), buffers.Dropped())
			assert.Equal(t, uint64(0), events.Processed())
			assert.Equal(t, uint64(1), events.Dropped())
			require.Error(t, res.err)
		})
	}
}

// A 200 without an error status is accepted, as it was before.
func TestAddEventsStatusInBodyAccepted(t *testing.T) {
	for name, body := range map[string]string{
		"success":    `{"status":"success","bytesCharged":42}`,
		"no status":  `{}`,
		"empty":      `{"status":""}`,
		"error word": `{"status":"success","message":"error/server/busy"}`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			server, requests := firstThenSuccessServer(t, http.StatusOK, body)

			res := sendOneEvent(t, server.URL, &http.Client{})

			require.NoError(t, res.err)
			assert.Equal(t, int32(1), requests.Load())
			assert.Equal(t, uint64(1), res.stats.Buffers.Processed())
			assert.Equal(t, uint64(1), res.stats.Events.Processed())
			assert.Equal(t, uint32(http.StatusOK), res.lastHttpStatus)
		})
	}
}

// A dropped error status says what the server answered, so that the error
// Shutdown returns and LastError explain the loss.
func TestAddEventsClientStatusInBodyIsReported(t *testing.T) {
	server, _ := firstThenSuccessServer(t, http.StatusOK, `{"status":"error/client/badParam","message":"Couldn't decode API token"}`)

	res := sendOneEvent(t, server.URL, &http.Client{})

	require.Error(t, res.err)
	assert.ErrorContains(t, res.err, "error/client/badParam")
	assert.ErrorContains(t, res.err, "Couldn't decode API token")
	// the server answered, and the request was the problem: no error state
	assert.Equal(t, uint32(http.StatusOK), res.lastHttpStatus)
}

// An error/server status in a 200 puts the client into the error state as a
// 503 does (C5), so AddEvents rejects while the buffer is retried, and the
// last status says why.
func TestAddEventsServerStatusInBodyStartsErrorState(t *testing.T) {
	var busy atomic.Bool
	busy.Store(true)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if busy.Load() {
			_, _ = w.Write([]byte(`{"status":"error/server/busy","message":"busy"}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":"success"}`))
	}))
	t.Cleanup(server.Close)
	c := errorStateClient(t, server.URL, 30*time.Second)

	require.NoError(t, c.AddEvents(oneEvent(1)))
	waitFor(t, "client never saw the error status", 10*time.Second, func() bool {
		return c.LastHttpStatus.Load() == HttpErrorServerStatusInBody
	})
	err := c.AddEvents(oneEvent(2))
	require.Error(t, err, "AddEvents must reject while the server reports it is busy")
	assert.ErrorContains(t, err, "error/server/busy")

	busy.Store(false)
	waitFor(t, "AddEvents kept rejecting after recovery", 10*time.Second, func() bool {
		return c.AddEvents(oneEvent(3)) == nil
	})
	require.NoError(t, c.Shutdown())
	assert.Zero(t, c.statistics.BuffersDropped())
	assert.Zero(t, c.statistics.EventsDropped())
	assert.Equal(t, c.statistics.EventsEnqueued(), c.statistics.EventsProcessed())
}
