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
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
)

// Shutdown closes internal channels, so a second call must not run it again.
// It is a no-op that only warns.
func TestShutdownTwiceIsNoOp(t *testing.T) {
	rec := &oversizedRecorder{}
	server := httptest.NewServer(rec.handler(t))
	defer server.Close()

	cfg := newDataSetConfig(server.URL, *newBufferSettings(), *newDataSetServerHostSettings())
	logs := &logRecorder{}
	client, err := NewClient(cfg, &http.Client{}, logs.logger(), nil, nil)
	require.NoError(t, err)
	require.NoError(t, client.AddEvents([]*add_events.EventBundle{smallBundle("only")}))

	require.NoError(t, client.Shutdown())
	assert.NoError(t, client.Shutdown())
	begins, warnings := 0, 0
	for _, e := range logs.entries(t) {
		switch e["msg"] {
		case "Shutting down - BEGIN":
			begins++
		case errMsgAlreadyShutDown:
			warnings++
			assert.Equal(t, "warn", e["level"])
		}
	}
	assert.Equal(t, 1, begins)
	assert.Equal(t, 1, warnings)
	// AddEvents after Shutdown is still rejected
	assert.Error(t, client.AddEvents([]*add_events.EventBundle{smallBundle("late")}))

	rec.mu.Lock()
	defer rec.mu.Unlock()
	assert.Equal(t, []string{"only"}, rec.messages)
}

// Concurrent calls: exactly one shuts down, the others wait for it and return
// its result.
func TestShutdownConcurrentlyRunsOnce(t *testing.T) {
	logs := &logRecorder{}
	cfg := newDataSetConfig("https://example.com", *newBufferSettings(), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, logs.logger(), nil, nil)
	require.NoError(t, err)

	const callers = 8
	errs := make([]error, callers)
	var wg sync.WaitGroup
	for i := range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = client.Shutdown()
		}()
	}
	wg.Wait()
	for i := range callers {
		assert.NoError(t, errs[i], "caller %d", i)
	}

	begins, warnings := 0, 0
	for _, e := range logs.entries(t) {
		switch e["msg"] {
		case "Shutting down - BEGIN":
			begins++
		case errMsgAlreadyShutDown:
			warnings++
		}
	}
	assert.Equal(t, 1, begins)
	assert.Equal(t, callers-1, warnings)
}

// A second Shutdown that overlaps the first must not return before the first
// has finished, and must return the same result. The server holds the only
// buffer until the second call has started waiting, so a second call that
// returned at once would see the buffer still in flight.
func TestShutdownSecondCallWaitsForFirst(t *testing.T) {
	tests := []struct {
		name    string
		respond func(t *testing.T, w http.ResponseWriter, r *http.Request)
		wantErr string
	}{
		{
			name:    "success",
			respond: func(t *testing.T, w http.ResponseWriter, r *http.Request) { (&oversizedRecorder{}).handler(t)(w, r) },
		},
		{
			// a body that is not JSON is an error the client keeps as
			// LastError, so Shutdown fails no matter when the buffer is sent
			name: "error",
			respond: func(t *testing.T, w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusBadRequest)
				_, err := w.Write([]byte("not json"))
				assert.NoError(t, err)
			},
			wantErr: errMsgUnableToParseResponse,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			seen := make(chan struct{}, 1)
			release := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				select {
				case seen <- struct{}{}:
				default:
				}
				<-release
				tt.respond(t, w, r)
			}))
			defer server.Close()

			// the warning is logged right before the second call starts waiting
			secondWaits := make(chan struct{})
			var once sync.Once
			logger := (&logRecorder{}).logger().WithOptions(zap.Hooks(func(e zapcore.Entry) error {
				if e.Message == errMsgAlreadyShutDown {
					once.Do(func() { close(secondWaits) })
				}
				return nil
			}))
			cfg := newDataSetConfig(server.URL, *newBufferSettings(), *newDataSetServerHostSettings())
			client, err := NewClient(cfg, &http.Client{}, logger, nil, nil)
			require.NoError(t, err)
			require.NoError(t, client.AddEvents([]*add_events.EventBundle{smallBundle("only")}))

			first := make(chan error, 1)
			go func() { first <- client.Shutdown() }()
			<-seen // the first Shutdown is now waiting for the buffer to be sent

			// let the server answer once the second call has started waiting
			go func() {
				<-secondWaits
				close(release)
			}()
			second := client.Shutdown()

			assert.False(t, client.isProcessingBuffers(), "second Shutdown returned before the first finished")
			firstErr := <-first
			assert.Equal(t, firstErr, second)
			if tt.wantErr == "" {
				assert.NoError(t, second)
			} else {
				assert.ErrorContains(t, second, tt.wantErr)
			}
		})
	}
}

// A call after Shutdown has finished returns the first call's result, even if
// the client's last error has changed since.
func TestShutdownLaterCallReturnsFirstResult(t *testing.T) {
	cfg := newDataSetConfig("https://example.com", *newBufferSettings(), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)

	require.NoError(t, client.Shutdown())
	client.setLastError(assert.AnError)
	assert.NoError(t, client.Shutdown())
}
