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
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
	"github.com/scalyr/dataset-go/pkg/buffer_config"
)

// failsOnSecondMarshal encodes once, when the buffer sizes the event, and
// fails when the payload is built.
type failsOnSecondMarshal struct{ calls *atomic.Int32 }

func (f failsOnSecondMarshal) MarshalJSON() ([]byte, error) {
	if f.calls.Add(1) > 1 {
		return nil, errors.New("cannot encode any more")
	}
	return []byte(`"ok"`), nil
}

// A payload that cannot be built fails the same way on every attempt. It must
// drop the buffer at once, not retry it and reject every AddEvents meanwhile.
func TestPayloadThatCannotBeBuiltIsDroppedWithoutRetry(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"success","bytesCharged":1}`))
	}))
	defer server.Close()

	cfg := newDataSetConfig(server.URL, *newBufferSettings(
		buffer_config.WithMaxLifetime(50*time.Millisecond),
		buffer_config.WithRetryMaxElapsedTime(time.Minute),
		buffer_config.WithPurgeOlderThan(time.Second),
	), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)
	defer func() { assert.NoError(t, client.Shutdown()) }()

	bad := smallBundle("bad")
	bad.Event.Attrs["flaky"] = failsOnSecondMarshal{calls: &atomic.Int32{}}
	require.NoError(t, client.AddEvents([]*add_events.EventBundle{bad}))

	require.Eventually(t, func() bool {
		s := client.Statistics()
		return s != nil && s.Buffers.Dropped() == 1
	},
		5*time.Second, 10*time.Millisecond, "the buffer is retried instead of dropped")
	assert.NoError(t, client.AddEvents([]*add_events.EventBundle{smallBundle("good")}))
	require.Eventually(t, func() bool { return requests.Load() == 1 }, 5*time.Second, 10*time.Millisecond)
}

// failsAfterN encodes n times and fails from then on.
type failsAfterN struct {
	calls *atomic.Int32
	n     int32
}

func (f failsAfterN) MarshalJSON() ([]byte, error) {
	if f.calls.Add(1) > f.n {
		return nil, errors.New("cannot encode any more")
	}
	return []byte(`"ok"`), nil
}

// The first attempt is answered with 503, which starts the error state, and
// the retry cannot build the payload. The buffer is dropped, so nothing is
// retried any more and AddEvents must not keep rejecting batches.
func TestPayloadFailureOnRetryDoesNotLeaveErrorState(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"status":"error/server/backoff"}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":"success","bytesCharged":1}`))
	}))
	defer server.Close()

	cfg := newDataSetConfig(server.URL, *newBufferSettings(
		buffer_config.WithMaxLifetime(50*time.Millisecond),
		buffer_config.WithRetryMaxElapsedTime(time.Minute),
		buffer_config.WithPurgeOlderThan(time.Second),
	), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)
	defer func() { assert.NoError(t, client.Shutdown()) }()

	// encoded by AddBundle and by the first attempt, fails on the retry
	bad := smallBundle("bad")
	bad.Event.Attrs["flaky"] = failsAfterN{calls: &atomic.Int32{}, n: 2}
	require.NoError(t, client.AddEvents([]*add_events.EventBundle{bad}))

	require.Eventually(t, func() bool {
		s := client.Statistics()
		return s != nil && s.Buffers.Dropped() == 1
	}, 10*time.Second, 10*time.Millisecond)
	assert.Equal(t, int32(1), requests.Load(), "the retry must not reach the server")
	assert.NoError(t, client.AddEvents([]*add_events.EventBundle{smallBundle("good")}),
		"nothing is being retried, so AddEvents must not be rejected")
	require.Eventually(t, func() bool { return requests.Load() == 2 }, 10*time.Second, 10*time.Millisecond,
		"the next batch is sent")
}
