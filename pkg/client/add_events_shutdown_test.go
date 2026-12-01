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

	"github.com/scalyr/dataset-go/pkg/api/add_events"
)

// Shutdown closes internal channels, so a second call must not run it again.
func TestShutdownTwiceReturnsError(t *testing.T) {
	rec := &oversizedRecorder{}
	server := httptest.NewServer(rec.handler(t))
	defer server.Close()

	cfg := newDataSetConfig(server.URL, *newBufferSettings(), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)
	require.NoError(t, client.AddEvents([]*add_events.EventBundle{smallBundle("only")}))

	require.NoError(t, client.Shutdown())
	assert.EqualError(t, client.Shutdown(), errMsgAlreadyShutDown)
	// AddEvents after Shutdown is still rejected
	assert.Error(t, client.AddEvents([]*add_events.EventBundle{smallBundle("late")}))

	rec.mu.Lock()
	defer rec.mu.Unlock()
	assert.Equal(t, []string{"only"}, rec.messages)
}

// Concurrent calls: exactly one shuts down, the others get the error.
func TestShutdownConcurrentlyRunsOnce(t *testing.T) {
	cfg := newDataSetConfig("https://example.com", *newBufferSettings(), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)

	const callers = 8
	errs := make(chan error, callers)
	var wg sync.WaitGroup
	for range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- client.Shutdown()
		}()
	}
	wg.Wait()
	close(errs)

	succeeded := 0
	for err := range errs {
		if err == nil {
			succeeded++
		} else {
			assert.EqualError(t, err, errMsgAlreadyShutDown)
		}
	}
	assert.Equal(t, 1, succeeded)
}
