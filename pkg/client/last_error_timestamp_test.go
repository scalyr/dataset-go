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
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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

// A timestamp older than RetryMaxElapsedTime is timed out, a fresh one is not.
func TestIsLastRetryableErrorTimedOut(t *testing.T) {
	cfg := newDataSetConfig("https://example.com", *newBufferSettings(), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)
	defer func() { require.NoError(t, client.Shutdown()) }()

	maxElapsed := client.Config.BufferSettings.RetryMaxElapsedTime
	client.setLastErrorTimestamp(time.Now())
	assert.False(t, client.isLastRetryableErrorTimedOut())
	client.setLastErrorTimestamp(time.Now().Add(-maxElapsed - time.Second))
	assert.True(t, client.isLastRetryableErrorTimedOut())
}
