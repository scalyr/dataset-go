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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
)

// An empty buffer is counted as processed once and is not sent.
func TestCallServerSkipsEmptyBuffer(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		_, _ = w.Write([]byte(`{"status":"success","bytesCharged":42}`))
	}))
	defer server.Close()

	cfg := newDataSetConfig(server.URL, *newBufferSettings(), *newDataSetServerHostSettings())
	sc, err := NewClient(cfg, &http.Client{}, zap.NewNop(), nil, nil)
	require.NoError(t, err)
	shutdownAtEnd(t, sc)

	buf := sc.newBufferForEvents("session", &add_events.SessionInfo{})
	require.False(t, buf.HasEvents())
	sc.statistics.BuffersEnqueuedAdd(1)
	sc.callServer(buf)

	assert.Equal(t, uint64(1), sc.statistics.BuffersProcessed())
	assert.Equal(t, uint64(0), sc.statistics.BuffersDropped())
	assert.Equal(t, int32(0), calls.Load(), "an empty buffer is not sent")
	assert.NoError(t, sc.LastError())
}
