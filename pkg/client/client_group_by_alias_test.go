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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// NewClient adds logfile and serverHost to GroupBy. It must not write them into
// spare capacity of the caller's slice: another config built from the same
// slice would then overwrite the client's GroupBy, or two NewClient calls would
// race on the same array.
func TestNewClientDoesNotWriteIntoCallersGroupByArray(t *testing.T) {
	base := make([]string, 1, 4)
	base[0] = "container"

	cfg := newDataSetConfig("http://localhost", *newBufferSettings(), *newDataSetServerHostSettings())
	cfg.BufferSettings.GroupBy = base
	client, err := NewClient(cfg, &http.Client{}, zap.NewNop(), nil, nil)
	require.NoError(t, err)
	defer func() { assert.NoError(t, client.Shutdown()) }()

	assert.Equal(t, []string{"container", ""}, base[:2], "NewClient wrote into the caller's array")

	// the caller builds another group-by list from the same prefix
	_ = append(base, "pod", "namespace", "node")

	assert.Equal(t, []string{"container", "logfile", "serverHost"}, client.Config.BufferSettings.GroupBy)
}

func TestNewClientWithSharedGroupBySliceIsRaceFree(t *testing.T) {
	base := make([]string, 1, 4)
	base[0] = "container"

	var wg sync.WaitGroup
	clients := make([]*DataSetClient, 4)
	for i := range clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cfg := newDataSetConfig("http://localhost", *newBufferSettings(), *newDataSetServerHostSettings())
			cfg.BufferSettings.GroupBy = base
			c, err := NewClient(cfg, &http.Client{}, zap.NewNop(), nil, nil)
			assert.NoError(t, err)
			clients[i] = c
		}()
	}
	wg.Wait()
	for _, c := range clients {
		if c != nil {
			assert.NoError(t, c.Shutdown())
		}
	}
}
