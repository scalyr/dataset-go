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
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
)

// AddEvents documents that it takes ownership of the bundles. This pins the
// usage it documents: callers on many goroutines build fresh bundles, with
// shared groupBy values, for every call. Under -race this must stay clean.
func TestAddEventsWithFreshBundlesPerCallIsRaceFree(t *testing.T) {
	rec := &oversizedRecorder{}
	server := httptest.NewServer(rec.handler(t))
	defer server.Close()

	cfg := newDataSetConfig(server.URL, *newBufferSettings(), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)

	const callers, perCaller = 8, 25
	var wg sync.WaitGroup
	for c := range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range perCaller {
				bundle := smallBundle(fmt.Sprintf("%d-%d", c, i))
				bundle.Event.ServerHost = fmt.Sprintf("host-%d", i%3)
				bundle.Event.Attrs["logfile"] = "shared.log"
				assert.NoError(t, client.AddEvents([]*add_events.EventBundle{bundle}))
			}
		}()
	}
	wg.Wait()
	require.NoError(t, client.Shutdown())

	rec.mu.Lock()
	defer rec.mu.Unlock()
	assert.Len(t, rec.messages, callers*perCaller)
	assert.Equal(t, uint64(callers*perCaller), client.statistics.EventsProcessed())
}
