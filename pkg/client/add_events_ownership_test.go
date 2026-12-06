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
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
	"github.com/scalyr/dataset-go/pkg/config"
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

func newOwnershipTestClient(t *testing.T, cfgFn func(*config.DataSetConfig)) (*DataSetClient, *oversizedRecorder) {
	t.Helper()
	rec := &oversizedRecorder{}
	server := httptest.NewServer(rec.handler(t))
	t.Cleanup(server.Close)
	cfg := newDataSetConfig(server.URL, *newBufferSettings(), *newDataSetServerHostSettings())
	if cfgFn != nil {
		cfgFn(cfg)
	}
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)
	return client, rec
}

// The AddEvents godoc says the client modifies the bundles. This pins it, so
// the doc is revisited if AddEvents ever copies them instead.
func TestAddEventsModifiesCallerAttrs(t *testing.T) {
	client, _ := newOwnershipTestClient(t, nil)

	b := smallBundle("m")
	b.Event.Attrs["logfile"] = "a.log"
	b.Event.Attrs[add_events.AttrOrigServerHost] = "orig"
	attrs := b.Event.Attrs
	require.NoError(t, client.AddEvents([]*add_events.EventBundle{b}))
	// AddEvents modifies the map synchronously and the session goroutine only
	// reads it afterwards, so reading it here is race free.
	got := maps.Clone(attrs)
	require.NoError(t, client.Shutdown())

	assert.Equal(t, map[string]interface{}{"message": "m"}, got,
		"groupBy keys, serverHost and __origServerHost leave the caller's map")
}

// The godoc says that bundles must not share an Attrs map. This shows why:
// the first bundle's groupBy keys are removed from the shared map before the
// second bundle is keyed, so equal events end up in two sessions.
func TestAddEventsBundlesSharingAttrsAreRoutedApart(t *testing.T) {
	client, _ := newOwnershipTestClient(t, nil)

	shared := map[string]interface{}{"logfile": "a.log", "message": "m"}
	b1 := &add_events.EventBundle{Event: &add_events.Event{Ts: "0", Attrs: shared}}
	b2 := &add_events.EventBundle{Event: &add_events.Event{Ts: "0", Attrs: shared}}
	require.NoError(t, client.AddEvents([]*add_events.EventBundle{b1, b2}))
	require.NoError(t, client.Shutdown())

	assert.Equal(t, uint64(2), client.statistics.SessionsOpened())
	assert.Equal(t, uint64(2), client.statistics.EventsProcessed())

	// Control: the same events with their own maps share one session.
	client2, _ := newOwnershipTestClient(t, nil)
	c1 := &add_events.EventBundle{Event: &add_events.Event{Ts: "0", Attrs: map[string]interface{}{"logfile": "a.log", "message": "m"}}}
	c2 := &add_events.EventBundle{Event: &add_events.Event{Ts: "0", Attrs: map[string]interface{}{"logfile": "a.log", "message": "m"}}}
	require.NoError(t, client2.AddEvents([]*add_events.EventBundle{c1, c2}))
	require.NoError(t, client2.Shutdown())
	assert.Equal(t, uint64(1), client2.statistics.SessionsOpened())
}

// countingLabel is a groupBy value that counts how often it is serialised.
// String keeps the session key independent of the instance.
type countingLabel struct {
	name     string
	marshals atomic.Int32
}

func (l *countingLabel) String() string { return l.name }

func (l *countingLabel) MarshalJSON() ([]byte, error) {
	l.marshals.Add(1)
	return json.Marshal(l.name)
}

// The godoc says that ownership of groupBy values does not end when the event
// is sent: the first bundle's values are the session info of every later
// request of the session. Changing such a value then is a data race, so this
// observes it race free instead: the first bundle's value is serialised again
// for the second request, the second bundle's equal value never is.
func TestAddEventsSessionInfoKeepsFirstBundlesGroupByValue(t *testing.T) {
	var mu sync.Mutex
	var infos []add_events.SessionInfo
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if !assert.NoError(t, err) {
			return
		}
		zr, err := gzip.NewReader(bytes.NewReader(raw))
		if !assert.NoError(t, err) {
			return
		}
		p, err := io.ReadAll(zr)
		if !assert.NoError(t, err) {
			return
		}
		var req add_events.AddEventsRequest
		if !assert.NoError(t, json.Unmarshal(p, &req)) || !assert.NotNil(t, req.SessionInfo) {
			return
		}
		mu.Lock()
		infos = append(infos, *req.SessionInfo)
		mu.Unlock()
		_, _ = w.Write([]byte(`{"status":"success"}`))
	}))
	defer server.Close()

	cfg := newDataSetConfig(server.URL, *newBufferSettings(), *newDataSetServerHostSettings())
	cfg.BufferSettings.GroupBy = []string{"label"}
	cfg.BufferSettings.MaxLifetime = 10 * time.Millisecond
	cfg.BufferSettings.PurgeOlderThan = time.Minute
	client, err := NewClient(cfg, &http.Client{}, (&logRecorder{}).logger(), nil, nil)
	require.NoError(t, err)

	first := &countingLabel{name: "a"}
	b1 := smallBundle("1")
	b1.Event.Attrs["label"] = first
	require.NoError(t, client.AddEvents([]*add_events.EventBundle{b1}))
	require.Eventually(t, func() bool { return client.statistics.BuffersProcessed() == 1 }, 5*time.Second, time.Millisecond)
	firstBefore := first.marshals.Load()

	second := &countingLabel{name: "a"}
	b2 := smallBundle("2")
	b2.Event.Attrs["label"] = second
	require.NoError(t, client.AddEvents([]*add_events.EventBundle{b2}))
	// whatever keying the bundle needed is done when AddEvents returns
	secondAfterAdd := second.marshals.Load()
	require.NoError(t, client.Shutdown())

	assert.Equal(t, uint64(1), client.statistics.SessionsOpened(), "both bundles share one session")
	assert.Greater(t, first.marshals.Load(), firstBefore, "the second request serialises the first bundle's value")
	assert.Equal(t, secondAfterAdd, second.marshals.Load(), "the second bundle's value is never sent")
	mu.Lock()
	defer mu.Unlock()
	require.Len(t, infos, 2)
	for _, info := range infos {
		assert.Equal(t, "a", info["label"])
	}
}

// The godoc says a rejected call leaves the bundles alone, so the caller may
// retry them.
func TestAddEventsRejectedCallLeavesBundlesUntouched(t *testing.T) {
	client, _ := newOwnershipTestClient(t, nil)
	require.NoError(t, client.Shutdown())

	b := smallBundle("m")
	b.Event.Attrs["logfile"] = "a.log"
	b.Event.Attrs[add_events.AttrOrigServerHost] = "orig"
	want := maps.Clone(b.Event.Attrs)
	require.Error(t, client.AddEvents([]*add_events.EventBundle{b}))
	assert.Equal(t, want, b.Event.Attrs)
}

// Pins the NewEventWithMeta godoc: it modifies the bundle in place, the result
// keeps the same bundle, and the session info holds the caller's values. The
// nil Attrs and serverHost precedence cases are in add_events_nil_attrs_test.go
// and add_events_server_host_test.go.
func TestNewEventWithMetaModifiesBundleInPlace(t *testing.T) {
	labels := []string{"x"}
	b := &add_events.EventBundle{Event: &add_events.Event{
		Attrs: map[string]interface{}{"logfile": "a.log", "labels": labels, add_events.AttrOrigServerHost: "h", "m": "x"},
	}}
	attrs := b.Event.Attrs
	got := NewEventWithMeta(b, []string{"logfile", "labels", add_events.AttrServerHost}, "default", false)

	assert.Same(t, b, got.EventBundle)
	assert.Equal(t, map[string]interface{}{"m": "x"}, attrs)
	assert.Equal(t, add_events.SessionInfo{"logfile": "a.log", "labels": labels, add_events.AttrServerHost: "h"}, got.SessionInfo)
	labels[0] = "y"
	assert.Equal(t, []string{"y"}, got.SessionInfo["labels"], "session info holds the caller's slice, not a copy")
}
