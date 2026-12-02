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
	"maps"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"go.uber.org/zap"

	"github.com/scalyr/dataset-go/internal/dummyserver"
	"github.com/scalyr/dataset-go/internal/eventgen"
	"github.com/scalyr/dataset-go/pkg/api/add_events"
	"github.com/scalyr/dataset-go/pkg/buffer"
	"github.com/scalyr/dataset-go/pkg/buffer_config"
	"github.com/scalyr/dataset-go/pkg/config"
	"github.com/scalyr/dataset-go/pkg/server_host_config"
)

// benchEvents returns typical events of one fixed size (no length variation),
// all in one session, carrying a group_by of groupBy attributes, and that
// group_by.
func benchEvents(b *testing.B, count, groupBy int) ([]*add_events.EventBundle, []string) {
	b.Helper()
	cfg := eventgen.Typical
	cfg.MsgLenSigma = 0
	cfg.Count = count
	cfg.KeyAttr = "session"
	cfg.Keys = 1
	bundles, err := eventgen.Bundles(cfg)
	if err != nil {
		b.Fatal(err)
	}
	keys := []string{cfg.KeyAttr}
	for i := 1; i < groupBy; i++ {
		keys = append(keys, "resource.attributes.key_"+strconv.Itoa(i))
	}
	for _, bundle := range bundles {
		for _, k := range keys[1:] {
			bundle.Event.Attrs[k] = "value"
		}
	}
	return bundles, keys
}

// cloneBatch copies what AddEvents mutates (the event and its attributes),
// so a batch can be sent again. The exporter builds fresh bundles for every
// call too.
func cloneBatch(src []*add_events.EventBundle) []*add_events.EventBundle {
	dst := make([]*add_events.EventBundle, len(src))
	for i, s := range src {
		event := *s.Event
		event.Attrs = maps.Clone(s.Event.Attrs)
		dst[i] = &add_events.EventBundle{Event: &event, Thread: s.Thread, Log: s.Log}
	}
	return dst
}

// eventsPerBuffer returns how many of the given (equally sized) events the
// client puts into one buffer before it sends it, and the buffer's size. It
// runs the client's own key extraction and buffering on copies.
func eventsPerBuffer(b *testing.B, client *DataSetClient, events []*add_events.EventBundle) (int, int) {
	b.Helper()
	cfg := client.Config
	var buf *buffer.Buffer
	for i, bundle := range cloneBatch(events) {
		meta := NewEventWithMeta(bundle, cfg.BufferSettings.GroupBy, cfg.ServerHostSettings.ServerHost, false)
		if buf == nil {
			buf = client.newBufferForEvents(meta.Key, &meta.SessionInfo)
		}
		if status, err := buf.AddBundle(meta.EventBundle); err != nil || status != buffer.Added {
			b.Fatalf("event %d: status %v, error %v", i, status, err)
		}
		if buf.ShouldSendSize() {
			return i + 1, int(buf.BufferLengths())
		}
	}
	b.Fatalf("%d events do not fill a buffer", len(events))
	return 0, 0
}

// BenchmarkAddEvents measures the whole client for one buffer: AddEvents with
// exactly as many events as fill one buffer, the session goroutine building
// it, and sending it (Payload, gzip, HTTP) to an in-process server that only
// drains the body. One op ends when the server has received the buffer.
//
// Sizing the op to exactly one buffer keeps the result independent of b.N:
// no partly filled buffer is left over, and nothing is sent after the timer
// stops. The cost is that AddEvents and the send do not overlap as they would
// under a continuous load. Sending one buffer per op also means one session.
//
// Each op copies its events first, because AddEvents mutates them; the copy
// is at most about 2% of the time and 8% of the allocations of an op.
func BenchmarkAddEvents(b *testing.B) {
	for _, groupBy := range []int{3, 32} {
		b.Run("groupBy="+strconv.Itoa(groupBy), func(b *testing.B) {
			benchmarkAddEvents(b, groupBy)
		})
	}
}

func benchmarkAddEvents(b *testing.B, groupBy int) {
	// Twice the events a buffer can hold: enough to find the boundary.
	events, keys := benchEvents(b, 2*int(buffer.LimitBufferSize)/1000, groupBy)

	server := dummyserver.New()
	received := make(chan struct{}, 1)
	handler := server.Handler()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler.ServeHTTP(w, r)
		received <- struct{}{}
	}))
	b.Cleanup(ts.Close)

	defaults := buffer_config.NewDefaultDataSetBufferSettings()
	bufferSettings, err := defaults.WithOptions(
		buffer_config.WithGroupBy(keys),
		// Buffers are sent by size only, never by a timer.
		buffer_config.WithMaxLifetime(time.Hour),
		buffer_config.WithPurgeOlderThan(3*time.Hour),
		// Shutdown polls for completion at the retry interval; use the minimum.
		buffer_config.WithRetryInitialInterval(50*time.Millisecond),
		buffer_config.WithRetryMaxInterval(time.Second),
	)
	if err != nil {
		b.Fatal(err)
	}
	cfg := &config.DataSetConfig{
		Endpoint:           ts.URL,
		Tokens:             config.DataSetTokens{WriteLog: "token"},
		BufferSettings:     *bufferSettings,
		ServerHostSettings: server_host_config.DataSetServerHostSettings{ServerHost: "bench"},
	}
	client, err := NewClient(cfg, &http.Client{}, zap.NewNop(), nil, nil)
	if err != nil {
		b.Fatal(err)
	}

	perBuffer, bufferBytes := eventsPerBuffer(b, client, events)
	batch := events[:perBuffer]

	sendOne := func() {
		if err := client.AddEvents(cloneBatch(batch)); err != nil {
			b.Fatal(err)
		}
		select {
		case <-received:
		case <-time.After(30 * time.Second):
			b.Fatalf("no buffer sent after %d events; eventsPerBuffer is wrong", perBuffer)
		}
	}

	sendOne() // warm up: connection, first buffer
	b.SetBytes(int64(bufferBytes))
	b.ReportAllocs()
	ops := 0
	for b.Loop() {
		sendOne()
		ops++
	}
	b.ReportMetric(float64(ops*perBuffer)/b.Elapsed().Seconds(), "events/s")

	if err := client.Shutdown(); err != nil {
		b.Fatal(err)
	}
	stats := client.statistics
	want := uint64((ops + 1) * perBuffer)
	if stats.EventsProcessed() != want || stats.EventsDropped() != 0 || stats.EventsBroken() != 0 {
		b.Fatalf("sent %d events, processed %d, dropped %d, broken %d",
			want, stats.EventsProcessed(), stats.EventsDropped(), stats.EventsBroken())
	}
	if st := server.Stats(); st.Failures != 0 || st.Requests != uint64(ops+1) {
		b.Fatalf("server saw %d requests (%d failed), want %d", st.Requests, st.Failures, ops+1)
	}
}
