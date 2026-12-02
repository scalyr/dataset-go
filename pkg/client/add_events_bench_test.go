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
	"github.com/scalyr/dataset-go/pkg/buffer_config"
	"github.com/scalyr/dataset-go/pkg/config"
	"github.com/scalyr/dataset-go/pkg/server_host_config"
)

const benchBatchSize = 1000

// benchBatch returns benchBatchSize typical events spread over sessions keys
// and carrying a group_by of groupBy attributes, and that group_by.
func benchBatch(b *testing.B, sessions, groupBy int) ([]*add_events.EventBundle, []string) {
	b.Helper()
	cfg := eventgen.Typical
	cfg.Count = benchBatchSize
	cfg.KeyAttr = "session"
	cfg.Keys = sessions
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

// BenchmarkAddEvents measures the whole client: AddEvents, the session
// goroutines filling buffers, and sending them to an in-process server that
// only drains the body. One op is one AddEvents call with benchBatchSize
// events.
//
// The pipeline is back-pressured (unbuffered channels, one request at a time),
// so the time per AddEvents call includes building and sending the buffers
// that fill up meanwhile. Buffers are sent by size only: MaxLifetime is long
// so that no timer fires during the measurement. The partly filled buffers
// left at the end are sent by Shutdown, outside the measurement.
func BenchmarkAddEvents(b *testing.B) {
	for _, sessions := range []int{1, 10} {
		for _, groupBy := range []int{3, 32} {
			b.Run(fmt.Sprintf("sessions=%d/groupBy=%d", sessions, groupBy), func(b *testing.B) {
				benchmarkAddEvents(b, sessions, groupBy)
			})
		}
	}
}

func benchmarkAddEvents(b *testing.B, sessions, groupBy int) {
	batch, keys := benchBatch(b, sessions, groupBy)

	server := dummyserver.New()
	ts := httptest.NewServer(server.Handler())
	b.Cleanup(ts.Close)

	defaults := buffer_config.NewDefaultDataSetBufferSettings()
	bufferSettings, err := defaults.WithOptions(
		buffer_config.WithGroupBy(keys),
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

	b.ReportAllocs()
	calls := 0
	for b.Loop() {
		if err := client.AddEvents(cloneBatch(batch)); err != nil {
			b.Fatal(err)
		}
		calls++
	}
	sent := uint64(calls * len(batch))
	b.ReportMetric(float64(sent)/b.Elapsed().Seconds(), "events/s")

	if err := client.Shutdown(); err != nil {
		b.Fatal(err)
	}
	stats := client.statistics
	if stats.EventsProcessed() != sent || stats.EventsDropped() != 0 || stats.EventsBroken() != 0 {
		b.Fatalf("sent %d events, processed %d, dropped %d, broken %d",
			sent, stats.EventsProcessed(), stats.EventsDropped(), stats.EventsBroken())
	}
	if f := server.Stats().Failures; f != 0 {
		b.Fatalf("server saw %d failed requests", f)
	}
}
