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

package statistics

import (
	"context"
	"sort"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/zap"

	"github.com/scalyr/dataset-go/pkg/meter_config"
)

// sdkStatistics returns Statistics that record into an OTel SDK meter read by
// the returned manual reader, as in the collector.
func sdkStatistics(t *testing.T, provider *sdkmetric.MeterProvider, entity, name string) *Statistics {
	t.Helper()
	var m metric.Meter = provider.Meter("test")
	stats, err := NewStatistics(meter_config.NewMeterConfig(&m, entity, name), zap.NewNop())
	require.NoError(t, err)
	return stats
}

func newSDKProvider(t *testing.T) (*sdkmetric.MeterProvider, *sdkmetric.ManualReader) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.Background())) })
	return provider, reader
}

// updateEveryMetric changes every metric of stats once.
func updateEveryMetric(stats *Statistics) {
	stats.AddEventsEnteredAdd(1)
	stats.AddEventsExitedAdd(1)
	stats.BuffersEnqueuedAdd(1)
	stats.BuffersProcessedAdd(1)
	stats.BuffersDroppedAdd(1)
	stats.BuffersBrokenAdd(1)
	stats.EventsEnqueuedAdd(3)
	stats.EventsProcessedAdd(2)
	stats.EventsDroppedAdd(1)
	stats.EventsBrokenAdd(1)
	stats.EventsMoveProcessedToDropped(1)
	stats.BytesAPISentAdd(1)
	stats.BytesAPIAcceptedAdd(1)
	stats.SessionsOpenedAdd(1)
	stats.SessionsClosedAdd(1)
	stats.SessionInfoTrimmedAdd(1)
	stats.PayloadSizeRecord(100)
	stats.ResponseTimeRecord(time.Millisecond)
}

// pointAttributes returns, for every metric, the attribute sets of its data
// points, encoded and sorted.
func pointAttributes(t *testing.T, reader *sdkmetric.ManualReader) map[string][]string {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	got := map[string][]string{}
	add := func(name string, set attribute.Set) {
		got[name] = append(got[name], set.Encoded(attribute.DefaultEncoder()))
	}
	for _, sm := range rm.ScopeMetrics {
		for _, md := range sm.Metrics {
			switch data := md.Data.(type) {
			case metricdata.Sum[int64]:
				for _, dp := range data.DataPoints {
					add(md.Name, dp.Attributes)
				}
			case metricdata.Histogram[int64]:
				for _, dp := range data.DataPoints {
					add(md.Name, dp.Attributes)
				}
			default:
				t.Fatalf("metric %s has unexpected data %T", md.Name, md.Data)
			}
		}
	}
	for _, sets := range got {
		sort.Strings(sets)
	}
	return got
}

// metricNames are the names of every metric, a contract with the dashboards
// built on them.
var metricNames = []string{
	"dataset.add_events_entered",
	"dataset.add_events_left",
	"dataset.buffers_enqueued",
	"dataset.buffers_processed",
	"dataset.buffers_dropped",
	"dataset.buffers_broken",
	"dataset.events_enqueued",
	"dataset.events_processed",
	"dataset.events_dropped",
	"dataset.events_broken",
	"dataset.bytes_api_sent",
	"dataset.bytes_api_accepted",
	"dataset.sessions_started",
	"dataset.sessions_finished",
	"dataset.session_info_trimmed",
	"dataset.payload_size",
	"dataset.response_time",
}

// Every metric is exported with exactly the attributes entity and name.
func TestMetricAttributes(t *testing.T) {
	cases := []struct {
		name         string
		entity, inst string
	}{
		{"typical", "exporter", "dataset/logs"},
		{"empty values", "", ""},
		{"unusual characters", "ent=ity,", "náme \"x\"\n"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			provider, reader := newSDKProvider(t)
			stats := sdkStatistics(t, provider, c.entity, c.inst)

			updateEveryMetric(stats)
			// a second update must land in the same data point
			updateEveryMetric(stats)

			set := attribute.NewSet(
				attribute.String("entity", c.entity),
				attribute.String("name", c.inst),
			)
			want := set.Encoded(attribute.DefaultEncoder())
			got := pointAttributes(t, reader)
			for _, name := range metricNames {
				assert.Equal(t, []string{want}, got[name], name)
			}
			assert.Len(t, got, len(metricNames))
		})
	}
}

// Two clients on one meter provider are told apart by their attributes, and
// one does not change the attributes of the other.
func TestMetricAttributesOfTwoClients(t *testing.T) {
	provider, reader := newSDKProvider(t)
	first := sdkStatistics(t, provider, "e", "first")
	second := sdkStatistics(t, provider, "e", "second")

	updateEveryMetric(first)
	updateEveryMetric(second)

	enc := func(name string) string {
		set := attribute.NewSet(attribute.String("entity", "e"), attribute.String("name", name))
		return set.Encoded(attribute.DefaultEncoder())
	}
	want := []string{enc("first"), enc("second")}
	sort.Strings(want)
	got := pointAttributes(t, reader)
	for _, name := range metricNames {
		assert.Equal(t, want, got[name], name)
	}
}

// A metric update runs for every AddEvents call and every buffer, so it must
// not allocate: the attribute set is built once, not on every update.
func TestMetricUpdateDoesNotAllocate(t *testing.T) {
	provider, _ := newSDKProvider(t)
	newStats := map[string]func(t *testing.T) *Statistics{
		"with SDK meter": func(t *testing.T) *Statistics { return sdkStatistics(t, provider, "e", "n") },
	}
	for _, tt := range tests {
		newStats[tt.name] = func(t *testing.T) *Statistics {
			stats, err := NewStatistics(tt.meter, zap.NewNop())
			require.NoError(t, err)
			return stats
		}
	}
	for name, newStat := range newStats {
		t.Run(name, func(t *testing.T) {
			stats := newStat(t)
			// the first update of an attribute set creates its data point
			updateEveryMetric(stats)

			updates := map[string]func(){
				"counter":   func() { stats.EventsEnqueuedAdd(1) },
				"decrement": func() { stats.EventsMoveProcessedToDropped(1) },
				"payload":   func() { stats.PayloadSizeRecord(1000) },
				"response":  func() { stats.ResponseTimeRecord(time.Millisecond) },
			}
			stats.EventsProcessedAdd(1000)
			for name, update := range updates {
				assert.Zero(t, testing.AllocsPerRun(100, update), name)
			}
		})
	}
}
