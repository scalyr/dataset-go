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
	"math"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/zap"

	"github.com/scalyr/dataset-go/pkg/meter_config"
)

func TestEventsMoveProcessedToDropped(t *testing.T) {
	cases := []struct {
		name               string
		processed, dropped uint64
		move               uint64
		wantProc, wantDrop uint64
	}{
		{"all of them", 5, 0, 5, 0, 5},
		{"some of them", 5, 1, 3, 2, 4},
		{"zero is a no-op", 5, 1, 0, 5, 1},
		{"from nothing", 0, 0, 0, 0, 0},
		{"more than processed is capped", 2, 0, 3, 0, 2},
		{"max uint64 is capped", 7, 0, math.MaxUint64, 0, 7},
	}
	for _, tt := range tests {
		for _, c := range cases {
			t.Run(tt.name+"/"+c.name, func(t *testing.T) {
				stats, err := NewStatistics(tt.meter, zap.NewNop())
				require.NoError(t, err)
				stats.EventsEnqueuedAdd(c.processed + c.dropped)
				stats.EventsProcessedAdd(c.processed)
				stats.EventsDroppedAdd(c.dropped)

				stats.EventsMoveProcessedToDropped(c.move)

				assert.Equal(t, c.wantProc, stats.EventsProcessed())
				assert.Equal(t, c.wantDrop, stats.EventsDropped())
				// the invariant Enqueued = Processed + Dropped + Broken holds
				assert.Equal(t, stats.EventsEnqueued(), stats.EventsProcessed()+stats.EventsDropped()+stats.EventsBroken())
				assert.Equal(t, uint64(0), stats.Export(time.Second).Events.Waiting())
			})
		}
	}
}

// Moves from many goroutines neither lose nor invent events.
func TestEventsMoveProcessedToDroppedConcurrently(t *testing.T) {
	stats, err := NewStatistics(nil, zap.NewNop())
	require.NoError(t, err)
	const workers, perWorker = 8, 1000
	stats.EventsProcessedAdd(workers * perWorker)

	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range perWorker {
				stats.EventsMoveProcessedToDropped(1)
			}
		}()
	}
	wg.Wait()

	assert.Equal(t, uint64(0), stats.EventsProcessed())
	assert.Equal(t, uint64(workers*perWorker), stats.EventsDropped())
}

// The OTel counters follow the internal ones: events_processed goes down by
// what events_dropped goes up.
func TestEventsMoveProcessedToDroppedUpdatesMeter(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer func() { assert.NoError(t, provider.Shutdown(context.Background())) }()
	m := provider.Meter("test")
	var mm metric.Meter = m
	stats, err := NewStatistics(meter_config.NewMeterConfig(&mm, "e", "n"), zap.NewNop())
	require.NoError(t, err)

	stats.EventsProcessedAdd(10)
	stats.EventsMoveProcessedToDropped(4)
	// capped at what is left, so the meter cannot go negative either
	stats.EventsMoveProcessedToDropped(100)

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	sums := map[string]int64{}
	for _, sm := range rm.ScopeMetrics {
		for _, md := range sm.Metrics {
			if s, ok := md.Data.(metricdata.Sum[int64]); ok {
				for _, dp := range s.DataPoints {
					sums[md.Name] += dp.Value
				}
			}
		}
	}
	assert.Equal(t, int64(0), sums[key("events_processed")])
	assert.Equal(t, int64(10), sums[key("events_dropped")])
}

// The trimmed session infos are an OTel counter too, under a stable name.
func TestSessionInfoTrimmedUpdatesMeter(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer func() { assert.NoError(t, provider.Shutdown(context.Background())) }()
	var mm metric.Meter = provider.Meter("test")
	stats, err := NewStatistics(meter_config.NewMeterConfig(&mm, "e", "n"), zap.NewNop())
	require.NoError(t, err)

	stats.SessionInfoTrimmedAdd(3)

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	var got int64
	for _, sm := range rm.ScopeMetrics {
		for _, md := range sm.Metrics {
			if md.Name != "dataset.session_info_trimmed" {
				continue
			}
			s, ok := md.Data.(metricdata.Sum[int64])
			require.True(t, ok)
			for _, dp := range s.DataPoints {
				got += dp.Value
			}
		}
	}
	assert.Equal(t, int64(3), got)
}

// A view of a client that has not processed anything yet.
func TestExportZeroProcessingTime(t *testing.T) {
	stats, err := NewStatistics(nil, zap.NewNop())
	require.NoError(t, err)

	exp := stats.Export(0)
	require.NotNil(t, exp)
	assert.Equal(t, float64(0), exp.Transfer.ThroughputBpS(), "must not be NaN")
	assert.Equal(t, uint64(0), exp.Events.Enqueued())

	stats.BytesAPIAcceptedAdd(100)
	assert.Equal(t, float64(0), stats.Export(0).Transfer.ThroughputBpS(), "must not be +Inf")
	assert.Equal(t, float64(0), stats.Export(-time.Second).Transfer.ThroughputBpS(), "must not be negative")
}
