/*
 * Copyright 2023 SentinelOne, Inc.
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
	"math"
	"math/rand"
	"testing"
	"time"

	"github.com/scalyr/dataset-go/pkg/meter_config"

	"go.uber.org/zap"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
)

var (
	meter = otel.Meter("test")
	tests = []struct {
		name  string
		meter *meter_config.MeterConfig
	}{
		{
			name:  "no config",
			meter: nil,
		},
		{
			name:  "no meter",
			meter: meter_config.NewMeterConfig(nil, "e", "n"),
		},
		{
			name:  "with meter",
			meter: meter_config.NewMeterConfig(&meter, "e", "n"),
		},
	}
)

func TestAddEventsEntered(t *testing.T) {
	for _, tt := range tests {
		t.Run(tt.name, func(*testing.T) {
			stats, err := NewStatistics(tt.meter, zap.Must(zap.NewDevelopment()))
			require.Nil(t, err)
			v := uint64(rand.Int())
			stats.AddEventsEnteredAdd(v)
			assert.Equal(t, v, stats.AddEventsEntered())
		})
	}
}

func TestAddEventsExited(t *testing.T) {
	for _, tt := range tests {
		t.Run(tt.name, func(*testing.T) {
			stats, err := NewStatistics(tt.meter, zap.Must(zap.NewDevelopment()))
			require.Nil(t, err)
			v := uint64(rand.Int())
			stats.AddEventsExitedAdd(v)
			assert.Equal(t, v, stats.AddEventsExited())
		})
	}
}

func TestBuffersEnqueued(t *testing.T) {
	for _, tt := range tests {
		t.Run(tt.name, func(*testing.T) {
			stats, err := NewStatistics(tt.meter, zap.Must(zap.NewDevelopment()))
			require.Nil(t, err)
			v := uint64(rand.Int())
			stats.BuffersEnqueuedAdd(v)
			assert.Equal(t, v, stats.BuffersEnqueued())
		})
	}
}

func TestBuffersProcessed(t *testing.T) {
	for _, tt := range tests {
		t.Run(tt.name, func(*testing.T) {
			stats, err := NewStatistics(tt.meter, zap.Must(zap.NewDevelopment()))

			require.Nil(t, err)
			v := uint64(rand.Int())
			stats.BuffersProcessedAdd(v)
			assert.Equal(t, v, stats.BuffersProcessed())
		})
	}
}

func TestBuffersDropped(t *testing.T) {
	for _, tt := range tests {
		t.Run(tt.name, func(*testing.T) {
			stats, err := NewStatistics(tt.meter, zap.Must(zap.NewDevelopment()))

			require.Nil(t, err)
			v := uint64(rand.Int())
			stats.BuffersDroppedAdd(v)
			assert.Equal(t, v, stats.BuffersDropped())
		})
	}
}

func TestBuffersBroken(t *testing.T) {
	for _, tt := range tests {
		t.Run(tt.name, func(*testing.T) {
			stats, err := NewStatistics(tt.meter, zap.Must(zap.NewDevelopment()))
			require.Nil(t, err)
			v := uint64(rand.Int())
			stats.BuffersBrokenAdd(v)
			assert.Equal(t, v, stats.BuffersBroken())
		})
	}
}

func TestEventsEnqueued(t *testing.T) {
	for _, tt := range tests {
		t.Run(tt.name, func(*testing.T) {
			stats, err := NewStatistics(tt.meter, zap.Must(zap.NewDevelopment()))
			require.Nil(t, err)
			v := uint64(rand.Int())
			stats.EventsEnqueuedAdd(v)
			assert.Equal(t, v, stats.EventsEnqueued())
		})
	}
}

func TestEventsProcessed(t *testing.T) {
	for _, tt := range tests {
		t.Run(tt.name, func(*testing.T) {
			stats, err := NewStatistics(tt.meter, zap.Must(zap.NewDevelopment()))

			require.Nil(t, err)
			v := uint64(rand.Int())
			stats.EventsProcessedAdd(v)
			assert.Equal(t, v, stats.EventsProcessed())
		})
	}
}

func TestEventsDropped(t *testing.T) {
	for _, tt := range tests {
		t.Run(tt.name, func(*testing.T) {
			stats, err := NewStatistics(tt.meter, zap.Must(zap.NewDevelopment()))

			require.Nil(t, err)
			v := uint64(rand.Int())
			stats.EventsDroppedAdd(v)
			assert.Equal(t, v, stats.EventsDropped())
		})
	}
}

func TestEventsBroken(t *testing.T) {
	for _, tt := range tests {
		t.Run(tt.name, func(*testing.T) {
			stats, err := NewStatistics(tt.meter, zap.Must(zap.NewDevelopment()))
			require.Nil(t, err)
			v := uint64(rand.Int())
			stats.EventsBrokenAdd(v)
			assert.Equal(t, v, stats.EventsBroken())
		})
	}
}

func TestBytesAPISent(t *testing.T) {
	for _, tt := range tests {
		t.Run(tt.name, func(*testing.T) {
			stats, err := NewStatistics(tt.meter, zap.Must(zap.NewDevelopment()))
			require.Nil(t, err)
			v := uint64(rand.Int())
			stats.BytesAPISentAdd(v)
			assert.Equal(t, v, stats.BytesAPISent())
		})
	}
}

func TestBytesAPIAccepted(t *testing.T) {
	for _, tt := range tests {
		t.Run(tt.name, func(*testing.T) {
			stats, err := NewStatistics(tt.meter, zap.Must(zap.NewDevelopment()))
			require.Nil(t, err)
			v := uint64(rand.Int())
			stats.BytesAPIAcceptedAdd(v)
			assert.Equal(t, v, stats.BytesAPIAccepted())
		})
	}
}

func TestSessionsOpened(t *testing.T) {
	for _, tt := range tests {
		t.Run(tt.name, func(*testing.T) {
			stats, err := NewStatistics(tt.meter, zap.Must(zap.NewDevelopment()))
			require.Nil(t, err)
			v := uint64(rand.Int())
			stats.SessionsOpenedAdd(v)
			assert.Equal(t, v, stats.SessionsOpened())
		})
	}
}

func TestSessionsClosed(t *testing.T) {
	for _, tt := range tests {
		t.Run(tt.name, func(*testing.T) {
			stats, err := NewStatistics(tt.meter, zap.Must(zap.NewDevelopment()))
			require.Nil(t, err)
			v := uint64(rand.Int())
			stats.SessionsClosedAdd(v)
			assert.Equal(t, v, stats.SessionsClosed())
		})
	}
}

func TestSessionInfoTrimmed(t *testing.T) {
	for _, tt := range tests {
		t.Run(tt.name, func(*testing.T) {
			stats, err := NewStatistics(tt.meter, zap.Must(zap.NewDevelopment()))
			require.Nil(t, err)
			assert.Equal(t, uint64(0), stats.SessionInfoTrimmed())
			v := uint64(rand.Int())
			stats.SessionInfoTrimmedAdd(v)
			assert.Equal(t, v, stats.SessionInfoTrimmed())
			assert.Equal(t, v, stats.Export(time.Second).Sessions.SessionInfoTrimmed())
		})
	}
}

func TestPayloadSizeRecord(t *testing.T) {
	for _, tt := range tests {
		t.Run(tt.name, func(*testing.T) {
			stats, err := NewStatistics(tt.meter, zap.Must(zap.NewDevelopment()))
			require.Nil(t, err)
			v := int64(rand.Int())
			stats.PayloadSizeRecord(v)
		})
	}
}

func TestResponseTimeRecord(t *testing.T) {
	for _, tt := range tests {
		t.Run(tt.name, func(*testing.T) {
			stats, err := NewStatistics(tt.meter, zap.Must(zap.NewDevelopment()))
			require.Nil(t, err)
			v := int64(rand.Int())
			stats.ResponseTimeRecord(time.Duration(v))
		})
	}
}

func TestExport(t *testing.T) {
	stats, err := NewStatistics(nil, zap.Must(zap.NewDevelopment()))
	require.Nil(t, err)

	stats.AddEventsEnteredAdd(5000)
	stats.AddEventsExitedAdd(500)

	stats.BuffersEnqueuedAdd(1000)
	stats.BuffersProcessedAdd(100)
	stats.BuffersDroppedAdd(10)
	stats.BuffersBrokenAdd(1)

	stats.EventsEnqueuedAdd(2000)
	stats.EventsProcessedAdd(200)
	stats.EventsDroppedAdd(20)
	stats.EventsBrokenAdd(2)

	stats.BytesAPISentAdd(3000)
	stats.BytesAPIAcceptedAdd(300)

	stats.SessionsOpenedAdd(4000)
	stats.SessionsClosedAdd(400)
	stats.SessionInfoTrimmedAdd(40)

	exp := stats.Export(time.Second)
	assert.Equal(t, &ExportedStatistics{
		AddEvents: AddEventsStats{
			entered:        5000,
			exited:         500,
			processingTime: time.Second,
		},
		Buffers: QueueStats{
			enqueued:       1000,
			processed:      100,
			dropped:        10,
			broken:         1,
			processingTime: time.Second,
		},
		Events: QueueStats{
			enqueued:       2000,
			processed:      200,
			dropped:        20,
			broken:         2,
			processingTime: time.Second,
		},
		Transfer: TransferStats{
			bytesSent:        3000,
			bytesAccepted:    300,
			buffersProcessed: 100,
			processingTime:   time.Second,
		},
		Sessions: SessionsStats{
			sessionsOpened:     4000,
			sessionsClosed:     400,
			sessionInfoTrimmed: 40,
		},
	}, exp)

	assert.Equal(t, exp.AddEvents.Entered(), uint64(5000))
	assert.Equal(t, exp.AddEvents.Exited(), uint64(500))
	assert.Equal(t, exp.AddEvents.Waiting(), uint64(4500))
	assert.Equal(t, exp.AddEvents.ProcessingTime(), time.Second)

	assert.Equal(t, exp.Buffers.Enqueued(), uint64(1000))
	assert.Equal(t, exp.Buffers.Processed(), uint64(100))
	assert.Equal(t, exp.Buffers.Dropped(), uint64(10))
	assert.Equal(t, exp.Buffers.Broken(), uint64(1))
	assert.Equal(t, exp.Buffers.Waiting(), uint64(889))
	assert.Equal(t, exp.Buffers.ProcessingTime(), time.Second)
	assert.InDelta(t, 100.0/111, exp.Buffers.SuccessRate(), 1e-9)

	assert.Equal(t, exp.Events.Enqueued(), uint64(2000))
	assert.Equal(t, exp.Events.Processed(), uint64(200))
	assert.Equal(t, exp.Events.Dropped(), uint64(20))
	assert.Equal(t, exp.Events.Broken(), uint64(2))
	assert.Equal(t, exp.Events.Waiting(), uint64(1778))
	assert.Equal(t, exp.Events.ProcessingTime(), time.Second)
	assert.InDelta(t, 200.0/222, exp.Events.SuccessRate(), 1e-9)

	assert.Equal(t, exp.Transfer.BytesSent(), uint64(3000))
	assert.Equal(t, exp.Transfer.BytesAccepted(), uint64(300))
	assert.Equal(t, exp.Transfer.BuffersProcessed(), uint64(100))
	assert.Equal(t, exp.Transfer.SuccessRate(), float64(0.1))
	assert.Equal(t, exp.Transfer.ThroughputBpS(), float64(300))
	assert.Equal(t, exp.Transfer.AvgBufferBytes(), float64(3))
	assert.Equal(t, exp.Transfer.ProcessingTime(), time.Second)

	assert.Equal(t, exp.Sessions.SessionsOpened(), uint64(4000))
	assert.Equal(t, exp.Sessions.SessionsClosed(), uint64(400))
	assert.Equal(t, exp.Sessions.SessionsActive(), uint64(3600))
	assert.Equal(t, exp.Sessions.SessionInfoTrimmed(), uint64(40))
}

func TestExportNoTraffic(t *testing.T) {
	stats, err := NewStatistics(nil, zap.Must(zap.NewDevelopment()))
	require.Nil(t, err)

	exp := stats.Export(time.Second)
	assert.Equal(t, exp.Events.SuccessRate(), float64(0))
	assert.Equal(t, exp.Buffers.SuccessRate(), float64(0))
	assert.Equal(t, exp.Transfer.SuccessRate(), float64(0))
	assert.Equal(t, exp.Transfer.ThroughputBpS(), float64(0))
	assert.Equal(t, exp.Transfer.AvgBufferBytes(), float64(0))
}

func TestNewStatisticsWithoutLoggerOrMeter(t *testing.T) {
	var nilMeter metric.Meter
	for name, cfg := range map[string]*meter_config.MeterConfig{
		"nil config":    nil,
		"nil pointer":   meter_config.NewMeterConfig(nil, "e", "n"),
		"nil interface": meter_config.NewMeterConfig(&nilMeter, "e", "n"),
	} {
		t.Run(name, func(t *testing.T) {
			stats, err := NewStatistics(cfg, nil)
			require.NoError(t, err)
			stats.EventsEnqueuedAdd(1)
			assert.Equal(t, uint64(1), stats.EventsEnqueued())
		})
	}
}

func TestQueueStatsDoNotWrap(t *testing.T) {
	tests := []struct {
		name        string
		stats       QueueStats
		waiting     uint64
		successRate float64
	}{
		{"more dropped than processed", QueueStats{enqueued: 4, processed: 1, dropped: 3}, 0, 0.25},
		{"more broken than processed", QueueStats{enqueued: 4, processed: 1, broken: 3}, 0, 0.25},
		{"failed equals processed", QueueStats{enqueued: 4, processed: 2, dropped: 1, broken: 1}, 0, 0.5},
		{"done read ahead of enqueued", QueueStats{enqueued: 5, processed: 6}, 0, 1},
		{"nothing done", QueueStats{enqueued: 5}, 5, 0},
		{"all processed", QueueStats{enqueued: 5, processed: 5}, 0, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.waiting, tt.stats.Waiting())
			assert.Equal(t, tt.successRate, tt.stats.SuccessRate())
		})
	}
}

// Dropped and broken items are not part of processed, so the success rate is
// the processed share of everything that is done.
func TestQueueStatsSuccessRate(t *testing.T) {
	tests := []struct {
		name  string
		stats QueueStats
		want  float64
	}{
		{"nothing done", QueueStats{}, 0},
		{"nothing done yet", QueueStats{enqueued: 5}, 0},
		{"all processed", QueueStats{processed: 10}, 1},
		{"one of ten dropped", QueueStats{processed: 9, dropped: 1}, 0.9},
		{"one of ten broken", QueueStats{processed: 9, broken: 1}, 0.9},
		{"half dropped", QueueStats{processed: 3, dropped: 3}, 0.5},
		{"all dropped", QueueStats{dropped: 5}, 0},
		{"all broken", QueueStats{broken: 5}, 0},
		{"dropped and broken", QueueStats{processed: 2, dropped: 1, broken: 1}, 0.5},
		{"sum beyond uint64", QueueStats{processed: math.MaxUint64, dropped: math.MaxUint64}, 0.5},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := tt.stats.SuccessRate()
			assert.InDelta(t, tt.want, got, 1e-9)
			assert.False(t, math.IsNaN(got) || math.IsInf(got, 0))
		})
	}
}

func TestAddEventsStatsWaitingDoesNotWrap(t *testing.T) {
	assert.Equal(t, uint64(0), AddEventsStats{entered: 1, exited: 2}.Waiting())
	assert.Equal(t, uint64(0), AddEventsStats{entered: 2, exited: 2}.Waiting())
	assert.Equal(t, uint64(1), AddEventsStats{entered: 3, exited: 2}.Waiting())
	assert.Equal(t, uint64(0), AddEventsStats{}.Waiting())
	assert.Equal(t, uint64(0), AddEventsStats{exited: math.MaxUint64}.Waiting())
	assert.Equal(t, uint64(math.MaxUint64), AddEventsStats{entered: math.MaxUint64}.Waiting())
}
