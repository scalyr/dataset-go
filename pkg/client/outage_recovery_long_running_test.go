//go:build long_running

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
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/scalyr/dataset-go/internal/dummyserver"
	"github.com/scalyr/dataset-go/pkg/api/add_events"
	"github.com/scalyr/dataset-go/pkg/buffer_config"
	"github.com/scalyr/dataset-go/pkg/config"
	"github.com/scalyr/dataset-go/pkg/server_host_config"
)

const (
	outageSessionAttr = "session"
	outageMessageAttr = "message"
	outageSessions    = 4
	outageLifetime    = 20 * time.Millisecond
	outageBatchPause  = 2 * outageLifetime
)

// outageServer accepts requests like DataSet, except while down is set: then it
// answers 530 and records nothing. It counts each accepted message, so a
// retried buffer that was already accepted shows up as a duplicate.
type outageServer struct {
	down     atomic.Bool
	failed   atomic.Uint64
	mu       sync.Mutex
	accepted map[string]int
	*httptest.Server
}

func newOutageServer(t *testing.T) *outageServer {
	t.Helper()
	s := &outageServer{accepted: map[string]int{}}
	failing := dummyserver.New(dummyserver.WithHTTPStatus(530)).Handler()
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if s.down.Load() {
			s.failed.Add(1)
			failing.ServeHTTP(w, req)
			return
		}
		cer, err := extract(req)
		if !assert.NoError(t, err) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		s.mu.Lock()
		for _, ev := range cer.Events {
			s.accepted[ev.Attrs[outageMessageAttr].(string)]++
		}
		s.mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"success","message":"success","bytesCharged":1}`))
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *outageServer) acceptedCounts() (unique, duplicates int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, n := range s.accepted {
		unique++
		duplicates += n - 1
	}
	return unique, duplicates
}

func newOutageClient(t *testing.T, url string, maxElapsed time.Duration) *DataSetClient {
	t.Helper()
	defaults := buffer_config.NewDefaultDataSetBufferSettings()
	settings, err := defaults.WithOptions(
		buffer_config.WithGroupBy([]string{outageSessionAttr}),
		buffer_config.WithMaxLifetime(outageLifetime),
		buffer_config.WithRetryInitialInterval(50*time.Millisecond),
		buffer_config.WithRetryMaxInterval(time.Second),
		buffer_config.WithRetryMultiplier(1.5),
		buffer_config.WithRetryMaxElapsedTime(maxElapsed),
		buffer_config.WithRetryShutdownTimeout(30*time.Second),
	)
	require.NoError(t, err)
	cfg := &config.DataSetConfig{
		Endpoint:           url,
		Tokens:             config.DataSetTokens{WriteLog: "AAAA"},
		BufferSettings:     *settings,
		ServerHostSettings: server_host_config.NewDefaultDataSetServerHostSettings(),
	}
	c, err := NewClient(cfg, &http.Client{}, zap.NewNop(), nil, nil)
	require.NoError(t, err)
	return c
}

func outageBatch(from, count int) []*add_events.EventBundle {
	bundles := make([]*add_events.EventBundle, 0, count)
	for i := from; i < from+count; i++ {
		bundles = append(bundles, &add_events.EventBundle{
			Event: &add_events.Event{
				Thread: "T1",
				Sev:    3,
				Ts:     fmt.Sprintf("%d", 1_700_000_000_000_000_000+int64(i)),
				Attrs: map[string]interface{}{
					outageMessageAttr: fmt.Sprintf("outage-%d", i),
					outageSessionAttr: fmt.Sprintf("s%d", i%outageSessions),
				},
			},
			Thread: &add_events.Thread{Id: "T1", Name: "thread"},
		})
	}
	return bundles
}

// sendAll sends total events in batches, as the collector does: a batch that
// AddEvents rejects is sent again. It returns how many rejections it saw.
func sendAll(t *testing.T, c *DataSetClient, total, batchSize int, afterBatch func(batch int)) (rejected int) {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for sent, batch := 0, 0; sent < total; batch++ {
		n := min(batchSize, total-sent)
		for {
			err := c.AddEvents(outageBatch(sent, n))
			if err == nil {
				break
			}
			rejected++
			require.True(t, time.Now().Before(deadline), "AddEvents rejected the batch for too long: %v", err)
			time.Sleep(10 * time.Millisecond)
		}
		sent += n
		if afterBatch != nil {
			afterBatch(batch)
		}
		// The session sends a buffer MaxLifetime after its first event. A
		// pause longer than that sends each batch in a buffer of its own while
		// the events are still coming, so the outage hits many sends.
		time.Sleep(outageBatchPause)
	}
	return rejected
}

// TestOutageThenRecoveryDeliversEverything is the in-process version of the
// reliability test of opentelemetry-exporter-dataset: the server fails for a
// while and then recovers, and no event may be lost or sent twice.
func TestOutageThenRecoveryDeliversEverything(t *testing.T) {
	const (
		total     = 3000
		batchSize = 50
		outageAt  = 10 // batches sent before the server goes down
		outageFor = 1500 * time.Millisecond
	)
	server := newOutageServer(t)
	c := newOutageClient(t, server.URL, 30*time.Second)

	var recovered atomic.Bool
	var timer *time.Timer
	t.Cleanup(func() {
		if timer != nil {
			timer.Stop()
		}
	})
	rejected := sendAll(t, c, total, batchSize, func(batch int) {
		if batch == outageAt {
			server.down.Store(true)
			// Do not send on until the client has seen the failure, so that
			// the rejections do not depend on how fast the buffers are sent.
			defer func() {
				require.Eventually(t, func() bool { return c.LastHttpStatus.Load() == 530 }, 10*time.Second, 10*time.Millisecond,
					"the client never saw the 530")
			}()
			timer = time.AfterFunc(outageFor, func() {
				server.down.Store(false)
				recovered.Store(true)
			})
		}
	})
	require.NoError(t, c.Shutdown())

	assert.True(t, recovered.Load(), "the run ended before the outage did, so it proved nothing")
	assert.Positive(t, server.failed.Load(), "the server never answered 530")
	assert.Positive(t, rejected, "AddEvents never told the caller about the outage (C5)")

	unique, duplicates := server.acceptedCounts()
	assert.Equal(t, total, unique, "events missing at the server")
	assert.Zero(t, duplicates, "events accepted more than once")

	stats := c.Statistics()
	assert.Equal(t, uint64(total), stats.Events.Enqueued())
	assert.Zero(t, stats.Events.Dropped())
	assert.Zero(t, stats.Events.Broken())
	assert.Zero(t, stats.Buffers.Dropped())
	assert.Zero(t, stats.Buffers.Broken())
	assert.Zero(t, stats.Buffers.Waiting())
	assert.Equal(t, stats.Buffers.Enqueued(), stats.Buffers.Processed())
}

// TestOutageLongerThanRetryBudgetIsReported covers the other side: when the
// server stays down past RetryMaxElapsedTime, the buffers are dropped, and
// both the statistics and Shutdown say so instead of losing them silently.
func TestOutageLongerThanRetryBudgetIsReported(t *testing.T) {
	const total = 200
	server := newOutageServer(t)
	server.down.Store(true)
	c := newOutageClient(t, server.URL, time.Second)

	// The caller may be rejected once the client is in the error state; that
	// is fine here, so send what it accepts and do not retry.
	accepted := 0
	for sent := 0; sent < total; sent += 20 {
		if err := c.AddEvents(outageBatch(sent, 20)); err == nil {
			accepted += 20
		}
		time.Sleep(5 * time.Millisecond)
	}
	require.Positive(t, accepted)

	err := c.Shutdown()
	require.Error(t, err, "Shutdown must report that buffers were dropped")

	unique, _ := server.acceptedCounts()
	assert.Zero(t, unique, "nothing can be accepted while the server is down")
	assert.Positive(t, server.failed.Load())

	stats := c.Statistics()
	assert.Positive(t, stats.Buffers.Dropped(), "dropped buffers were not counted")
	assert.Zero(t, stats.Buffers.Processed())
	assert.Zero(t, stats.Buffers.Waiting())
	// every accepted event was lost with its buffer
	assert.Equal(t, uint64(accepted), stats.Events.Enqueued())
	assert.Equal(t, uint64(accepted), stats.Events.Dropped(), "events of dropped buffers were not counted")
	assert.Zero(t, stats.Events.Processed())
	assert.Zero(t, stats.Events.Waiting())
}
