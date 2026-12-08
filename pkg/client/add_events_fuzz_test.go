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
	"math"
	"net/http"
	"net/http/httptest"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
	"github.com/scalyr/dataset-go/pkg/buffer_config"
	"github.com/scalyr/dataset-go/pkg/server_host_config"
	"github.com/scalyr/dataset-go/pkg/statistics"
)

// fuzzDeadline is far above what an iteration needs. It separates a call that
// is slow from one that never returns, and names the call that did not.
const fuzzDeadline = 20 * time.Second

// within runs fn and fails the test when it does not return in fuzzDeadline.
func within(t *testing.T, what string, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(fuzzDeadline):
		t.Fatalf("%s did not return in %s", what, fuzzDeadline)
	}
}

// fuzzClient is a client for one fuzz iteration. It sends to url with the
// short retry window (see newFuzzClient), so an iteration is fast.
type fuzzClient struct {
	t          *testing.T
	client     *DataSetClient
	httpClient *http.Client
	baseline   int
}

func newFuzzClient(t *testing.T, url string, groupBy []string) *fuzzClient {
	t.Helper()
	cfg := newDataSetConfig(url, *newBufferSettings(
		buffer_config.WithRetryInitialInterval(buffer_config.MinimalInitialInterval),
		buffer_config.WithRetryMaxInterval(buffer_config.MinimalMaxInterval),
		buffer_config.WithRetryMaxElapsedTime(buffer_config.MinimalMaxElapsedTime),
		buffer_config.WithRetryShutdownTimeout(buffer_config.MinimalRetryShutdownTimeout),
		buffer_config.WithGroupBy(groupBy),
	), server_host_config.NewDefaultDataSetServerHostSettings())
	// no keep-alive: an idle connection is a goroutine that outlives the client
	httpClient := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: 5 * time.Second}
	baseline := runtime.NumGoroutine()
	sc, err := NewClient(cfg, httpClient, zap.NewNop(), nil, nil)
	require.NoError(t, err)
	// The config does not accept a retry window under a second, and a response
	// that is retried would make every iteration take that long. The client
	// reads the settings when it retries, so they are shortened here.
	sc.Config.BufferSettings.RetryMaxElapsedTime = 150 * time.Millisecond
	sc.Config.BufferSettings.RetryMaxInterval = 50 * time.Millisecond
	return &fuzzClient{t: t, client: sc, httpClient: httpClient, baseline: baseline}
}

// finish shuts the client down and checks what must hold after any input: the
// shutdown returns, every event and buffer that was accepted is accounted for,
// and no goroutine of the client is left. The server must be closed by the
// caller before it calls finish, which is why it is passed as a function.
func (fc *fuzzClient) finish(closeServer func()) *statistics.ExportedStatistics {
	t := fc.t
	t.Helper()
	within(t, "Shutdown", func() { _ = fc.client.Shutdown() })
	closeServer()
	fc.httpClient.CloseIdleConnections()

	stats := fc.client.Statistics()
	require.NotNil(t, stats)
	for name, q := range map[string]statistics.QueueStats{"events": stats.Events, "buffers": stats.Buffers} {
		require.Equal(t, q.Enqueued(), q.Processed()+q.Dropped()+q.Broken(),
			"%s: enqueued must equal processed + dropped + broken", name)
	}

	// The count is polled on this goroutine, as in shutdownOnCleanup. An
	// iteration starts after the previous one has finished, so the baseline is
	// reached once the client's goroutines have exited.
	deadline := time.Now().Add(5 * time.Second)
	for runtime.NumGoroutine() > fc.baseline && time.Now().Before(deadline) {
		runtime.Gosched()
		time.Sleep(10 * time.Millisecond)
	}
	require.LessOrEqual(t, runtime.NumGoroutine(), fc.baseline, "client goroutines still running after Shutdown")
	return stats
}

// FuzzAddEventsResponse sends one event to a server that answers with an
// arbitrary status and body. The client must not panic, hang or lose count of
// the event, whatever the response (a null or non-object body used to crash it).
func FuzzAddEventsResponse(f *testing.F) {
	// The regression seeds are files in testdata/fuzz/FuzzAddEventsResponse.
	f.Add(uint16(200), `{"status":"success","bytesCharged":42}`)
	f.Add(uint16(200), `{"status":"error/client/badParam","message":"bad"}`)
	f.Add(uint16(429), `{"status":"error/server/backoff"}`)
	f.Fuzz(func(t *testing.T, status uint16, body string) {
		// WriteHeader panics outside 100-999; 600 and above are not HTTP
		code := 100 + int(status)%500
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(code)
			_, _ = w.Write([]byte(body))
		}))
		defer server.Close()
		fc := newFuzzClient(t, server.URL, nil)

		within(t, "AddEvents", func() {
			_ = fc.client.AddEvents([]*add_events.EventBundle{{
				Event:  &add_events.Event{Thread: "T", Sev: 3, Ts: "0", Attrs: map[string]interface{}{"message": "fuzz"}},
				Thread: &add_events.Thread{Id: "T", Name: "thread"},
			}})
		})
		stats := fc.finish(server.Close)
		require.Equal(t, uint64(1), stats.Events.Enqueued())
	})
}

// fuzzBundleOfKind builds the bundle number i of a batch. The kinds are the
// shapes that crashed or could crash the client: no bundle, no event, no
// attributes, a server host that is not a string, and values that JSON cannot
// encode.
func fuzzBundleOfKind(kind uint8, msg, host string) *add_events.EventBundle {
	event := func(attrs map[string]interface{}) *add_events.EventBundle {
		return &add_events.EventBundle{Event: &add_events.Event{
			Thread: "T", Sev: 3, Ts: "0", ServerHost: host, Attrs: attrs,
		}}
	}
	// the client reads the host from the attributes only when the event has none
	attrHost := func(attrs map[string]interface{}) *add_events.EventBundle {
		b := event(attrs)
		b.Event.ServerHost = ""
		return b
	}
	switch kind % 14 {
	case 0:
		return nil
	case 1:
		return &add_events.EventBundle{Thread: &add_events.Thread{Id: msg}}
	case 2:
		return event(nil)
	case 3:
		return attrHost(map[string]interface{}{add_events.AttrServerHost: 42})
	case 4:
		return attrHost(map[string]interface{}{add_events.AttrServerHost: nil})
	case 5:
		return attrHost(map[string]interface{}{add_events.AttrServerHost: map[string]interface{}{msg: host}})
	case 6:
		return attrHost(map[string]interface{}{add_events.AttrServerHost: []string{msg}, add_events.AttrLogFile: 1.5})
	case 7:
		return event(map[string]interface{}{"message": math.NaN(), msg: math.Inf(1)})
	case 8:
		return event(map[string]interface{}{"message": make(chan int)})
	case 9:
		return event(map[string]interface{}{"message": func() {}})
	case 10:
		b := event(map[string]interface{}{"message": msg})
		b.Thread = &add_events.Thread{}
		b.Log = &add_events.Log{}
		return b
	case 11:
		b := attrHost(map[string]interface{}{add_events.AttrServerHost: msg, add_events.AttrLogFile: host})
		b.Log = &add_events.Log{Id: msg, Attrs: map[string]interface{}{msg: host}}
		return b
	case 12:
		return event(map[string]interface{}{"message": msg, "n": int64(math.MinInt64), "b": []byte(host), msg: nil})
	default:
		return event(map[string]interface{}{"message": msg, "nested": map[string]interface{}{host: []interface{}{msg, nil, 1}}})
	}
}

// FuzzAddEvents sends batches of bundles of odd shapes to a server that
// accepts everything. AddEvents may reject a bundle, but it must not panic, and
// the events it accepted must add up: enqueued = processed + dropped + broken.
func FuzzAddEvents(f *testing.F) {
	// The regression seeds are files in testdata/fuzz/FuzzAddEvents.
	f.Add("message", "host", uint8(11), uint8(3), uint8(0))
	f.Add("", "", uint8(0), uint8(14), uint8(1))
	f.Fuzz(func(t *testing.T, msg, host string, firstKind, count, groupBy uint8) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"status":"success","bytesCharged":1}`))
		}))
		defer server.Close()
		var groupByKeys []string
		if groupBy&1 != 0 {
			groupByKeys = []string{add_events.AttrServerHost, add_events.AttrLogFile, msg}
		}
		fc := newFuzzClient(t, server.URL, groupByKeys)

		bundles := make([]*add_events.EventBundle, 0, int(count)%16)
		for i := 0; i < int(count)%16; i++ {
			bundles = append(bundles, fuzzBundleOfKind(firstKind+uint8(i), msg, host))
		}
		within(t, "AddEvents", func() { _ = fc.client.AddEvents(bundles) })
		fc.finish(server.Close)
	})
}
