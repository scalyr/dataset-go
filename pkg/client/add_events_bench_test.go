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
	"sync"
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

// benchSessionAttr is the group_by attribute that selects the session.
const benchSessionAttr = "session"

// benchEvents returns count events of one fixed size, all for session 0,
// with a group_by of groupBy attributes, and that group_by. cfg gives the
// event shape; its Count, KeyAttr and Keys are overwritten.
func benchEvents(b *testing.B, cfg eventgen.Config, count, groupBy int) ([]*add_events.EventBundle, []string) {
	b.Helper()
	cfg.MsgLenSigma = 0
	cfg.Count = count
	cfg.KeyAttr = benchSessionAttr
	cfg.Keys = 1
	bundles, err := eventgen.Bundles(cfg)
	if err != nil {
		b.Fatal(err)
	}
	keys := []string{benchSessionAttr}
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

// sessionValue is the value of benchSessionAttr for session s. All values
// have the same length, so every session's buffers hold the same events.
func sessionValue(s int) string {
	return "key-" + strconv.Itoa(1000+s)
}

// cloneFor copies what AddEvents mutates (the event and its attributes), so
// that a template can be sent again, and moves the copy to session s. The
// exporter builds fresh bundles for every call too.
func cloneFor(src *add_events.EventBundle, s int) *add_events.EventBundle {
	event := *src.Event
	event.Attrs = maps.Clone(src.Event.Attrs)
	event.Attrs[benchSessionAttr] = sessionValue(s)
	return &add_events.EventBundle{Event: &event, Thread: src.Thread, Log: src.Log}
}

// fillBuffer runs the client's own key extraction and buffering on copies
// of events for session s. With limit 0 it adds events until the client
// would send the buffer by size and returns how many that took; otherwise it
// adds limit events. It also returns the buffer's size.
func fillBuffer(b *testing.B, client *DataSetClient, events []*add_events.EventBundle, s, limit int) (int, int) {
	b.Helper()
	cfg := client.Config
	var buf *buffer.Buffer
	for i, template := range events {
		meta := NewEventWithMeta(cloneFor(template, s), cfg.BufferSettings.GroupBy, cfg.ServerHostSettings.ServerHost, false)
		if buf == nil {
			buf = client.newBufferForEvents(meta.Key, &meta.SessionInfo)
		}
		if status, err := buf.AddBundle(meta.EventBundle); err != nil || status != buffer.Added {
			b.Fatalf("event %d: status %v, error %v", i, status, err)
		}
		full := buf.ShouldSendSize()
		if limit == 0 && full || limit == i+1 {
			if limit > 0 && full {
				b.Fatalf("%d events already fill a buffer; lower the count", limit)
			}
			return i + 1, int(buf.BufferLengths())
		}
	}
	b.Fatalf("%d events do not fill a buffer", len(events))
	return 0, 0
}

type flushMode int

const (
	// bySize: each session gets exactly the events that fill one buffer.
	bySize flushMode = iota
	// byLifetime: each session gets a few events; the buffer is sent when
	// MaxLifetime passes without new events.
	byLifetime
	// trimmed: each session gets one event larger than LimitBufferSize; the
	// client trims its attributes and sends it as one buffer.
	trimmed
)

type addEventsCase struct {
	name     string
	sessions int
	// callers is the number of goroutines calling AddEvents at the same time
	// (U3). Each serves its own sessions, so every session's events stay in order.
	callers int
	groupBy int
	flush   flushMode
	// perSession is the number of events per session for byLifetime.
	perSession int
}

// benchLifetime is MaxLifetime for byLifetime. It is part of every op's wall
// time, so read cpu-ns/op for that case.
const benchLifetime = 20 * time.Millisecond

// BenchmarkAddEvents measures the whole client: AddEvents, the session
// goroutines building buffers, and sending them (Payload, gzip, HTTP) to an
// in-process server that only drains the body.
//
// One op sends a fixed set of buffers and ends when the server has received
// every one of them. Nothing is left in a partly filled buffer and nothing is
// sent after the timer stops, so the result does not depend on b.N. The cost
// is that consecutive ops do not overlap as they would under continuous load.
//
//   - size/...: every session gets exactly the events that fill one buffer
//     (found at setup by running the client's own buffering), so the client
//     sends it by size.
//   - lifetime/...: every session gets a few events, and the buffer is sent
//     when MaxLifetime passes. ns/op includes that wait; cpu-ns/op does not.
//   - trimmed/...: every session gets one event above LimitBufferSize with
//     many attributes, which the client trims and sends alone.
//
// cpu-ns/op is the process CPU time (user + system, all goroutines including
// the server's) per op, on Unix only. Each op also copies its events, because
// AddEvents mutates them; that is at most about 2% of an op.
func BenchmarkAddEvents(b *testing.B) {
	for _, tc := range []addEventsCase{
		{name: "size/sessions=1/groupBy=3", sessions: 1, callers: 1, groupBy: 3, flush: bySize},
		{name: "size/sessions=1/groupBy=32", sessions: 1, callers: 1, groupBy: 32, flush: bySize},
		{name: "size/sessions=16/callers=1", sessions: 16, callers: 1, groupBy: 3, flush: bySize},
		{name: "size/sessions=16/callers=8", sessions: 16, callers: 8, groupBy: 3, flush: bySize},
		{name: "lifetime/sessions=100/callers=8", sessions: 100, callers: 8, groupBy: 3, flush: byLifetime, perSession: 50},
		{name: "trimmed/sessions=4/callers=4", sessions: 4, callers: 4, groupBy: 3, flush: trimmed},
	} {
		b.Run(tc.name, func(b *testing.B) { benchmarkAddEvents(b, tc) })
	}
}

func benchmarkAddEvents(b *testing.B, tc addEventsCase) {
	var events []*add_events.EventBundle
	var keys []string
	switch tc.flush {
	case trimmed:
		// About 7.5 MB in 1500 attributes of 5 kB: the client keeps the
		// attributes that fit and drops the rest.
		events, keys = benchEvents(b, eventgen.Config{Seed: 1, MsgLenMu: 200, Attrs: 1500, AttrLen: 5000}, 1, tc.groupBy)
	default:
		// Twice the events a buffer can hold: enough to find the boundary.
		events, keys = benchEvents(b, eventgen.Typical, 2*int(buffer.LimitBufferSize)/1000, tc.groupBy)
	}

	server := dummyserver.New()
	received := make(chan struct{}, 2*tc.sessions)
	handler := server.Handler()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler.ServeHTTP(w, r)
		received <- struct{}{}
	}))
	b.Cleanup(ts.Close)

	lifetime := time.Hour // never: buffers are sent by size
	if tc.flush == byLifetime {
		lifetime = benchLifetime
	}
	defaults := buffer_config.NewDefaultDataSetBufferSettings()
	bufferSettings, err := defaults.WithOptions(
		buffer_config.WithGroupBy(keys),
		buffer_config.WithMaxLifetime(lifetime),
		// Never purge a session between ops.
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

	// How many template events each session gets per op, and the bytes sent.
	limit := 0
	if tc.flush == byLifetime {
		limit = tc.perSession
	}
	perSession := make([]int, tc.sessions)
	bytesPerOp, eventsPerOp := 0, 0
	for s := range perSession {
		n, size := fillBuffer(b, client, events, s, limit)
		perSession[s] = n
		bytesPerOp += size
		eventsPerOp += n
	}

	// callerOp sends the events of every callers-th session, starting at
	// first, interleaved across those sessions, in calls of up to 1000 events.
	callerOp := func(first int) error {
		var all []*add_events.EventBundle
		for i := 0; ; i++ {
			more := false
			for s := first; s < tc.sessions; s += tc.callers {
				if i < perSession[s] {
					all = append(all, cloneFor(events[i], s))
					more = true
				}
			}
			if !more {
				break
			}
		}
		for len(all) > 0 {
			n := min(1000, len(all))
			if err := client.AddEvents(all[:n]); err != nil {
				return err
			}
			all = all[n:]
		}
		return nil
	}
	op := func() {
		var wg sync.WaitGroup
		errs := make(chan error, tc.callers)
		for c := 0; c < tc.callers; c++ {
			wg.Go(func() { errs <- callerOp(c) })
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				b.Fatal(err)
			}
		}
		timeout := time.NewTimer(60 * time.Second)
		defer timeout.Stop()
		for i := 0; i < tc.sessions; i++ {
			select {
			case <-received:
			case <-timeout.C:
				b.Fatalf("only %d of %d buffers sent; the op does not fill its buffers exactly", i, tc.sessions)
			}
		}
	}

	op() // warm up: connections, session goroutines, first buffers
	b.SetBytes(int64(bytesPerOp))
	b.ReportAllocs()
	cpuBefore, cpuOK := processCPU()
	ops := 0
	for b.Loop() {
		op()
		ops++
	}
	if cpuAfter, ok := processCPU(); cpuOK && ok {
		b.ReportMetric(float64(cpuAfter-cpuBefore)/float64(ops), "cpu-ns/op")
	}
	b.ReportMetric(float64(ops*eventsPerOp)/b.Elapsed().Seconds(), "events/s")

	if err := client.Shutdown(); err != nil {
		b.Fatal(err)
	}
	stats := client.statistics
	want := uint64((ops + 1) * eventsPerOp)
	if stats.EventsProcessed() != want || stats.EventsDropped() != 0 || stats.EventsBroken() != 0 {
		b.Fatalf("sent %d events, processed %d, dropped %d, broken %d",
			want, stats.EventsProcessed(), stats.EventsDropped(), stats.EventsBroken())
	}
	wantRequests := uint64((ops + 1) * tc.sessions)
	if st := server.Stats(); st.Failures != 0 || st.Requests != wantRequests {
		b.Fatalf("server saw %d requests (%d failed), want %d", st.Requests, st.Failures, wantRequests)
	}
}
