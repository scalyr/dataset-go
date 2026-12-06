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
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
	"github.com/scalyr/dataset-go/pkg/buffer"
	"github.com/scalyr/dataset-go/pkg/buffer_config"
)

// oversizedRecorder is a fake addEvents endpoint that keeps every event it
// receives and the uncompressed size of every payload.
type oversizedRecorder struct {
	mu           sync.Mutex
	messages     []string
	payloadSizes []int
	decodeErrors []error
}

// handler runs on the server's goroutine, so it must use assert, not require:
// t.FailNow is only valid on the test goroutine.
func (r *oversizedRecorder) handler(t *testing.T) http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		raw, err := io.ReadAll(req.Body)
		if !assert.NoError(t, err) {
			return
		}
		reader, err := gzip.NewReader(bytes.NewReader(raw))
		if !assert.NoError(t, err) {
			return
		}
		payload, err := io.ReadAll(reader)
		if !assert.NoError(t, err) {
			return
		}

		parsed := add_events.AddEventsRequest{}
		decodeErr := json.Unmarshal(payload, &parsed)

		r.mu.Lock()
		r.payloadSizes = append(r.payloadSizes, len(payload))
		if decodeErr != nil {
			r.decodeErrors = append(r.decodeErrors, decodeErr)
		}
		for _, ev := range parsed.Events {
			msg, _ := ev.Attrs["message"].(string)
			r.messages = append(r.messages, msg)
		}
		r.mu.Unlock()

		resp, err := json.Marshal(map[string]interface{}{"status": "success", "bytesCharged": 42})
		if !assert.NoError(t, err) {
			return
		}
		_, err = w.Write(resp)
		assert.NoError(t, err)
	}
}

// logRecorder keeps every log entry as decoded JSON. zaptest/observer is not
// vendored, so this is a plain JSON core over a buffer.
type logRecorder struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *logRecorder) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *logRecorder) logger() *zap.Logger {
	enc := zapcore.NewJSONEncoder(zap.NewProductionEncoderConfig())
	return zap.New(zapcore.NewCore(enc, zapcore.AddSync(l), zapcore.DebugLevel))
}

func (l *logRecorder) entries(t *testing.T) []map[string]interface{} {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []map[string]interface{}
	for _, line := range strings.Split(strings.TrimSpace(l.buf.String()), "\n") {
		entry := map[string]interface{}{}
		require.NoError(t, json.Unmarshal([]byte(line), &entry), line)
		out = append(out, entry)
	}
	return out
}

// has reports whether any log entry so far contains msg.
func (l *logRecorder) has(msg string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Contains(l.buf.String(), msg)
}

func smallBundle(message string) *add_events.EventBundle {
	return &add_events.EventBundle{
		Thread: &add_events.Thread{Id: "T", Name: "thread"},
		Event: &add_events.Event{
			Thread: "T", Sev: 3, Ts: "0",
			Attrs: map[string]interface{}{"message": message},
		},
	}
}

// TestAddEventsDropsBundleThatCannotFitEmptyBuffer covers DPDV-20058: a Thread
// or Log larger than LimitBufferSize is not trimmed, so the bundle can never fit
// a buffer. It must be dropped and counted, not terminate the host process.
func TestAddEventsDropsBundleThatCannotFitEmptyBuffer(t *testing.T) {
	huge := strings.Repeat("X", buffer.LimitBufferSize)
	oversized := map[string]func() *add_events.EventBundle{
		"log": func() *add_events.EventBundle {
			b := smallBundle("oversized")
			b.Log = &add_events.Log{Id: "L", Attrs: map[string]interface{}{"a": huge}}
			b.Event.Log = "L"
			return b
		},
		"thread": func() *add_events.EventBundle {
			b := smallBundle("oversized")
			b.Thread = &add_events.Thread{Id: "T-big", Name: huge}
			b.Event.Thread = "T-big"
			return b
		},
	}
	scenarios := map[string]struct {
		before []string
		after  []string
	}{
		// the oversized bundle hits a fresh, empty buffer on the first attempt
		"alone": {},
		// the buffer holds events when the oversized bundle arrives, so they
		// are published before the retry and must not be lost
		"between events": {before: []string{"first"}, after: []string{"second"}},
	}

	for oName, mkOversized := range oversized {
		for sName, sc := range scenarios {
			t.Run(oName+"/"+sName, func(t *testing.T) {
				rec := &oversizedRecorder{}
				server := httptest.NewServer(rec.handler(t))
				defer server.Close()

				logs := &logRecorder{}
				cfg := newDataSetConfig(server.URL, *newBufferSettings(
					// keep events in the buffer until shutdown, so "before"
					// events are still buffered when the oversized one arrives
					buffer_config.WithMaxSize(buffer.LimitBufferSize),
				), *newDataSetServerHostSettings())
				client, err := NewClient(cfg, &http.Client{}, logs.logger(), nil, nil)
				require.NoError(t, err)

				for _, m := range sc.before {
					require.NoError(t, client.AddEvents([]*add_events.EventBundle{smallBundle(m)}))
				}
				// seam: the drop happens asynchronously, so the caller gets no error
				assert.NoError(t, client.AddEvents([]*add_events.EventBundle{mkOversized()}))
				// the session keeps working after the drop
				for _, m := range sc.after {
					require.NoError(t, client.AddEvents([]*add_events.EventBundle{smallBundle(m)}))
				}
				// Shutdown reports drops that happened while it drained the
				// sessions, which is how the collector learns about them.
				assert.EqualError(t, client.Shutdown(), "some events were dropped during finishing - 1")

				expected := append(append([]string{}, sc.before...), sc.after...)
				rec.mu.Lock()
				defer rec.mu.Unlock()
				assert.ElementsMatch(t, expected, rec.messages)
				assert.Empty(t, rec.decodeErrors)
				for _, size := range rec.payloadSizes {
					assert.LessOrEqual(t, size, buffer.LimitBufferSize)
				}

				stats := client.Statistics()
				assert.Equal(t, uint64(len(expected)+1), stats.Events.Enqueued())
				assert.Equal(t, uint64(len(expected)), stats.Events.Processed())
				assert.Equal(t, uint64(1), stats.Events.Dropped())
				assert.Equal(t, uint64(0), stats.Events.Broken())

				var dropped []map[string]interface{}
				for _, e := range logs.entries(t) {
					assert.NotEqual(t, "fatal", e["level"], e["msg"])
					if e["msg"] == oversizedBundleDroppedMsg {
						dropped = append(dropped, e)
					}
				}
				require.Len(t, dropped, 1)
				assert.Equal(t, "error", dropped[0]["level"])
				// the session key tells the operator which session dropped it
				assert.NotEmpty(t, dropped[0]["key"])
				// the oversized value itself must not be copied into the log
				raw, err := json.Marshal(dropped[0])
				require.NoError(t, err)
				assert.NotContains(t, string(raw), huge[:1000])
			})
		}
	}
}
