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

package buffer

import (
	"strings"
	"testing"

	"github.com/scalyr/dataset-go/internal/eventgen"
	"github.com/scalyr/dataset-go/pkg/api/add_events"
)

func benchBundles(b *testing.B, cfg eventgen.Config, count int) []*add_events.EventBundle {
	b.Helper()
	cfg.Count = count
	bundles, err := eventgen.Bundles(cfg)
	if err != nil {
		b.Fatal(err)
	}
	return bundles
}

func benchBuffer(b *testing.B) *Buffer {
	b.Helper()
	buf, err := NewBuffer("session", "token", createSessionInfo())
	if err != nil {
		b.Fatal(err)
	}
	return buf
}

// bigBundle returns a bundle whose message attribute is n bytes long.
func bigBundle(n int) *add_events.EventBundle {
	return &add_events.EventBundle{
		Event: &add_events.Event{
			Thread: eventgen.ThreadId,
			Sev:    3,
			Ts:     "1700000000000000000",
			Attrs:  add_events.EventAttrs{eventgen.MessageAttr: strings.Repeat("x", n), "other": "value"},
		},
		Thread: &add_events.Thread{Id: eventgen.ThreadId, Name: "eventgen"},
	}
}

// BenchmarkAddBundle measures adding one bundle to a buffer, which serialises
// the event to learn its size.
//
//   - small and typical cycle through pre-generated events into one buffer and
//     start a new buffer, off the clock, when it is full.
//   - nearLimit and trimmed include NewBuffer, which only allocates empty maps;
//     their cost is the serialisation (and trimming) of the large event.
//   - nearLimit adds one event just below LimitBufferSize to a new buffer.
//   - trimmed adds one event above LimitBufferSize, in one huge attribute, to
//     a new buffer, which takes the attribute-trimming path.
//   - trimmedManyAttrs does the same with 1500 attributes of 5 kB, so the
//     trimming sorts and keeps most of them.
func BenchmarkAddBundle(b *testing.B) {
	for _, tc := range []struct {
		name string
		cfg  eventgen.Config
	}{
		{"small", eventgen.Small},
		{"typical", eventgen.Typical},
	} {
		b.Run(tc.name, func(b *testing.B) {
			bundles := benchBundles(b, tc.cfg, 4096)
			buf := benchBuffer(b)
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				bundle := bundles[i%len(bundles)]
				status, err := buf.AddBundle(bundle)
				if status == TooMuch {
					// Full: start a new buffer off the clock and add the
					// same bundle again, so every op adds one bundle.
					b.StopTimer()
					buf = benchBuffer(b)
					b.StartTimer()
					status, err = buf.AddBundle(bundle)
				}
				if err != nil || status != Added {
					b.Fatalf("status %v, error %v", status, err)
				}
				i++
			}
		})
	}

	for _, tc := range []struct {
		name string
		size int
	}{
		{"nearLimit", int(LimitBufferSize) - 64*1024},
		{"trimmed", int(LimitBufferSize) + 1024*1024},
	} {
		b.Run(tc.name, func(b *testing.B) {
			benchAddOneBig(b, bigBundle(tc.size), tc.size)
		})
	}
	b.Run("trimmedManyAttrs", func(b *testing.B) {
		bundle := benchBundles(b, eventgen.Config{Seed: 1, MsgLenMu: 200, Attrs: 1500, AttrLen: 5000}, 1)[0]
		benchAddOneBig(b, bundle, 1500*5000)
	})
}

// benchAddOneBig adds bundle, of about size bytes, to a new buffer per op.
func benchAddOneBig(b *testing.B, bundle *add_events.EventBundle, size int) {
	b.Helper()
	b.SetBytes(int64(size))
	b.ReportAllocs()
	for b.Loop() {
		buf := benchBuffer(b)
		status, err := buf.AddBundle(bundle)
		if err != nil || status != Added {
			b.Fatalf("status %v, error %v", status, err)
		}
	}
}

// BenchmarkPayload measures serialising a buffer filled up to the size at
// which the client sends it.
func BenchmarkPayload(b *testing.B) {
	b.Run("full", func(b *testing.B) {
		bundles := benchBundles(b, eventgen.Typical, 4096)
		buf := benchBuffer(b)
		for i := 0; !buf.ShouldSendSize(); i++ {
			if _, err := buf.AddBundle(bundles[i%len(bundles)]); err != nil {
				b.Fatal(err)
			}
		}
		payload, err := buf.Payload()
		if err != nil {
			b.Fatal(err)
		}
		b.SetBytes(int64(len(payload)))
		b.ReportAllocs()
		for b.Loop() {
			if _, err := buf.Payload(); err != nil {
				b.Fatal(err)
			}
		}
	})
}
