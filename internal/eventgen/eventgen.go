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

// Package eventgen generates deterministic synthetic events for benchmarks,
// tests and the examples/logs-generator program.
//
// It ports the logs-generator from scalyr/opentelemetry-exporter-dataset:
// message lengths follow a normal distribution with a fixed seed. Unlike the
// original, the text is made of words rather than a single repeated letter,
// because all-"A" text compresses far better than real logs and would make
// gzip look much cheaper than it is.
package eventgen

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"strconv"
	"strings"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
)

const (
	// ThreadId and LogId are shared by every generated bundle, as a single
	// collector pipeline would produce.
	ThreadId = "T1"
	LogId    = "L1"
	// MessageAttr is the attribute that holds the generated message.
	MessageAttr = "message"
	// baseTs is an arbitrary fixed timestamp (ns), so output is reproducible.
	baseTs = int64(1_700_000_000_000_000_000)
)

// words is a fixed vocabulary for the generated text.
var words = []string{
	"request", "completed", "user", "session", "timeout", "error", "warning",
	"GET", "POST", "/api/v1/items", "status=200", "status=500", "latency_ms",
	"cache", "miss", "hit", "db", "query", "rows", "connection", "pool",
	"retry", "backoff", "span", "trace", "kafka", "partition", "offset",
	"pod", "namespace", "container", "restarted", "OOMKilled", "ready",
	"0x7f3a", "e3b0c442", "id=42", "id=1337", "region=us-east-1", "ok",
}

// Config describes what to generate. The zero value of the optional fields
// means "none".
type Config struct {
	// Seed makes the output reproducible: the same Config yields the same output.
	Seed uint64
	// Count is the number of events (or lines).
	Count int
	// MsgLenMu and MsgLenSigma are the mean and standard deviation of the
	// message length in bytes. Lengths below zero are clamped to zero.
	MsgLenMu    float64
	MsgLenSigma float64
	// Attrs is the number of extra attributes per event, named attr_0, attr_1, ...
	Attrs int
	// AttrLen is the length of each extra attribute value in bytes.
	AttrLen int
	// KeyAttr, when set, is an attribute whose value cycles through Keys
	// distinct values. Used as a group_by key it sets the number of sessions.
	KeyAttr string
	Keys    int
}

// Small and Typical are the shapes the benchmarks use, so that every package
// measures the same events. Small is a bare log line (about 150 bytes
// serialised). Typical is a log record from a collector with a handful of
// resource and record attributes (about 1.2 kB serialised). Set Count, and
// KeyAttr/Keys if needed, on a copy.
var (
	Small   = Config{Seed: 1, MsgLenMu: 50, MsgLenSigma: 10}
	Typical = Config{Seed: 1, MsgLenMu: 200, MsgLenSigma: 50, Attrs: 8, AttrLen: 100}
)

// Validate reports the first invalid field.
func (c Config) Validate() error {
	switch {
	case c.Count < 0:
		return fmt.Errorf("eventgen: Count must be >= 0, got %d", c.Count)
	case c.Attrs < 0:
		return fmt.Errorf("eventgen: Attrs must be >= 0, got %d", c.Attrs)
	case c.AttrLen < 0:
		return fmt.Errorf("eventgen: AttrLen must be >= 0, got %d", c.AttrLen)
	case c.MsgLenSigma < 0 || math.IsNaN(c.MsgLenSigma):
		return fmt.Errorf("eventgen: MsgLenSigma must be >= 0, got %v", c.MsgLenSigma)
	case math.IsNaN(c.MsgLenMu) || math.IsInf(c.MsgLenMu, 0):
		return fmt.Errorf("eventgen: MsgLenMu must be finite, got %v", c.MsgLenMu)
	case c.KeyAttr != "" && c.Keys < 1:
		return fmt.Errorf("eventgen: Keys must be >= 1 when KeyAttr is set, got %d", c.Keys)
	case c.KeyAttr == "" && c.Keys != 0:
		return errors.New("eventgen: Keys is set but KeyAttr is empty")
	}
	return nil
}

type generator struct {
	cfg Config
	rnd *rand.Rand
	sb  strings.Builder
}

func newGenerator(cfg Config) (*generator, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &generator{cfg: cfg, rnd: rand.New(rand.NewPCG(cfg.Seed, cfg.Seed^0x9e3779b97f4a7c15))}, nil
}

func (g *generator) msgLen() int {
	l := g.rnd.NormFloat64()*g.cfg.MsgLenSigma + g.cfg.MsgLenMu
	if l < 0 {
		return 0
	}
	return int(math.Round(l))
}

// text returns exactly n bytes of space-separated words.
func (g *generator) text(n int) string {
	g.sb.Reset()
	g.sb.Grow(n)
	for g.sb.Len() < n {
		if g.sb.Len() > 0 {
			g.sb.WriteByte(' ')
		}
		g.sb.WriteString(words[g.rnd.IntN(len(words))])
	}
	return g.sb.String()[:n]
}

// Bundles returns cfg.Count event bundles. All bundles share one Thread and
// one Log, so that only events grow the buffer.
func Bundles(cfg Config) ([]*add_events.EventBundle, error) {
	g, err := newGenerator(cfg)
	if err != nil {
		return nil, err
	}
	thread := &add_events.Thread{Id: ThreadId, Name: "eventgen"}
	log := &add_events.Log{Id: LogId, Attrs: map[string]interface{}{"logfile": "eventgen.log"}}

	bundles := make([]*add_events.EventBundle, cfg.Count)
	for i := range bundles {
		attrs := make(add_events.EventAttrs, cfg.Attrs+2)
		attrs[MessageAttr] = g.text(g.msgLen())
		for a := 0; a < cfg.Attrs; a++ {
			attrs["attr_"+strconv.Itoa(a)] = g.text(cfg.AttrLen)
		}
		if cfg.KeyAttr != "" {
			attrs[cfg.KeyAttr] = "key-" + strconv.Itoa(i%cfg.Keys)
		}
		bundles[i] = &add_events.EventBundle{
			Event: &add_events.Event{
				Thread: ThreadId,
				Log:    LogId,
				Sev:    3,
				Ts:     strconv.FormatInt(baseTs+int64(i), 10),
				Attrs:  attrs,
			},
			Thread: thread,
			Log:    log,
		}
	}
	return bundles, nil
}

// Lines writes cfg.Count lines in the original logs-generator format,
// "<length> <text>", where text is exactly length bytes. Only Seed, Count,
// MsgLenMu and MsgLenSigma are used.
func Lines(cfg Config, w io.Writer) error {
	g, err := newGenerator(cfg)
	if err != nil {
		return err
	}
	bw := bufio.NewWriter(w)
	for i := 0; i < cfg.Count; i++ {
		n := g.msgLen()
		if _, err := fmt.Fprintf(bw, "%d %s\n", n, g.text(n)); err != nil {
			return fmt.Errorf("eventgen: write line: %w", err)
		}
	}
	if err := bw.Flush(); err != nil {
		return fmt.Errorf("eventgen: flush: %w", err)
	}
	return nil
}
