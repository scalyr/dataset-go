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

package eventgen

import (
	"bytes"
	"encoding/json"
	"math"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
	"github.com/scalyr/dataset-go/pkg/buffer"
)

func typical() Config {
	return Config{Seed: 42, Count: 500, MsgLenMu: 150, MsgLenSigma: 20, Attrs: 3, AttrLen: 50, KeyAttr: "k", Keys: 7}
}

func TestBundlesHappyPath(t *testing.T) {
	cfg := typical()
	bundles, err := Bundles(cfg)
	require.NoError(t, err)
	require.Len(t, bundles, cfg.Count)

	keys := map[string]int{}
	total := 0
	for i, b := range bundles {
		require.NotNil(t, b.Event)
		assert.Equal(t, ThreadId, b.Event.Thread)
		assert.Equal(t, LogId, b.Event.Log)
		assert.Same(t, bundles[0].Thread, b.Thread, "all bundles share one thread")
		assert.Same(t, bundles[0].Log, b.Log, "all bundles share one log")
		assert.Len(t, b.Event.Attrs, cfg.Attrs+2, "message + attrs + key")
		for a := 0; a < cfg.Attrs; a++ {
			assert.Len(t, b.Event.Attrs["attr_"+strconv.Itoa(a)], cfg.AttrLen)
		}
		assert.Equal(t, "key-"+strconv.Itoa(i%cfg.Keys), b.Event.Attrs["k"])
		keys[b.Event.Attrs["k"].(string)]++
		total += len(b.Event.Attrs[MessageAttr].(string))
	}
	assert.Len(t, keys, cfg.Keys)
	mean := float64(total) / float64(cfg.Count)
	assert.InDelta(t, cfg.MsgLenMu, mean, 5, "mean message length")
}

func TestBundlesAreDeterministic(t *testing.T) {
	a, err := Bundles(typical())
	require.NoError(t, err)
	b, err := Bundles(typical())
	require.NoError(t, err)
	ja, _ := json.Marshal(a)
	jb, _ := json.Marshal(b)
	assert.Equal(t, ja, jb)

	other := typical()
	other.Seed = 43
	c, err := Bundles(other)
	require.NoError(t, err)
	jc, _ := json.Marshal(c)
	assert.NotEqual(t, ja, jc, "a different seed gives different output")
}

func TestTextIsNotTriviallyCompressible(t *testing.T) {
	bundles, err := Bundles(Config{Seed: 1, Count: 1, MsgLenMu: 1000})
	require.NoError(t, err)
	msg := bundles[0].Event.Attrs[MessageAttr].(string)
	require.Len(t, msg, 1000)
	assert.Greater(t, len(strings.Fields(msg)), 50)
	assert.NotEqual(t, strings.Repeat("A", 1000), msg)
}

func TestValidateRejectsInvalidConfig(t *testing.T) {
	for name, cfg := range map[string]Config{
		"negative count":        {Count: -1},
		"negative attrs":        {Attrs: -1},
		"negative attr len":     {AttrLen: -1},
		"negative sigma":        {MsgLenSigma: -0.1},
		"NaN sigma":             {MsgLenSigma: math.NaN()},
		"infinite mu":           {MsgLenMu: math.Inf(1)},
		"key attr without keys": {KeyAttr: "k"},
		"keys without key attr": {Keys: 3},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Bundles(cfg)
			require.Error(t, err)
			assert.Contains(t, err.Error(), "eventgen:")
			assert.Error(t, Lines(cfg, &bytes.Buffer{}))
		})
	}
}

func TestEdgeCases(t *testing.T) {
	t.Run("zero count", func(t *testing.T) {
		b, err := Bundles(Config{})
		require.NoError(t, err)
		assert.Empty(t, b)
		var out bytes.Buffer
		require.NoError(t, Lines(Config{}, &out))
		assert.Empty(t, out.String())
	})
	t.Run("single key", func(t *testing.T) {
		b, err := Bundles(Config{Count: 3, KeyAttr: "k", Keys: 1})
		require.NoError(t, err)
		for _, e := range b {
			assert.Equal(t, "key-0", e.Event.Attrs["k"])
		}
	})
	t.Run("no attrs and zero sigma give a fixed length", func(t *testing.T) {
		b, err := Bundles(Config{Count: 10, MsgLenMu: 33})
		require.NoError(t, err)
		for _, e := range b {
			assert.Len(t, e.Event.Attrs, 1)
			assert.Len(t, e.Event.Attrs[MessageAttr], 33)
		}
	})
	t.Run("negative lengths are clamped to zero", func(t *testing.T) {
		b, err := Bundles(Config{Count: 5, MsgLenMu: -100})
		require.NoError(t, err)
		for _, e := range b {
			assert.Empty(t, e.Event.Attrs[MessageAttr])
		}
	})
}

// Conformance: the line format of the original logs-generator, "<len> <text>".
func TestLinesFormat(t *testing.T) {
	cfg := Config{Seed: 7, Count: 200, MsgLenMu: 80, MsgLenSigma: 30}
	var out bytes.Buffer
	require.NoError(t, Lines(cfg, &out))
	lines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
	require.Len(t, lines, cfg.Count)
	re := regexp.MustCompile(`^(\d+) (.*)$`)
	for _, l := range lines {
		m := re.FindStringSubmatch(l)
		require.NotNil(t, m, "line %q", l)
		n, _ := strconv.Atoi(m[1])
		assert.Len(t, m[2], n)
	}

	var again bytes.Buffer
	require.NoError(t, Lines(cfg, &again))
	assert.Equal(t, out.String(), again.String())
}

// Seam: generated bundles are accepted by buffer.Buffer and serialise to a
// valid addEvents request.
func TestBundlesFitTheBuffer(t *testing.T) {
	bundles, err := Bundles(typical())
	require.NoError(t, err)
	buf, err := buffer.NewBuffer("session", "token", &add_events.SessionInfo{"k": "v"})
	require.NoError(t, err)
	for _, b := range bundles {
		status, err := buf.AddBundle(b)
		require.NoError(t, err)
		require.Equal(t, buffer.Added, status)
	}
	payload, err := buf.Payload()
	require.NoError(t, err)

	var req add_events.AddEventsRequest
	require.NoError(t, json.Unmarshal(payload, &req))
	assert.Len(t, req.Events, len(bundles))
	assert.Len(t, req.Threads, 1)
	assert.Len(t, req.Logs, 1)
	assert.Equal(t, "session", req.Session)
}
