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

package add_events

import (
	"encoding/json"
	"math"
	"math/rand"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// referenceEscapedPrefixLen is the straightforward byte-by-byte version that
// escapedPrefixLen must agree with, whatever shortcuts it takes.
func referenceEscapedPrefixLen(s string, budget int) int {
	used := 0
	for i := 0; i < len(s); {
		cost, size := 0, 1
		if b := s[i]; b < utf8.RuneSelf {
			switch {
			case b == '\b':
				cost = jsonCostBackspace
			case b == '\f':
				cost = jsonCostFormFeed
			case b == '"' || b == '\\' || b == '\n' || b == '\r' || b == '\t':
				cost = 2
			case b < 0x20 || b == '<' || b == '>' || b == '&':
				cost = 6
			default:
				cost = 1
			}
		} else {
			var r rune
			r, size = utf8.DecodeRuneInString(s[i:])
			switch {
			case r == utf8.RuneError && size == 1:
				cost = jsonCostInvalidByte
			case r == ' ' || r == ' ':
				cost = jsonCostLineSep
			default:
				cost = size
			}
		}
		if used+cost > budget {
			return i
		}
		used += cost
		i += size
	}
	return len(s)
}

// A special byte at every offset around the 8-byte chunks, in a long plain
// string, with budgets that end before, on and after it.
func TestEscapedPrefixLenSpecialByteAtEveryOffset(t *testing.T) {
	specials := []string{"\"", "\\", "<", ">", "&", "\x00", "\x1f", "\b", "\f", "\n", "\x7f", "\xff", "é", "€", " ", "😀"}
	plain := strings.Repeat("abcdefghij", 6) // 60 bytes
	for _, sp := range specials {
		for off := 0; off <= 40; off++ {
			s := plain[:off] + sp + plain[off:]
			for _, budget := range []int{0, 1, 7, 8, 9, off - 1, off, off + 1, off + 5, off + 6, off + 7, 40, 59, len(s), 3 * len(s)} {
				assert.Equal(t, referenceEscapedPrefixLen(s, budget), escapedPrefixLen(s, budget),
					"special %q at %d, budget %d", sp, off, budget)
			}
		}
	}
}

// Random strings, mostly plain with a few special bytes, as senders produce.
func TestEscapedPrefixLenMatchesReferenceOnRandomStrings(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	alphabet := []string{"a", "b", "c", "Z", "0", " ", "\"", "\\", "<", ">", "&", "\n", "\x01", "\x7f", "\xc3", "é", "€", " ", "😀"}
	for n := 0; n < 3000; n++ {
		var sb strings.Builder
		for i, l := 0, rng.Intn(120); i < l; i++ {
			if rng.Intn(10) == 0 {
				sb.WriteString(alphabet[rng.Intn(len(alphabet))])
			} else {
				sb.WriteByte(byte('a' + rng.Intn(26)))
			}
		}
		s := sb.String()
		for _, budget := range []int{rng.Intn(len(s) + 8), len(s), len(s) + 20, rng.Intn(6*len(s) + 1)} {
			require.Equal(t, referenceEscapedPrefixLen(s, budget), escapedPrefixLen(s, budget), "%q budget %d", s, budget)
		}
	}
}

// escapedLen is the size inside a JSON string, so it must match the encoder,
// and it must not allocate: TrimAttrs calls it for every key.
func TestEscapedLenMatchesEncodingJSON(t *testing.T) {
	for _, s := range []string{"", "key", "a\"b", "<&>", "tab\there", "\x00\x1f", "čeština", "\xff", "a b", strings.Repeat("x", 100) + "<"} {
		assert.Equal(t, jsonEscapedLen(s), escapedLen(s), "%q", s)
	}
	key := "some.reasonably.long.attribute.key.with<chars>"
	assert.Equal(t, 0.0, testing.AllocsPerRun(100, func() { _ = escapedLen(key) }))
	assert.Equal(t, len(key), escapedPrefixLen(key, math.MaxInt))
}

// The tests above compare escapedPrefixLen with referenceEscapedPrefixLen,
// which uses the same cost table, so a wrong cost would pass them. This one
// checks against the encoder itself: the prefix fits, ends on a rune boundary,
// and is the longest that fits.
func TestEscapedScanMatchesEncoderOnRandomBytes(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	marshalledLen := func(s string) int {
		ser, err := json.Marshal(s)
		require.NoError(t, err)
		return len(ser) - 2
	}
	for n := 0; n < 2000; n++ {
		b := make([]byte, rng.Intn(40))
		for i := range b {
			switch rng.Intn(3) {
			case 0:
				b[i] = byte(rng.Intn(256))
			case 1:
				b[i] = byte(0x80 + rng.Intn(0x80))
			default:
				b[i] = byte('a' + rng.Intn(26))
			}
		}
		s := string(b)
		full := marshalledLen(s)
		// the offsets where the encoder starts a new rune (or invalid byte)
		boundary := map[int]bool{len(s): true}
		for i := 0; i < len(s); {
			boundary[i] = true
			_, size := utf8.DecodeRuneInString(s[i:])
			i += size
		}
		require.Equal(t, full, escapedLen(s), "%q", s)
		for budget := 0; budget <= full; budget++ {
			p := escapedPrefixLen(s, budget)
			require.True(t, boundary[p], "%q budget %d: cut at %d splits a rune", s, budget, p)
			require.LessOrEqual(t, marshalledLen(s[:p]), budget, "%q budget %d", s, budget)
			if p < len(s) {
				_, size := utf8.DecodeRuneInString(s[p:])
				require.Greater(t, marshalledLen(s[:p+size]), budget, "%q budget %d: a longer prefix fits", s, budget)
			}
		}
	}
}

func BenchmarkEscapedPrefixLen(b *testing.B) {
	inputs := []struct{ name, value string }{
		{"plain", strings.Repeat("The quick brown fox jumps over the lazy dog. ", 2<<20/45)},
		// a log line that is itself JSON: about one byte in nine is a quote
		{"jsonInString", strings.Repeat(`{"level":"info","msg":"user logged in","id":12345} `, 2<<20/53)},
		{"escapeHeavy", strings.Repeat("a\"b\\c<d>e&f\ng", 2<<20/12)},
	}
	for _, in := range inputs {
		for _, impl := range []struct {
			name string
			fn   func(string, int) int
		}{{"reference", referenceEscapedPrefixLen}, {"escapedPrefixLen", escapedPrefixLen}} {
			b.Run(in.name+"/"+impl.name, func(b *testing.B) {
				b.SetBytes(int64(len(in.value)))
				for b.Loop() {
					impl.fn(in.value, 6*len(in.value))
				}
			})
		}
	}
}
