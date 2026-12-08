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
	"net/http"
	"sort"
	"unicode/utf8"

	"github.com/scalyr/dataset-go/pkg/api/request"
	"github.com/scalyr/dataset-go/pkg/api/response"
)

const (
	AttrSessionKey     = "session_key"
	AttrServerHost     = "serverHost"
	AttrOrigServerHost = "__origServerHost"
	AttrLogFile        = "logfile"
)

type (
	EventAttrs  = map[string]interface{}
	SessionInfo = map[string]interface{}
)

// Event represents DataSet REST API event structure (see https://app.scalyr.com/help/api#addEvents)
type Event struct {
	Thread     string     `json:"thread,omitempty"`
	Sev        int        `json:"sev,omitempty"`
	Ts         string     `json:"ts,omitempty"`
	Log        string     `json:"log,omitempty"`
	Attrs      EventAttrs `json:"attrs"`
	ServerHost string     `json:"-"`
}

func (event *Event) CloneWithoutAttrs() *Event {
	return &Event{
		Thread: event.Thread,
		Sev:    event.Sev,
		Ts:     event.Ts,
		Log:    event.Log,
		Attrs:  make(EventAttrs),
	}
}

// Thread represents a key-value definition of a thread.
// This lets you create a readable name for each thread used in Event.
type Thread struct {
	Id   string `json:"id,omitempty"`
	Name string `json:"name,omitempty"`
}

// Log represents a shared attributes reused in multiple Event in EventBundle.
// This decreases redundant data, and improves throughput.
type Log struct {
	Id    string                 `json:"id,omitempty"`
	Attrs map[string]interface{} `json:"attrs"`
}

// AddEventsRequestParams represents a represents a AddEvent DataSet REST API request parameters, see https://app.scalyr.com/help/api#addEvents.
type AddEventsRequestParams struct {
	Session     string       `json:"session,omitempty"`
	SessionInfo *SessionInfo `json:"sessionInfo,omitempty"`
	Events      []*Event     `json:"events,omitempty"`
	Threads     []*Thread    `json:"threads,omitempty"`
	Logs        []*Log       `json:"logs,omitempty"`
}

// AddEventsRequest represents a AddEvent DataSet REST API request.
type AddEventsRequest struct {
	request.AuthParams
	AddEventsRequestParams
}

// AddEventsResponse represents a AddEvent DataSet REST API response.
type AddEventsResponse struct {
	response.ApiResponse
	BytesCharged int64 `json:"bytesCharged"`
}

func (response *AddEventsResponse) SetResponseObj(resp *http.Response) {
	response.ResponseObj = resp
}

// TODO document what this function does
func TrimAttrs(attrs map[string]interface{}, remaining int) map[string]interface{} {
	keys := make([]string, 0, len(attrs))
	lengths := make(map[string]int, len(attrs))
	// keyLens holds the escaped length of each key, without the quotes. JSON
	// escaping can make a key up to 6 times longer than its raw bytes, and a
	// budget based on len(key) lets the trimmed event overflow the buffer.
	keyLens := make(map[string]int, len(attrs))

	for key, value := range attrs {
		ser, err := json.Marshal(value)
		if err != nil {
			// A value that cannot be encoded cannot be sent either, so the
			// trimmed attributes leave it out.
			continue
		}
		keys = append(keys, key)
		lengths[key] = len(ser)
		keyLens[key] = escapedLen(key)
	}

	// keys come from a map range, so ties on length are broken on the key:
	// the same attributes must always be trimmed the same way (a reopened
	// session trims its session info again and sends it under the same id)
	sort.Slice(keys, func(i, j int) bool {
		li, lj := lengths[keys[i]], lengths[keys[j]]
		if li != lj {
			return li < lj
		}
		return keys[i] < keys[j]
	})

	newAttrs := make(map[string]interface{})

	for _, key := range keys {
		keyLen := keyLens[key]
		rowLen := keyLen + lengths[key] + 7
		if rowLen < remaining {
			newAttrs[key] = attrs[key]
			remaining -= rowLen
		} else {
			if keyLen+7 > remaining {
				/* TODO: IMP - Log this info
				add_events.Logger.Error(
					"Event attribute too long - just key - skipping",
					zap.String("key", key),
					zap.Int("originalLen", lengths[key]),
					zap.Int("remaining", remaining),
				)
				*/
			} else {
				if s, ok := attrs[key].(string); ok {
					// there is some additional overhead for key, {}, "
					// the escaped value must fit into what is left after the key
					trimmedS := s[:escapedPrefixLen(s, remaining-7-keyLen)]

					newAttrs[key] = trimmedS
					remaining = 0
					/* TODO: IMP - Log this info
					add_events.Logger.Error(
						"Event attribute too long - trimming",
						zap.String("key", key),
						zap.Int("originalLen", lengths[key]),
						zap.Int("serialisedLen", len(trimmedS)),
						zap.Int("newLen", len(trimmedS)),
						zap.Int("remaining", remaining),
					)
					*/
				} /* else {
					// TODO: IMP - Log this info
					add_events.Logger.Error(
						"Event attribute too long - skipping",
						zap.String("key", key),
						zap.Int("originalLen", lengths[key]),
						zap.Int("remaining", remaining),
					)
				} */
			}
		}
	}
	return newAttrs
}

// Costs of the characters whose JSON encoding differs between encoding/json
// versions (Go 1.26 writes invalid UTF-8 as the 6-byte \ufffd escape, Go 1.27
// as the 3-byte U+FFFD). They are measured once from the encoder in use.
var (
	jsonCostInvalidByte = jsonEscapedLen("\xff")
	jsonCostLineSep     = jsonEscapedLen("\u2028")
	jsonCostBackspace   = jsonEscapedLen("\b")
	jsonCostFormFeed    = jsonEscapedLen("\f")
)

// jsonEscapedLen returns the length of s inside a JSON string, without quotes.
func jsonEscapedLen(s string) int {
	ser, err := json.Marshal(s)
	if err != nil {
		// Encoding a string cannot fail. Fall back to the largest cost of
		// one byte (a \u00XX escape) so that a budget based on it stays safe.
		return 6 * len(s)
	}
	return len(ser) - 2
}

// escapedPrefixLen returns the length of the longest prefix of s that ends on a
// rune boundary and takes at most budget bytes inside a JSON string, as
// encoding/json writes it. It is a single pass, so trimming a large value does
// not marshal it again and again.
func escapedPrefixLen(s string, budget int) int {
	n, _ := escapedScan(s, budget)
	return n
}

// escapedLen returns the length of s inside a JSON string, as encoding/json
// writes it, without allocating.
func escapedLen(s string) int {
	_, cost := escapedScan(s, math.MaxInt)
	return cost
}

// escapedScan returns how many bytes of s fit into budget bytes of a JSON
// string, cutting on a rune boundary, and how many bytes those take once
// escaped.
//
// Almost every byte of a real value is plain ASCII and takes one byte, so it
// skips such bytes eight at a time. A chunk with anything else is handled byte
// by byte, which keeps escape-heavy input close to the cost of the plain loop.
func escapedScan(s string, budget int) (n, used int) {
	i := 0
	for i < len(s) {
		if i+8 <= len(s) && used+8 <= budget && isPlainChunk(s[i:i+8]) {
			i += 8
			used += 8
			continue
		}
		stop := i + 8
		for i < len(s) && i < stop {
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
				case r == '\u2028' || r == '\u2029':
					cost = jsonCostLineSep
				default:
					cost = size
				}
			}
			if used+cost > budget {
				return i, used
			}
			used += cost
			i += size
		}
	}
	return len(s), used
}

const (
	lowBits  = 0x0101010101010101
	highBits = 0x8080808080808080
)

// isPlainChunk reports whether all 8 bytes of c are ASCII that encoding/json
// writes as is: at least 0x20, below 0x80, and none of " \ < > &. It tests all
// 8 bytes at once: a byte of x is zero exactly when (x-0x01)&^x has its top bit
// set, and the same trick finds the bytes below 0x20.
func isPlainChunk(c string) bool {
	_ = c[7]
	x := uint64(c[0]) | uint64(c[1])<<8 | uint64(c[2])<<16 | uint64(c[3])<<24 |
		uint64(c[4])<<32 | uint64(c[5])<<40 | uint64(c[6])<<48 | uint64(c[7])<<56
	if x&highBits != 0 {
		return false
	}
	q, b, l, g, a := x^('"'*lowBits), x^('\\'*lowBits), x^('<'*lowBits), x^('>'*lowBits), x^('&'*lowBits)
	bad := (x-0x20*lowBits)&^x | (q-lowBits)&^q | (b-lowBits)&^b |
		(l-lowBits)&^l | (g-lowBits)&^g | (a-lowBits)&^a
	return bad&highBits == 0
}
