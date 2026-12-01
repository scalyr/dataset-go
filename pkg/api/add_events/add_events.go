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
		Log:    event.Ts,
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
	lengths := make(map[string]int)
	// keyLens holds the escaped length of each key, without the quotes. JSON
	// escaping can make a key up to 6 times longer than its raw bytes, and a
	// budget based on len(key) lets the trimmed event overflow the buffer.
	keyLens := make(map[string]int, len(attrs))

	for key, value := range attrs {
		keys = append(keys, key)
		ser, _ := json.Marshal(value)
		lengths[key] = len(ser)
		keySer, _ := json.Marshal(key)
		keyLens[key] = len(keySer) - 2
	}

	sort.SliceStable(keys, func(i, j int) bool {
		return lengths[keys[i]] < lengths[keys[j]]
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
	ser, _ := json.Marshal(s)
	return len(ser) - 2
}

// escapedPrefixLen returns the length of the longest prefix of s that ends on a
// rune boundary and takes at most budget bytes inside a JSON string, as
// encoding/json writes it. It is a single pass, so trimming a large value does
// not marshal it again and again.
func escapedPrefixLen(s string, budget int) int {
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
			case r == '\u2028' || r == '\u2029':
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
