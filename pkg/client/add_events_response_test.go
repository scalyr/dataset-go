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
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The endpoint, or anything on the path to it (proxy, load balancer, captive
// portal), can answer with a body that is valid JSON but not an object. It
// must be reported as an unparsable response, not crash the client.
func TestAddEventsResponseThatIsNotAnObject(t *testing.T) {
	bodies := map[string]string{
		"null":         `null`,
		"null padded":  " \n null \t",
		"array":        `[]`,
		"string":       `"success"`,
		"number":       `42`,
		"bool":         `true`,
		"empty body":   ``,
		"array of obj": `[{"status":"success"}]`,
		"wrong type":   `{"status":1}`,
	}
	for _, status := range []int{http.StatusOK, http.StatusServiceUnavailable} {
		for name, body := range bodies {
			t.Run(http.StatusText(status)+"/"+name, func(t *testing.T) {
				t.Parallel()
				var hits atomic.Int32
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					hits.Add(1)
					w.WriteHeader(status)
					_, _ = w.Write([]byte(body))
				}))
				defer server.Close()

				res := sendOneEvent(t, server.URL, &http.Client{})

				require.Error(t, res.err)
				assert.ErrorContains(t, res.err, errMsgUnableToParseResponse)
				assert.Positive(t, hits.Load())
				// Recorded as unprocessable, not as the real status or as success.
				assert.Equal(t, uint32(HttpErrorCannotProcess), res.lastHttpStatus)
				assert.Equal(t, uint64(1), res.stats.Buffers.Dropped())
				assert.Equal(t, uint64(0), res.stats.Buffers.Processed())
			})
		}
	}
}

// A JSON object is still parsed as before, whatever fields it has.
func TestAddEventsResponseObjectIsParsed(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"status":"success","bytesCharged":42,"extra":[1,2]}`))
	}))
	defer server.Close()

	res := sendOneEvent(t, server.URL, &http.Client{})

	require.NoError(t, res.err)
	assert.Equal(t, uint64(1), res.stats.Buffers.Processed())
	assert.Equal(t, uint64(0), res.stats.Buffers.Dropped())
}
