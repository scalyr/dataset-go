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
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/scalyr/dataset-go/pkg/buffer_config"
)

// Retry-After comes from the server or anything on the path to it. It makes
// AddEvents reject every batch until then, so it must not exceed how long the
// client retries anyway (RetryMaxElapsedTime), and must not lie in the past.
func TestGetRetryAfterIsClamped(t *testing.T) {
	const maxElapsed = 10 * time.Second
	const def = 3 * time.Second
	cfg := newDataSetConfig("https://example.com", *newBufferSettings(
		buffer_config.WithRetryMaxElapsedTime(maxElapsed),
	), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, zap.NewNop(), nil, nil)
	require.NoError(t, err)

	cases := []struct {
		name      string
		header    string
		offset    time.Duration
		specified bool
	}{
		{"seconds within the limit", "5", 5 * time.Second, true},
		{"zero seconds", "0", 0, true},
		{"seconds at the limit", strconv.Itoa(int(maxElapsed / time.Second)), maxElapsed, true},
		{"seconds above the limit", "99999999", maxElapsed, true},
		{"seconds overflowing a Duration", "99999999999999", maxElapsed, true},
		{"negative seconds", "-5", 0, true},
		{"negative seconds overflowing a Duration", "-9223372036854775000", 0, true},
		{"date within the limit", time.Now().Add(5 * time.Second).UTC().Format(time.RFC1123), 5 * time.Second, true},
		{"far-future date", time.Now().AddDate(10, 0, 0).UTC().Format(time.RFC1123), maxElapsed, true},
		{"past date", time.Now().AddDate(-1, 0, 0).UTC().Format(time.RFC1123), 0, true},
		{"missing", "", def, false},
		{"garbage", "soon", def, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp := &http.Response{Header: http.Header{}}
			if tc.header != "" {
				resp.Header.Set("Retry-After", tc.header)
			}

			before := time.Now()
			got, specified := client.getRetryAfter(resp, def)
			after := time.Now()

			assert.Equal(t, tc.specified, specified)
			// RFC1123 dates have a resolution of one second, and the header was
			// built before this subtest started
			assert.WithinRange(t, got, before.Add(tc.offset).Add(-2*time.Second), after.Add(tc.offset).Add(time.Second))
			assert.False(t, got.After(after.Add(maxElapsed)), "never later than RetryMaxElapsedTime")
		})
	}
}

func TestGetRetryAfterWithoutResponse(t *testing.T) {
	cfg := newDataSetConfig("https://example.com", *newBufferSettings(), *newDataSetServerHostSettings())
	client, err := NewClient(cfg, &http.Client{}, zap.NewNop(), nil, nil)
	require.NoError(t, err)

	before := time.Now()
	got, specified := client.getRetryAfter(nil, 2*time.Second)

	assert.False(t, specified)
	assert.WithinRange(t, got, before.Add(2*time.Second), time.Now().Add(2*time.Second))
}
