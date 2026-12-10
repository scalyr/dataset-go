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

package dummyserver_test

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/scalyr/dataset-go/internal/dummyserver"
	"github.com/scalyr/dataset-go/internal/eventgen"
	"github.com/scalyr/dataset-go/pkg/api/add_events"
	"github.com/scalyr/dataset-go/pkg/api/request"
	"github.com/scalyr/dataset-go/pkg/buffer_config"
	"github.com/scalyr/dataset-go/pkg/client"
	"github.com/scalyr/dataset-go/pkg/config"
	"github.com/scalyr/dataset-go/pkg/server_host_config"
)

func gzipped(t *testing.T, data []byte) []byte {
	t.Helper()
	var b bytes.Buffer
	g := gzip.NewWriter(&b)
	_, err := g.Write(data)
	require.NoError(t, err)
	require.NoError(t, g.Close())
	return b.Bytes()
}

func addEventsBody(t *testing.T, events int) []byte {
	t.Helper()
	req := add_events.AddEventsRequest{
		AuthParams: request.AuthParams{},
		AddEventsRequestParams: add_events.AddEventsRequestParams{
			Session: "s",
			Events:  make([]*add_events.Event, events),
		},
	}
	for i := range req.Events {
		req.Events[i] = &add_events.Event{Thread: "T", Attrs: map[string]interface{}{"message": "m"}}
	}
	raw, err := json.Marshal(req)
	require.NoError(t, err)
	return raw
}

func post(t *testing.T, url string, body []byte, gz bool) (*http.Response, add_events.AddEventsResponse) {
	t.Helper()
	if gz {
		body = gzipped(t, body)
	}
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	require.NoError(t, err)
	if gz {
		req.Header.Set("Content-Encoding", "gzip")
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	var parsed add_events.AddEventsResponse
	raw, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, &parsed), "body %q", raw)
	return resp, parsed
}

func start(t *testing.T, opts ...dummyserver.Option) (*dummyserver.Server, *httptest.Server) {
	t.Helper()
	s := dummyserver.New(opts...)
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	return s, ts
}

// Happy path + conformance: the response parses into AddEventsResponse.
func TestDecodeCountsEventsAndBytes(t *testing.T) {
	s, ts := start(t, dummyserver.WithDecode(true))
	raw := addEventsBody(t, 3)
	for _, path := range []string{"/addEvents", "/api/addEvents"} {
		resp, parsed := post(t, ts.URL+path, raw, true)
		assert.Equal(t, http.StatusOK, resp.StatusCode)
		assert.Equal(t, "application/json", resp.Header.Get("Content-Type"))
		assert.Equal(t, "success", parsed.Status)
		assert.Equal(t, int64(len(raw)), parsed.BytesCharged)
	}
	st := s.Stats()
	assert.Equal(t, uint64(2), st.Requests)
	assert.Equal(t, uint64(6), st.Events)
	assert.Equal(t, uint64(2*len(raw)), st.BytesRaw)
	assert.Equal(t, uint64(2*len(gzipped(t, raw))), st.BytesCompressed)
	assert.Zero(t, st.Failures)
}

func TestDecodeAcceptsUncompressedBody(t *testing.T) {
	s, ts := start(t, dummyserver.WithDecode(true))
	resp, _ := post(t, ts.URL+"/api/addEvents", addEventsBody(t, 2), false)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, uint64(2), s.Stats().Events)
}

func TestDrainModeDoesNotDecode(t *testing.T) {
	s, ts := start(t)
	// Not valid gzip or JSON: drain mode must not care.
	resp, parsed := post(t, ts.URL+"/api/addEvents", []byte("not json"), false)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, "success", parsed.Status)
	st := s.Stats()
	assert.Equal(t, uint64(1), st.Requests)
	assert.Equal(t, uint64(len("not json")), st.BytesCompressed)
	assert.Zero(t, st.Events)
	assert.Zero(t, st.BytesRaw)
}

func TestBadBodiesAreRejected(t *testing.T) {
	for name, tc := range map[string]struct {
		body []byte
		gz   bool
	}{
		"bad gzip":     {body: []byte("definitely not gzip"), gz: false},
		"bad json":     {body: []byte("{not json"), gz: true},
		"truncated gz": {body: nil, gz: false},
	} {
		t.Run(name, func(t *testing.T) {
			s, ts := start(t, dummyserver.WithDecode(true))
			body := tc.body
			if tc.gz {
				body = gzipped(t, body)
			}
			req, err := http.NewRequest(http.MethodPost, ts.URL+"/api/addEvents", bytes.NewReader(body))
			require.NoError(t, err)
			req.Header.Set("Content-Encoding", "gzip")
			resp, err := http.DefaultClient.Do(req)
			require.NoError(t, err)
			defer func() { _ = resp.Body.Close() }()
			var parsed add_events.AddEventsResponse
			require.NoError(t, json.NewDecoder(resp.Body).Decode(&parsed))
			assert.Equal(t, http.StatusBadRequest, resp.StatusCode)
			assert.Equal(t, "error/client/badParam", parsed.Status)
			assert.Equal(t, uint64(1), s.Stats().Failures)
			assert.Zero(t, s.Stats().Events)
		})
	}
}

func TestWrongMethodAndPath(t *testing.T) {
	_, ts := start(t)
	resp, err := http.Get(ts.URL + "/api/addEvents")
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Equal(t, http.StatusMethodNotAllowed, resp.StatusCode)

	resp, err = http.Get(ts.URL + "/nope")
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Equal(t, http.StatusNotFound, resp.StatusCode)
}

func TestEmptyEvents(t *testing.T) {
	s, ts := start(t, dummyserver.WithDecode(true))
	resp, _ := post(t, ts.URL+"/api/addEvents", addEventsBody(t, 0), true)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Zero(t, s.Stats().Events)
	assert.Equal(t, uint64(1), s.Stats().Requests)
}

func TestErrorResponseWithRetryAfter(t *testing.T) {
	s, ts := start(t, dummyserver.WithHTTPStatus(http.StatusTooManyRequests), dummyserver.WithRetryAfter(30*time.Second))
	resp, parsed := post(t, ts.URL+"/api/addEvents", addEventsBody(t, 1), true)
	assert.Equal(t, http.StatusTooManyRequests, resp.StatusCode)
	assert.Equal(t, "30", resp.Header.Get("Retry-After"))
	assert.Equal(t, "error", parsed.Status)
	assert.Equal(t, "Too Many Requests", parsed.Message)
	assert.Equal(t, uint64(1), s.Stats().Failures)
}

// The client resends a rejected request, so counting the events of an error
// response would report every retried event twice.
func TestErrorResponseCountsNoEvents(t *testing.T) {
	s, ts := start(t, dummyserver.WithDecode(true), dummyserver.WithHTTPStatus(530))
	resp, _ := post(t, ts.URL+"/api/addEvents", addEventsBody(t, 3), true)
	assert.Equal(t, 530, resp.StatusCode)
	st := s.Stats()
	assert.Zero(t, st.Events, "events of a rejected request were counted")
	assert.Zero(t, st.BytesRaw, "bytes of a rejected request were counted")
	assert.Equal(t, uint64(1), st.Failures)
	assert.Positive(t, st.BytesCompressed, "received bytes are counted either way")

	s.SetSettings(dummyserver.Settings{Decode: true})
	resp, _ = post(t, ts.URL+"/api/addEvents", addEventsBody(t, 3), true)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	st = s.Stats()
	assert.Equal(t, uint64(3), st.Events, "only the accepted request counts")
	assert.Positive(t, st.BytesRaw)
	assert.Equal(t, uint64(2), st.Requests)
}

// A 200 whose body reports an error is retried by the client as well.
func TestErrorAPIStatusCountsNoEvents(t *testing.T) {
	s, ts := start(t, dummyserver.WithDecode(true), dummyserver.WithAPIStatus("error/server/backoff", "slow down"))
	resp, parsed := post(t, ts.URL+"/api/addEvents", addEventsBody(t, 3), true)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, "error/server/backoff", parsed.Status)
	st := s.Stats()
	assert.Zero(t, st.Events)
	assert.Zero(t, st.BytesRaw)
	assert.Equal(t, uint64(1), st.Failures)
}

// The client treats only a status starting with "error" as not accepted, so
// any other status counts the events, as the client will not resend them.
func TestNonErrorAPIStatusCountsEvents(t *testing.T) {
	for _, status := range []string{"success", "success/partial", "warning"} {
		s, ts := start(t, dummyserver.WithDecode(true), dummyserver.WithAPIStatus(status, ""))
		_, parsed := post(t, ts.URL+"/api/addEvents", addEventsBody(t, 3), true)
		assert.Equal(t, status, parsed.Status)
		st := s.Stats()
		assert.Equal(t, uint64(3), st.Events, status)
		assert.Zero(t, st.Failures, status)
	}
}

func TestErrorClientAPIStatusCountsNoEvents(t *testing.T) {
	s, ts := start(t, dummyserver.WithDecode(true), dummyserver.WithAPIStatus("error/client/badParam", "bad"))
	post(t, ts.URL+"/api/addEvents", addEventsBody(t, 3), true)
	st := s.Stats()
	assert.Zero(t, st.Events)
	assert.Equal(t, uint64(1), st.Failures)
}

func TestRetryAfterIsRoundedUp(t *testing.T) {
	_, ts := start(t, dummyserver.WithHTTPStatus(http.StatusServiceUnavailable), dummyserver.WithRetryAfter(500*time.Millisecond))
	resp, _ := post(t, ts.URL+"/api/addEvents", addEventsBody(t, 1), true)
	assert.Equal(t, "1", resp.Header.Get("Retry-After"), "a sub-second value must not become 0")
}

func TestStatusUpTo201AnswersSuccess(t *testing.T) {
	for _, code := range []int{0, 200, 201} {
		_, ts := start(t, dummyserver.WithHTTPStatus(code))
		resp, parsed := post(t, ts.URL+"/api/addEvents", addEventsBody(t, 1), true)
		assert.Equal(t, http.StatusOK, resp.StatusCode, "code %d", code)
		assert.Equal(t, "success", parsed.Status, "code %d", code)
	}
}

// A gzip bomb must not be decoded without a limit.
func TestOversizedDecodedBodyIsRejected(t *testing.T) {
	const limit = 1 << 20
	for name, size := range map[string]int{"at the limit": limit, "one byte over": limit + 1} {
		t.Run(name, func(t *testing.T) {
			s, ts := start(t, dummyserver.WithDecode(true), dummyserver.WithMaxDecodedBytes(limit))
			// Valid JSON of exactly size bytes: {"session":"xxx..."}.
			pad := strings.Repeat("x", size-len(`{"session":""}`))
			body := gzipped(t, []byte(`{"session":"`+pad+`"}`))
			req, err := http.NewRequest(http.MethodPost, ts.URL+"/api/addEvents", bytes.NewReader(body))
			require.NoError(t, err)
			req.Header.Set("Content-Encoding", "gzip")
			resp, err := http.DefaultClient.Do(req)
			require.NoError(t, err)
			_ = resp.Body.Close()
			if size <= limit {
				assert.Equal(t, http.StatusOK, resp.StatusCode)
				assert.Equal(t, uint64(size), s.Stats().BytesRaw)
				return
			}
			assert.Equal(t, http.StatusRequestEntityTooLarge, resp.StatusCode)
			assert.Equal(t, uint64(1), s.Stats().Failures)
			assert.Zero(t, s.Stats().BytesRaw)
		})
	}
}

func TestDefaultDecodedLimitIsAboveTheClientsLimit(t *testing.T) {
	assert.Greater(t, int64(dummyserver.MaxDecodedBytes), int64(buffer_config.LimitBufferSize))
}

func TestValidHTTPStatus(t *testing.T) {
	for code, want := range map[int]bool{0: true, 100: true, 200: true, 999: true, -1: false, 1: false, 99: false, 1000: false} {
		assert.Equal(t, want, dummyserver.ValidHTTPStatus(code), "code %d", code)
	}
}

func TestAPIStatusOverride(t *testing.T) {
	_, ts := start(t, dummyserver.WithAPIStatus("error/server/backoff", "slow down"))
	resp, parsed := post(t, ts.URL+"/api/addEvents", addEventsBody(t, 1), true)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, "error/server/backoff", parsed.Status)
	assert.Equal(t, "slow down", parsed.Message)
}

func TestDelay(t *testing.T) {
	_, ts := start(t, dummyserver.WithDelay(50*time.Millisecond))
	began := time.Now()
	post(t, ts.URL+"/api/addEvents", addEventsBody(t, 1), true)
	assert.GreaterOrEqual(t, time.Since(began), 50*time.Millisecond)
}

func getJSON(t *testing.T, url string, v any) int {
	t.Helper()
	resp, err := http.Get(url)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.NoError(t, json.NewDecoder(resp.Body).Decode(v))
	return resp.StatusCode
}

func TestParamsChangeSettingsAtRuntime(t *testing.T) {
	s, ts := start(t)
	var answer map[string]dummyserver.Settings
	code := getJSON(t, ts.URL+"/params?http_code=530&api_status=error&api_message=down&delay_ms=5&retry_after_s=2&decode=true", &answer)
	require.Equal(t, http.StatusOK, code)
	assert.Equal(t, dummyserver.Settings{}, answer["old"])
	want := dummyserver.Settings{HTTPStatus: 530, APIStatus: "error", APIMessage: "down", Delay: 5 * time.Millisecond, RetryAfter: 2 * time.Second, Decode: true}
	assert.Equal(t, want, answer["new"])
	assert.Equal(t, want, s.Settings())

	resp, _ := post(t, ts.URL+"/api/addEvents", addEventsBody(t, 1), true)
	assert.Equal(t, 530, resp.StatusCode)

	// Only the given parameters change.
	code = getJSON(t, ts.URL+"/params?http_code=200", &answer)
	require.Equal(t, http.StatusOK, code)
	want.HTTPStatus = 200
	assert.Equal(t, want, s.Settings())
}

func TestParamsRejectsInvalidValues(t *testing.T) {
	for _, q := range []string{
		"http_code=abc", "http_code=50", "http_code=1000", "http_code=-1",
		"delay_ms=-1", "delay_ms=3600001", "delay_ms=99999999999999999999",
		"retry_after_s=1.5", "retry_after_s=86401", "decode=maybe",
	} {
		t.Run(q, func(t *testing.T) {
			s, ts := start(t)
			var body map[string]string
			code := getJSON(t, ts.URL+"/params?"+q, &body)
			assert.Equal(t, http.StatusBadRequest, code)
			assert.Equal(t, "error/client/badParam", body["status"])
			assert.Equal(t, dummyserver.Settings{}, s.Settings(), "settings unchanged")
		})
	}
}

func TestStatsAndRootEndpoints(t *testing.T) {
	_, ts := start(t, dummyserver.WithDecode(true))
	post(t, ts.URL+"/api/addEvents", addEventsBody(t, 4), true)
	var st dummyserver.Stats
	require.Equal(t, http.StatusOK, getJSON(t, ts.URL+"/stats", &st))
	assert.Equal(t, uint64(4), st.Events)
	assert.Equal(t, uint64(1), st.Requests)

	var root map[string]string
	require.Equal(t, http.StatusOK, getJSON(t, ts.URL+"/", &root))
	assert.Equal(t, "success", root["status"])
}

// Seam: the real client sends through the fake, and both sides agree on the
// number of events.
func TestRealClientAgainstServer(t *testing.T) {
	s, ts := start(t, dummyserver.WithDecode(true))
	defaults := buffer_config.NewDefaultDataSetBufferSettings()
	bufferSettings, err := defaults.WithOptions(
		buffer_config.WithRetryShutdownTimeout(10*time.Second),
		// Shutdown polls for completion at the retry interval; use the minimum.
		buffer_config.WithRetryInitialInterval(50*time.Millisecond),
		buffer_config.WithRetryMaxInterval(time.Second),
	)
	require.NoError(t, err)
	cfg := &config.DataSetConfig{
		Endpoint:           ts.URL,
		Tokens:             config.DataSetTokens{WriteLog: "token"},
		BufferSettings:     *bufferSettings,
		ServerHostSettings: server_host_config.DataSetServerHostSettings{ServerHost: "host"},
	}
	c, err := client.NewClient(cfg, &http.Client{}, zap.NewNop(), nil, nil)
	require.NoError(t, err)

	bundles, err := eventgen.Bundles(eventgen.Config{Seed: 1, Count: 250, MsgLenMu: 100, MsgLenSigma: 10})
	require.NoError(t, err)
	require.NoError(t, c.AddEvents(bundles))
	require.NoError(t, c.Shutdown())

	st := s.Stats()
	assert.Equal(t, uint64(len(bundles)), st.Events)
	assert.Zero(t, st.Failures)
	assert.Positive(t, st.Requests)
	assert.Less(t, st.BytesCompressed, st.BytesRaw, "the client gzips")
	assert.True(t, strings.HasPrefix(ts.URL, "http://127.0.0.1"), "loopback only")
}
