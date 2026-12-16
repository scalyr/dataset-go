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
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
	"github.com/scalyr/dataset-go/pkg/config"
	"github.com/scalyr/dataset-go/pkg/server_host_config"
)

const redirectTestToken = "secret-write-log-token"

// hitRecorder counts the requests a server got and keeps what a leak would
// consist of: the Authorization headers and the body sizes.
type hitRecorder struct {
	mu   sync.Mutex
	auth []string
	body []int
}

func (h *hitRecorder) record(r *http.Request) {
	n64, _ := io.Copy(io.Discard, r.Body)
	n := int(n64)
	h.mu.Lock()
	defer h.mu.Unlock()
	h.auth = append(h.auth, r.Header.Get("Authorization"))
	h.body = append(h.body, n)
}

func (h *hitRecorder) hits() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.auth)
}

func (h *hitRecorder) snapshot() (auth []string, body []int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.auth...), append([]int(nil), h.body...)
}

func newRecordingServer(t *testing.T, tls bool, handler func(w http.ResponseWriter, r *http.Request)) (*httptest.Server, *hitRecorder) {
	t.Helper()
	rec := &hitRecorder{}
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec.record(r)
		handler(w, r)
	})
	var s *httptest.Server
	if tls {
		s = httptest.NewTLSServer(h)
	} else {
		s = httptest.NewServer(h)
	}
	t.Cleanup(s.Close)
	return s, rec
}

func redirectTo(target string, code int) func(w http.ResponseWriter, r *http.Request) {
	return func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target+r.URL.Path, code)
	}
}

func answerSuccess(t *testing.T) func(w http.ResponseWriter, r *http.Request) {
	return func(w http.ResponseWriter, _ *http.Request) { writeSuccess(t, w) }
}

// sendOneEventWith sends one event through a client built on httpClient and
// waits until it was sent or given up on.
func sendOneEventWith(t *testing.T, endpoint string, httpClient *http.Client) *DataSetClient {
	t.Helper()
	cfg := newDataSetConfig(endpoint, *newBufferSettings(), server_host_config.NewDefaultDataSetServerHostSettings())
	cfg.Tokens = config.DataSetTokens{WriteLog: redirectTestToken}
	sc, err := NewClient(cfg, httpClient, zap.Must(zap.NewDevelopment()), nil, nil)
	require.NoError(t, err)

	event := &add_events.Event{Thread: "5", Sev: 3, Ts: "0", Attrs: map[string]interface{}{"message": "test"}}
	bundle := &add_events.EventBundle{Event: event, Thread: &add_events.Thread{Id: "5", Name: "fred"}}
	require.NoError(t, sc.AddEvents([]*add_events.EventBundle{bundle}))
	_ = sc.Shutdown()
	return sc
}

// A redirect from the https origin to plain http on the same host name must
// not carry the Authorization header or the body: net/http compares host names
// only, so without the default policy it would send both in clear text. The
// target and the origin are both on 127.0.0.1 (different ports).
func TestRedirectHTTPSToHTTPSameHostIsRefused(t *testing.T) {
	for _, code := range []int{
		http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther,
		http.StatusTemporaryRedirect, http.StatusPermanentRedirect,
	} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			t.Parallel()
			target, targetHits := newRecordingServer(t, false, func(w http.ResponseWriter, _ *http.Request) {
				t.Error("the plain http target must not be reached")
			})
			origin, originHits := newRecordingServer(t, true, redirectTo(target.URL, code))

			sc := sendOneEventWith(t, origin.URL, origin.Client())

			assert.Equal(t, 0, targetHits.hits(), "nothing must reach the http target")
			auth, _ := originHits.snapshot()
			require.NotEmpty(t, auth, "the origin must have been called")
			assert.Equal(t, "Bearer "+redirectTestToken, auth[0], "control: the https origin gets the token")
			require.Error(t, sc.LastError())
			assert.Contains(t, sc.LastError().Error(), "https to http")
			assert.NotContains(t, sc.LastError().Error(), redirectTestToken)
			assert.Equal(t, uint64(1), sc.Statistics().Buffers.Dropped())
		})
	}
}

func TestNoRedirectStillSendsAuthorization(t *testing.T) {
	origin, hits := newRecordingServer(t, true, answerSuccess(t))

	sc := sendOneEventWith(t, origin.URL, origin.Client())

	auth, body := hits.snapshot()
	require.Len(t, auth, 1)
	assert.Equal(t, "Bearer "+redirectTestToken, auth[0])
	assert.Positive(t, body[0])
	assert.Equal(t, 1.0, sc.Statistics().Events.SuccessRate())
}

// A redirect that stays on https is followed, as net/http does: the addEvents
// API does not redirect in normal operation, but a proxy or a moved endpoint
// may, and nothing is sent in clear text.
func TestRedirectHTTPSToHTTPSIsFollowed(t *testing.T) {
	target, targetHits := newRecordingServer(t, true, answerSuccess(t))
	origin, _ := newRecordingServer(t, true, redirectTo(target.URL, http.StatusTemporaryRedirect))

	sc := sendOneEventWith(t, origin.URL, origin.Client())

	auth, body := targetHits.snapshot()
	require.Len(t, auth, 1)
	assert.Equal(t, "Bearer "+redirectTestToken, auth[0], "same host name: net/http keeps the header")
	assert.Positive(t, body[0], "307 replays the body")
	assert.Equal(t, 1.0, sc.Statistics().Events.SuccessRate())
}

// A plain http endpoint (for example a local test server) may redirect to
// plain http: there is nothing to downgrade.
func TestRedirectHTTPToHTTPIsFollowed(t *testing.T) {
	target, targetHits := newRecordingServer(t, false, answerSuccess(t))
	origin, _ := newRecordingServer(t, false, redirectTo(target.URL, http.StatusTemporaryRedirect))

	sc := sendOneEventWith(t, origin.URL, &http.Client{})

	assert.Equal(t, 1, targetHits.hits())
	assert.Equal(t, 1.0, sc.Statistics().Events.SuccessRate())
}

// The cap of net/http is kept: a chain stops at its 10th request (the original
// and 9 redirects). A failed buffer is retried, and every attempt makes the
// same chain, so the number of requests is a multiple of the cap whatever the
// retry timing is.
func TestRedirectLoopStopsAfterTenRedirects(t *testing.T) {
	var self string
	origin, hits := newRecordingServer(t, true, func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, self+r.URL.Path, http.StatusTemporaryRedirect)
	})
	self = origin.URL

	sc := sendOneEventWith(t, origin.URL, origin.Client())

	n := hits.hits()
	assert.Positive(t, n)
	assert.Zero(t, n%maxRedirects, "every attempt must make exactly %d requests, got %d in total", maxRedirects, n)
	require.Error(t, sc.LastError())
	assert.Contains(t, sc.LastError().Error(), "stopped after 10 redirects")
}

// A CheckRedirect of the caller replaces the default policy, in both
// directions.
func TestCallerCheckRedirectIsRespected(t *testing.T) {
	t.Run("caller allows the downgrade", func(t *testing.T) {
		target, targetHits := newRecordingServer(t, false, answerSuccess(t))
		origin, _ := newRecordingServer(t, true, redirectTo(target.URL, http.StatusTemporaryRedirect))
		httpClient := origin.Client()
		called := 0
		httpClient.CheckRedirect = func(*http.Request, []*http.Request) error {
			called++
			return nil
		}

		sc := sendOneEventWith(t, origin.URL, httpClient)

		assert.Equal(t, 1, called)
		assert.Equal(t, 1, targetHits.hits(), "the caller opted in, the redirect is followed")
		assert.Equal(t, 1.0, sc.Statistics().Events.SuccessRate())
	})

	t.Run("caller refuses every redirect", func(t *testing.T) {
		target, targetHits := newRecordingServer(t, true, answerSuccess(t))
		origin, _ := newRecordingServer(t, true, redirectTo(target.URL, http.StatusTemporaryRedirect))
		httpClient := origin.Client()
		httpClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

		sendOneEventWith(t, origin.URL, httpClient)

		assert.Equal(t, 0, targetHits.hits())
	})
}

// The client of the caller is shared with the rest of their process: it is
// never changed, the default policy goes on a copy that sends the requests.
func TestNewClientDoesNotMutateCallerClient(t *testing.T) {
	cfg := newDataSetConfig("https://example.com", *newBufferSettings(), server_host_config.NewDefaultDataSetServerHostSettings())
	callerClient := &http.Client{Transport: http.DefaultTransport, Timeout: time.Minute}

	sc, err := NewClient(cfg, callerClient, nil, nil, nil)
	require.NoError(t, err)
	defer func() { _ = sc.Shutdown() }()

	assert.Same(t, callerClient, sc.Client)
	assert.Nil(t, callerClient.CheckRedirect)
	sender := sc.httpClient()
	assert.NotSame(t, callerClient, sender)
	assert.NotNil(t, sender.CheckRedirect)
	assert.Same(t, callerClient.Transport, sender.Transport)
	assert.Equal(t, callerClient.Timeout, sender.Timeout)
}

func TestNewClientKeepsCallerCheckRedirect(t *testing.T) {
	cfg := newDataSetConfig("https://example.com", *newBufferSettings(), server_host_config.NewDefaultDataSetServerHostSettings())
	callerClient := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return nil }}

	sc, err := NewClient(cfg, callerClient, nil, nil, nil)
	require.NoError(t, err)
	defer func() { _ = sc.Shutdown() }()

	assert.Same(t, callerClient, sc.httpClient(), "a client with its own policy is used as is")
}

func TestNewClientNilClientGetsDefaultPolicy(t *testing.T) {
	cfg := newDataSetConfig("https://example.com", *newBufferSettings(), server_host_config.NewDefaultDataSetServerHostSettings())

	sc, err := NewClient(cfg, nil, nil, nil, nil)
	require.NoError(t, err)
	defer func() { _ = sc.Shutdown() }()

	assert.NotNil(t, sc.httpClient().CheckRedirect)
	assert.Equal(t, defaultHTTPTimeout, sc.httpClient().Timeout)
}

// A DataSetClient literal, as some tests build, sends through Client.
func TestHTTPClientFallsBackToClient(t *testing.T) {
	c := &DataSetClient{Client: &http.Client{}}
	assert.Same(t, c.Client, c.httpClient())
}

func TestRefuseHTTPSDowngrade(t *testing.T) {
	mustReq := func(raw string) *http.Request {
		u, err := url.Parse(raw)
		require.NoError(t, err)
		return &http.Request{URL: u}
	}
	via := func(n int, raw string) []*http.Request {
		out := make([]*http.Request, n)
		for i := range out {
			out[i] = mustReq(raw)
		}
		return out
	}
	tests := []struct {
		name    string
		next    string
		via     []*http.Request
		wantErr string
	}{
		{name: "https to http same host", next: "http://app.example.com/x", via: via(1, "https://app.example.com/"), wantErr: "https to http"},
		{name: "https to http other host", next: "http://evil.example.org/x", via: via(1, "https://app.example.com/"), wantErr: "https to http"},
		{name: "https to http other port", next: "http://app.example.com:8080/x", via: via(1, "https://app.example.com/"), wantErr: "https to http"},
		{name: "http then https then http", next: "http://app.example.com/x", via: append(via(1, "http://app.example.com/"), mustReq("https://app.example.com/")), wantErr: "https to http"},
		{name: "https to https", next: "https://app.example.com/x", via: via(1, "https://app.example.com/")},
		{name: "http to https", next: "https://app.example.com/x", via: via(1, "http://app.example.com/")},
		{name: "http to http", next: "http://app.example.com/x", via: via(1, "http://app.example.com/")},
		{name: "10th request", next: "https://app.example.com/x", via: via(9, "https://app.example.com/")},
		{name: "11th request refused", next: "https://app.example.com/x", via: via(10, "https://app.example.com/"), wantErr: "stopped after 10 redirects"},
		{name: "no history", next: "http://app.example.com/x"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := RefuseHTTPSDowngrade(mustReq(tt.next), tt.via)
			if tt.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

// The signature is that of http.Client.CheckRedirect, so the function can be
// assigned to it and called from a caller's own policy.
var _ func(req *http.Request, via []*http.Request) error = RefuseHTTPSDowngrade

func ExampleRefuseHTTPSDowngrade() {
	// A caller's own rule, added on top of the default policy: the composed
	// policy is never weaker than RefuseHTTPSDowngrade.
	policy := func(req *http.Request, via []*http.Request) error {
		if req.URL.Hostname() != via[0].URL.Hostname() {
			return errors.New("redirect to another host")
		}
		return RefuseHTTPSDowngrade(req, via)
	}
	httpClient := &http.Client{CheckRedirect: policy}
	_ = httpClient

	origin, _ := http.NewRequest(http.MethodPost, "https://app.example.com/api/addEvents", nil)
	for _, target := range []string{"https://app.example.com/v2", "http://app.example.com/v2", "https://other.example.com/"} {
		next, _ := http.NewRequest(http.MethodPost, target, nil)
		fmt.Println(target, policy(next, []*http.Request{origin}))
	}
	// Output:
	// https://app.example.com/v2 <nil>
	// http://app.example.com/v2 refusing redirect from https to http
	// https://other.example.com/ redirect to another host
}

// composedPolicy is a caller's CheckRedirect that allows one host and
// delegates to RefuseHTTPSDowngrade for everything else.
func composedPolicy(allowedHost string, calls *atomic.Int32) func(*http.Request, []*http.Request) error {
	return func(req *http.Request, via []*http.Request) error {
		calls.Add(1)
		if req.URL.Hostname() == allowedHost {
			return nil
		}
		return RefuseHTTPSDowngrade(req, via)
	}
}

func TestComposedPolicyEndToEnd(t *testing.T) {
	t.Run("https to https is followed", func(t *testing.T) {
		target, targetHits := newRecordingServer(t, true, answerSuccess(t))
		origin, _ := newRecordingServer(t, true, redirectTo(target.URL, http.StatusTemporaryRedirect))
		var calls atomic.Int32
		httpClient := origin.Client()
		httpClient.CheckRedirect = composedPolicy("allowed.invalid", &calls)

		sc := sendOneEventWith(t, origin.URL, httpClient)

		assert.Equal(t, int32(1), calls.Load(), "the composed policy is used as is")
		assert.Equal(t, 1, targetHits.hits())
		assert.Equal(t, 1.0, sc.Statistics().Events.SuccessRate())
	})

	t.Run("downgrade is refused with the same error", func(t *testing.T) {
		target, targetHits := newRecordingServer(t, false, func(http.ResponseWriter, *http.Request) {
			t.Error("the plain http target must not be reached")
		})
		origin, _ := newRecordingServer(t, true, redirectTo(target.URL, http.StatusTemporaryRedirect))
		var calls atomic.Int32
		httpClient := origin.Client()
		httpClient.CheckRedirect = composedPolicy("allowed.invalid", &calls)

		sc := sendOneEventWith(t, origin.URL, httpClient)

		assert.Positive(t, calls.Load())
		assert.Equal(t, 0, targetHits.hits())
		require.Error(t, sc.LastError())
		assert.Contains(t, sc.LastError().Error(), ErrHTTPSDowngrade.Error())
	})

	t.Run("allowed host skips the delegate", func(t *testing.T) {
		target, targetHits := newRecordingServer(t, false, answerSuccess(t))
		origin, _ := newRecordingServer(t, true, redirectTo(target.URL, http.StatusTemporaryRedirect))
		var calls atomic.Int32
		httpClient := origin.Client()
		httpClient.CheckRedirect = composedPolicy("127.0.0.1", &calls)

		sc := sendOneEventWith(t, origin.URL, httpClient)

		assert.Equal(t, 1, targetHits.hits(), "the caller's exception wins")
		assert.Equal(t, 1.0, sc.Statistics().Events.SuccessRate())
	})
}

func TestComposedPolicyKeepsCapAndError(t *testing.T) {
	u, err := url.Parse("https://app.example.com/")
	require.NoError(t, err)
	req := &http.Request{URL: u}
	via := make([]*http.Request, 10)
	for i := range via {
		via[i] = req
	}
	var calls atomic.Int32
	policy := composedPolicy("allowed.invalid", &calls)

	require.Error(t, policy(req, via))
	assert.NoError(t, policy(req, via[:9]))

	down := &http.Request{URL: &url.URL{Scheme: "http", Host: "app.example.com"}}
	assert.ErrorIs(t, policy(down, via[:1]), ErrHTTPSDowngrade)
}

// ErrHTTPSDowngrade lets a caller tell a refused downgrade from other redirect
// errors, also through the *url.Error that http.Client returns.
func TestErrHTTPSDowngrade(t *testing.T) {
	t.Run("through a real http.Client.Do", func(t *testing.T) {
		target, targetHits := newRecordingServer(t, false, answerSuccess(t))
		origin, _ := newRecordingServer(t, true, redirectTo(target.URL, http.StatusTemporaryRedirect))
		httpClient := origin.Client()
		httpClient.CheckRedirect = RefuseHTTPSDowngrade

		resp, err := httpClient.Get(origin.URL)
		if resp != nil {
			_ = resp.Body.Close()
		}

		require.Error(t, err)
		var urlErr *url.Error
		require.ErrorAs(t, err, &urlErr)
		assert.ErrorIs(t, err, ErrHTTPSDowngrade)
		assert.Equal(t, 0, targetHits.hits())
	})

	t.Run("not for other redirect errors or nil", func(t *testing.T) {
		u, err := url.Parse("https://app.example.com/")
		require.NoError(t, err)
		req := &http.Request{URL: u}
		via := make([]*http.Request, maxRedirects)
		for i := range via {
			via[i] = req
		}

		capErr := RefuseHTTPSDowngrade(req, via)
		require.Error(t, capErr)
		assert.NotErrorIs(t, capErr, ErrHTTPSDowngrade)
		assert.NoError(t, RefuseHTTPSDowngrade(req, via[:1]))
		assert.NotErrorIs(t, RefuseHTTPSDowngrade(req, via[:1]), ErrHTTPSDowngrade)
		assert.NotErrorIs(t, errors.New("refusing redirect from https to http"), ErrHTTPSDowngrade,
			"identity, not the message, is what counts")
	})

	t.Run("survives wrapping by a caller's policy", func(t *testing.T) {
		policy := func(req *http.Request, via []*http.Request) error {
			if err := RefuseHTTPSDowngrade(req, via); err != nil {
				return fmt.Errorf("my policy: %w", err)
			}
			return nil
		}
		down := &http.Request{URL: &url.URL{Scheme: "http", Host: "app.example.com"}}
		origin := &http.Request{URL: &url.URL{Scheme: "https", Host: "app.example.com"}}

		err := policy(down, []*http.Request{origin})

		assert.ErrorIs(t, err, ErrHTTPSDowngrade)
	})

	t.Run("through NewClient end to end", func(t *testing.T) {
		target, targetHits := newRecordingServer(t, false, answerSuccess(t))
		origin, _ := newRecordingServer(t, true, redirectTo(target.URL+"/x?token=abc", http.StatusTemporaryRedirect))

		sc := sendOneEventWith(t, origin.URL, origin.Client())

		assert.Equal(t, 0, targetHits.hits())
		assert.ErrorIs(t, sc.LastError(), ErrHTTPSDowngrade)
	})

	t.Run("conformance: stable message without token or URL", func(t *testing.T) {
		require.NotNil(t, ErrHTTPSDowngrade)
		assert.Equal(t, "refusing redirect from https to http", ErrHTTPSDowngrade.Error())

		origin, _ := newRecordingServer(t, true, redirectTo("http://127.0.0.1:1/x?token="+redirectTestToken, http.StatusTemporaryRedirect))
		httpClient := origin.Client()
		httpClient.CheckRedirect = RefuseHTTPSDowngrade
		req, err := http.NewRequest(http.MethodPost, origin.URL, nil)
		require.NoError(t, err)
		req.Header.Set("Authorization", "Bearer "+redirectTestToken)

		resp, err := httpClient.Do(req)
		if resp != nil {
			_ = resp.Body.Close()
		}
		require.ErrorIs(t, err, ErrHTTPSDowngrade)
		assert.NotContains(t, errors.Unwrap(err).Error(), redirectTestToken)
		assert.NotContains(t, errors.Unwrap(err).Error(), "token=")
		assert.Equal(t, ErrHTTPSDowngrade.Error(), errors.Unwrap(err).Error())
	})
}
