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

// Package dummyserver is an in-process fake of the DataSet addEvents API, for
// benchmarks, tests and the examples/dummy-server program.
//
// It ports the dummy-server from scalyr/opentelemetry-exporter-dataset, minus
// the deflate/HOCON handling that only the Scalyr Python agent needed. By
// default it only drains the request body, so that the server costs a client
// benchmark as little as possible; WithDecode makes it gunzip and parse each
// request and count the events in it.
package dummyserver

import (
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
)

// Settings controls how the server answers addEvents requests.
type Settings struct {
	// HTTPStatus is the status code to answer with. 0 to 201 answer 200 with
	// a success body (as the Python original does); above 201 is an error
	// response with that code.
	HTTPStatus int `json:"httpStatus"`
	// APIStatus and APIMessage override the "status" and "message" fields of
	// the response body. Empty means "success" (or "error" for an error code).
	APIStatus  string `json:"apiStatus"`
	APIMessage string `json:"apiMessage"`
	// RetryAfter, when positive, is sent as a Retry-After header, rounded up
	// to whole seconds.
	RetryAfter time.Duration `json:"retryAfter"`
	// Delay is waited before every addEvents response.
	Delay time.Duration `json:"delay"`
	// Decode makes the server gunzip and parse every request and count its
	// events. Otherwise the body is only drained.
	Decode bool `json:"decode"`
	// MaxDecodedBytes caps a decoded body. 0 means MaxDecodedBytes.
	MaxDecodedBytes int64 `json:"maxDecodedBytes"`
}

// Option changes the initial Settings.
type Option func(*Settings)

func WithHTTPStatus(code int) Option        { return func(s *Settings) { s.HTTPStatus = code } }
func WithRetryAfter(d time.Duration) Option { return func(s *Settings) { s.RetryAfter = d } }
func WithDelay(d time.Duration) Option      { return func(s *Settings) { s.Delay = d } }
func WithDecode(decode bool) Option         { return func(s *Settings) { s.Decode = decode } }

// WithMaxDecodedBytes changes the cap on a decoded body (default
// MaxDecodedBytes); a larger body is answered with 413.
func WithMaxDecodedBytes(n int64) Option { return func(s *Settings) { s.MaxDecodedBytes = n } }

func WithAPIStatus(status, message string) Option {
	return func(s *Settings) { s.APIStatus, s.APIMessage = status, message }
}

// Stats are the counters the server keeps. Events and BytesRaw are only
// counted when Decode is on, and only for accepted (success) requests.
// Failures counts rejected bodies and the error responses that HTTPStatus or
// an APIStatus starting with "error" asks for.
type Stats struct {
	Requests        uint64 `json:"requests"`
	Failures        uint64 `json:"failures"`
	Events          uint64 `json:"events"`
	BytesCompressed uint64 `json:"bytesCompressed"`
	BytesRaw        uint64 `json:"bytesRaw"`
}

// MaxDecodedBytes is the default cap on a decoded request body. The client
// never sends more than about 6 MB, so anything bigger is a mistake or a gzip
// bomb.
const MaxDecodedBytes = 64 << 20

// Limits for /params, so that a typo cannot make the fake panic or hang.
const (
	maxParamDelay      = time.Hour
	maxParamRetryAfter = 24 * time.Hour
)

var errTooLarge = errors.New("decoded body is too large")

// Server is the fake. Use Handler with httptest.NewServer or http.Server.
type Server struct {
	mu       sync.RWMutex
	settings Settings

	requests        atomic.Uint64
	failures        atomic.Uint64
	events          atomic.Uint64
	bytesCompressed atomic.Uint64
	bytesRaw        atomic.Uint64
}

// New returns a server that answers every addEvents request with success,
// unless options say otherwise.
func New(opts ...Option) *Server {
	s := &Server{}
	for _, o := range opts {
		o(&s.settings)
	}
	return s
}

// Settings returns the current settings.
func (s *Server) Settings() Settings {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.settings
}

// SetSettings replaces the settings; requests already being served keep the old ones.
func (s *Server) SetSettings(settings Settings) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.settings = settings
}

// Stats returns a snapshot of the counters.
func (s *Server) Stats() Stats {
	return Stats{
		Requests:        s.requests.Load(),
		Failures:        s.failures.Load(),
		Events:          s.events.Load(),
		BytesCompressed: s.bytesCompressed.Load(),
		BytesRaw:        s.bytesRaw.Load(),
	}
}

// Handler serves:
//
//	POST /addEvents, POST /api/addEvents  the fake API
//	GET  /stats                           Stats as JSON
//	GET  /params?http_code=&api_status=&api_message=&delay_ms=&retry_after_s=&decode=
//	                                      changes the settings, answers {"old":..,"new":..}
//	GET  /                                a liveness answer
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /addEvents", s.addEvents)
	mux.HandleFunc("POST /api/addEvents", s.addEvents)
	mux.HandleFunc("GET /stats", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, s.Stats())
	})
	mux.HandleFunc("GET /params", s.params)
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, apiBody{Status: "success", Message: "dataset-go dummy server"})
	})
	return mux
}

type apiBody struct {
	Status       string `json:"status"`
	Message      string `json:"message"`
	BytesCharged uint64 `json:"bytesCharged,omitempty"`
}

// countingReader counts the bytes read through it.
type countingReader struct {
	r io.Reader
	n uint64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += uint64(n)
	return n, err
}

func (s *Server) addEvents(w http.ResponseWriter, r *http.Request) {
	s.requests.Add(1)
	settings := s.Settings()

	body := &countingReader{r: r.Body}
	limit := settings.MaxDecodedBytes
	if limit <= 0 {
		limit = MaxDecodedBytes
	}
	charged, events, err := s.consume(body, r.Header.Get("Content-Encoding"), settings.Decode, limit)
	s.bytesCompressed.Add(body.n)
	if err != nil {
		s.failures.Add(1)
		code := http.StatusBadRequest
		if errors.Is(err, errTooLarge) {
			code = http.StatusRequestEntityTooLarge
		}
		writeJSON(w, code, apiBody{Status: "error/client/badParam", Message: err.Error()})
		return
	}

	if settings.Delay > 0 {
		t := time.NewTimer(settings.Delay)
		select {
		case <-t.C:
		case <-r.Context().Done():
			t.Stop()
			return
		}
	}

	if settings.RetryAfter > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(settings.RetryAfter.Seconds()))))
	}

	if settings.HTTPStatus > http.StatusCreated {
		s.failures.Add(1)
		writeJSON(w, settings.HTTPStatus, apiBody{
			Status:  orDefault(settings.APIStatus, "error"),
			Message: orDefault(settings.APIMessage, http.StatusText(settings.HTTPStatus)),
		})
		return
	}
	// Counted only once the request is accepted: the client resends a rejected
	// one, so its events would otherwise be counted again on every retry.
	// An error body status, as the client reads it (status starting with
	// "error"): it retries error/server*, and drops error/client* without
	// resending, but neither request was accepted.
	if strings.HasPrefix(settings.APIStatus, "error") {
		s.failures.Add(1)
	} else if settings.Decode {
		s.bytesRaw.Add(charged)
		s.events.Add(events)
	}
	writeJSON(w, http.StatusOK, apiBody{
		Status:       orDefault(settings.APIStatus, "success"),
		Message:      orDefault(settings.APIMessage, "success"),
		BytesCharged: charged,
	})
}

// consume reads the whole body. When decode is on it parses the request. It
// returns the number of bytes to report as charged and the number of events.
func (s *Server) consume(body *countingReader, encoding string, decode bool, limit int64) (uint64, uint64, error) {
	if !decode {
		if _, err := io.Copy(io.Discard, body); err != nil {
			return 0, 0, fmt.Errorf("cannot read body: %w", err)
		}
		return body.n, 0, nil
	}

	var reader io.Reader = body
	if encoding == "gzip" {
		gz, err := gzip.NewReader(body)
		if err != nil {
			return 0, 0, fmt.Errorf("cannot gunzip body: %w", err)
		}
		defer func() { _ = gz.Close() }()
		reader = gz
	}
	raw, err := io.ReadAll(io.LimitReader(reader, limit+1))
	if err != nil {
		return 0, 0, fmt.Errorf("cannot read body: %w", err)
	}
	if int64(len(raw)) > limit {
		return 0, 0, fmt.Errorf("%w: more than %d bytes", errTooLarge, limit)
	}
	var req add_events.AddEventsRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return 0, 0, fmt.Errorf("cannot parse body: %w", err)
	}
	return uint64(len(raw)), uint64(len(req.Events)), nil
}

func (s *Server) params(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	old := s.Settings()
	updated := old

	for _, p := range []struct {
		name  string
		valid func(int) bool
		rule  string
		apply func(int)
	}{
		{"http_code", ValidHTTPStatus, "0 or 100..999", func(n int) { updated.HTTPStatus = n }},
		{"delay_ms", func(n int) bool { return n >= 0 && n <= int(maxParamDelay/time.Millisecond) }, "0..3600000", func(n int) { updated.Delay = time.Duration(n) * time.Millisecond }},
		{"retry_after_s", func(n int) bool { return n >= 0 && n <= int(maxParamRetryAfter/time.Second) }, "0..86400", func(n int) { updated.RetryAfter = time.Duration(n) * time.Second }},
	} {
		if !q.Has(p.name) {
			continue
		}
		n, err := strconv.Atoi(q.Get(p.name))
		if err != nil || !p.valid(n) {
			writeJSON(w, http.StatusBadRequest, apiBody{Status: "error/client/badParam", Message: p.name + " must be an integer in " + p.rule})
			return
		}
		p.apply(n)
	}
	if q.Has("decode") {
		b, err := strconv.ParseBool(q.Get("decode"))
		if err != nil {
			writeJSON(w, http.StatusBadRequest, apiBody{Status: "error/client/badParam", Message: "decode must be a boolean"})
			return
		}
		updated.Decode = b
	}
	if q.Has("api_status") {
		updated.APIStatus = q.Get("api_status")
	}
	if q.Has("api_message") {
		updated.APIMessage = q.Get("api_message")
	}

	s.SetSettings(updated)
	writeJSON(w, http.StatusOK, map[string]Settings{"old": old, "new": updated})
}

// ValidHTTPStatus reports whether code can be used as Settings.HTTPStatus:
// 0 (meaning 200) or a three-digit code, which is what net/http accepts.
func ValidHTTPStatus(code int) bool {
	return code == 0 || (code >= 100 && code <= 999)
}

func orDefault(v, def string) string {
	if v == "" {
		return def
	}
	return v
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	body, err := json.Marshal(v)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(append(body, '\n'))
}
