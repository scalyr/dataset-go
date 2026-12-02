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

package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scalyr/dataset-go/internal/dummyserver"
)

// start runs the program on a free port and returns its address and a
// function that stops it and returns run's error and output.
func start(t *testing.T, args ...string) (string, func() (error, string)) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	var stderr bytes.Buffer
	ready := make(chan string, 1)
	done := make(chan error, 1)
	go func() { done <- run(ctx, append([]string{"-addr", "127.0.0.1:0"}, args...), &stderr, ready) }()
	select {
	case addr := <-ready:
		return "http://" + addr, func() (error, string) {
			// Keep-alive connections would hold up the graceful shutdown.
			http.DefaultClient.CloseIdleConnections()
			cancel()
			return <-done, stderr.String()
		}
	case err := <-done:
		cancel()
		t.Fatalf("run exited early: %v, %s", err, stderr.String())
	case <-time.After(10 * time.Second):
		cancel()
		t.Fatal("server did not start")
	}
	return "", nil
}

func postEvents(t *testing.T, url string) *http.Response {
	t.Helper()
	var b bytes.Buffer
	g := gzip.NewWriter(&b)
	_, err := g.Write([]byte(`{"session":"s","events":[{"attrs":{}},{"attrs":{}}]}`))
	require.NoError(t, err)
	require.NoError(t, g.Close())
	req, err := http.NewRequest(http.MethodPost, url+"/api/addEvents", &b)
	require.NoError(t, err)
	req.Header.Set("Content-Encoding", "gzip")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	_ = resp.Body.Close()
	return resp
}

func TestServesAndShutsDown(t *testing.T) {
	url, stop := start(t)
	assert.Equal(t, http.StatusOK, postEvents(t, url).StatusCode)

	resp, err := http.Get(url + "/stats")
	require.NoError(t, err)
	var st dummyserver.Stats
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&st))
	_ = resp.Body.Close()
	assert.Equal(t, uint64(2), st.Events, "decode is on by default")

	err, out := stop()
	require.NoError(t, err)
	assert.Contains(t, out, "listening on 127.0.0.1:")
	assert.Contains(t, out, "stopped; stats: {Requests:1 Failures:0 Events:2")
}

func TestFlagsSetTheResponse(t *testing.T) {
	url, stop := start(t, "-status", "429", "-retry-after", "30s")
	resp := postEvents(t, url)
	assert.Equal(t, http.StatusTooManyRequests, resp.StatusCode)
	assert.Equal(t, "30", resp.Header.Get("Retry-After"))
	err, _ := stop()
	require.NoError(t, err)
}

// The fake has an unauthenticated /params; it must not listen on every
// interface unless asked to.
func TestDefaultAddressIsLoopback(t *testing.T) {
	host, _, err := net.SplitHostPort(defaultAddr)
	require.NoError(t, err)
	assert.True(t, net.ParseIP(host).IsLoopback(), "default -addr %q", defaultAddr)
}

func TestInvalidFlags(t *testing.T) {
	for name, args := range map[string][]string{
		"negative delay": {"-delay", "-1s"},
		"bad status":     {"-status", "1000"},
		"tiny status":    {"-status", "50"},
		"unknown flag":   {"-nope"},
		"positional":     {"extra"},
		"bad address":    {"-addr", "not-an-address"},
	} {
		t.Run(name, func(t *testing.T) {
			var stderr bytes.Buffer
			assert.Error(t, run(context.Background(), args, &stderr, nil))
		})
	}
}
