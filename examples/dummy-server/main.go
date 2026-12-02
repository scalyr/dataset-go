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

// dummy-server is a fake DataSet addEvents API for load tests. It is the Go
// port of dummy-server from scalyr/opentelemetry-exporter-dataset, and shares
// its handler with the library's benchmarks. See README.md for the endpoints.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/scalyr/dataset-go/internal/dummyserver"
)

// defaultAddr is loopback: /params changes the answers without any
// authentication.
const defaultAddr = "127.0.0.1:8000"

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stderr, nil); err != nil {
		if !errors.Is(err, flag.ErrHelp) {
			fmt.Fprintln(os.Stderr, "dummy-server:", err)
		}
		os.Exit(2)
	}
}

// run serves until ctx is done. If ready is not nil, it receives the address
// once the server listens.
func run(ctx context.Context, args []string, stderr io.Writer, ready chan<- string) error {
	fs := flag.NewFlagSet("dummy-server", flag.ContinueOnError)
	fs.SetOutput(stderr)
	addr := fs.String("addr", defaultAddr, "address to listen on (use :8000 for all interfaces)")
	status := fs.Int("status", 0, "HTTP status for addEvents (0..201: 200 with success; above 201: an error response with that code)")
	delay := fs.Duration("delay", 0, "delay before every addEvents response")
	retryAfter := fs.Duration("retry-after", 0, "Retry-After header to send (rounded up to whole seconds)")
	decode := fs.Bool("decode", true, "gunzip and parse requests to count events (false: only drain the body)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments: %v", fs.Args())
	}
	if !dummyserver.ValidHTTPStatus(*status) || *delay < 0 || *retryAfter < 0 {
		return errors.New("-status must be 0 or 100..999, -delay and -retry-after must not be negative")
	}

	server := dummyserver.New(
		dummyserver.WithHTTPStatus(*status),
		dummyserver.WithDelay(*delay),
		dummyserver.WithRetryAfter(*retryAfter),
		dummyserver.WithDecode(*decode),
	)
	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		return err
	}
	logger := log.New(stderr, "dummy-server: ", log.LstdFlags)
	srv := &http.Server{Handler: server.Handler(), ReadHeaderTimeout: 10 * time.Second}

	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(ln) }()
	logger.Printf("listening on %s", ln.Addr())
	if ready != nil {
		ready <- ln.Addr().String()
	}

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		_ = srv.Close()
		return fmt.Errorf("shutdown: %w", err)
	}
	logger.Printf("stopped; stats: %+v", server.Stats())
	return nil
}
