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

// logs-generator writes deterministic synthetic logs to stdout. It is the Go
// port of logs-generator from scalyr/opentelemetry-exporter-dataset, and
// shares its generator with the library's benchmarks.
package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/scalyr/dataset-go/internal/eventgen"
)

func main() {
	if err := run(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		if !errors.Is(err, flag.ErrHelp) {
			fmt.Fprintln(os.Stderr, "logs-generator:", err)
		}
		os.Exit(2)
	}
}

func run(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("logs-generator", flag.ContinueOnError)
	fs.SetOutput(stderr)
	cfg := eventgen.Config{}
	// The first four flags match the Python generator.
	fs.IntVar(&cfg.Count, "lines", 100, "number of lines (events) to generate")
	fs.Float64Var(&cfg.MsgLenMu, "line-length-mu", 100, "mean message length in bytes")
	fs.Float64Var(&cfg.MsgLenSigma, "line-length-sigma", 10, "standard deviation of the message length")
	fs.Uint64Var(&cfg.Seed, "seed", 42, "random seed; the same flags always give the same output")
	fs.IntVar(&cfg.Attrs, "attrs", 0, "json format: extra attributes per event")
	fs.IntVar(&cfg.AttrLen, "attr-len", 20, "json format: length of each extra attribute value")
	fs.IntVar(&cfg.Keys, "keys", 0, "json format: number of distinct values of the 'key' attribute (0: no key attribute)")
	format := fs.String("format", "text", "output format: text (\"<len> <message>\" lines) or json (one event bundle per line)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments: %v", fs.Args())
	}
	if cfg.Keys > 0 {
		cfg.KeyAttr = "key"
	}

	switch *format {
	case "text":
		return eventgen.Lines(cfg, stdout)
	case "json":
		bundles, err := eventgen.Bundles(cfg)
		if err != nil {
			return err
		}
		w := bufio.NewWriter(stdout)
		enc := json.NewEncoder(w)
		for _, b := range bundles {
			if err := enc.Encode(b); err != nil {
				return fmt.Errorf("write event: %w", err)
			}
		}
		return w.Flush()
	default:
		return fmt.Errorf("unknown -format %q, want text or json", *format)
	}
}
