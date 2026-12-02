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

package request_test

import (
	"net/http"
	"testing"

	"github.com/scalyr/dataset-go/internal/eventgen"
	"github.com/scalyr/dataset-go/pkg/api/request"
	"github.com/scalyr/dataset-go/pkg/buffer"
	"github.com/scalyr/dataset-go/pkg/config"
)

// benchPayload returns the payload of a buffer holding count events of the
// given shape, or filled to the send size if count is 0.
func benchPayload(b *testing.B, cfg eventgen.Config, count int) []byte {
	b.Helper()
	cfg.Count = 4096
	bundles, err := eventgen.Bundles(cfg)
	if err != nil {
		b.Fatal(err)
	}
	buf, err := buffer.NewBuffer("session", "token", nil)
	if err != nil {
		b.Fatal(err)
	}
	for i := 0; count == 0 && !buf.ShouldSendSize() || i < count; i++ {
		if _, err := buf.AddBundle(bundles[i%len(bundles)]); err != nil {
			b.Fatal(err)
		}
	}
	payload, err := buf.Payload()
	if err != nil {
		b.Fatal(err)
	}
	return payload
}

// BenchmarkHttpRequest measures building the addEvents request, which gzips
// the payload.
func BenchmarkHttpRequest(b *testing.B) {
	for _, tc := range []struct {
		name  string
		cfg   eventgen.Config
		count int
	}{
		{"small", eventgen.Small, 100},
		{"full", eventgen.Typical, 0},
	} {
		b.Run(tc.name, func(b *testing.B) {
			payload := benchPayload(b, tc.cfg, tc.count)
			tokens := config.DataSetTokens{WriteLog: "token"}
			b.SetBytes(int64(len(payload)))
			b.ReportAllocs()
			for b.Loop() {
				_, err := request.NewApiRequest(http.MethodPost, "http://localhost/api/addEvents").
					WithWriteLog(tokens).
					WithPayload(payload).
					WithUserAgent("bench").
					HttpRequest()
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
