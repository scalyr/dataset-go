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
	"strconv"
	"testing"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
)

// BenchmarkExtractKeyAndUpdateInfo measures computing the session key of one
// event for a group_by of the given length.
func BenchmarkExtractKeyAndUpdateInfo(b *testing.B) {
	for _, n := range []int{3, 32} {
		b.Run("groupBy="+strconv.Itoa(n), func(b *testing.B) {
			groupBy := make([]string, n)
			values := make(map[string]interface{}, n)
			for i := range groupBy {
				groupBy[i] = "resource.attributes.key_" + strconv.Itoa(i)
				values[groupBy[i]] = "value-" + strconv.Itoa(i)
			}
			attrs := add_events.EventAttrs{"message": "hello"}
			bundle := &add_events.EventBundle{Event: &add_events.Event{Attrs: attrs}}
			b.ReportAllocs()
			for b.Loop() {
				// extractKeyAndUpdateInfo moves the group_by attributes out
				// of the event; put them back so every iteration does the
				// same work. The re-insert is part of the measurement.
				for k, v := range values {
					attrs[k] = v
				}
				info := make(add_events.SessionInfo, n)
				_ = extractKeyAndUpdateInfo(bundle, groupBy, "", info)
			}
		})
	}
}
