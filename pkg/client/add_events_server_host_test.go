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
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
)

// serverHost and __origServerHost are ordinary attributes, so a caller can set
// them to any type. A value that is not a string must not panic; the event
// falls back to the next source, as if the attribute were missing.
func TestNewEventWithMetaIgnoresNonStringServerHostAttributes(t *testing.T) {
	nonStrings := map[string]interface{}{
		"nil":    nil,
		"int":    42,
		"float":  1.5,
		"bool":   true,
		"map":    map[string]interface{}{"a": "b"},
		"slice":  []interface{}{"a"},
		"[]byte": []byte("host"),
	}
	for name, value := range nonStrings {
		t.Run(name, func(t *testing.T) {
			cases := []struct {
				name     string
				attrs    map[string]interface{}
				expected string
			}{
				{
					name:     "serverHost",
					attrs:    map[string]interface{}{add_events.AttrServerHost: value},
					expected: "default",
				},
				{
					name:     "__origServerHost",
					attrs:    map[string]interface{}{add_events.AttrOrigServerHost: value},
					expected: "default",
				},
				{
					name: "non-string serverHost, string __origServerHost",
					attrs: map[string]interface{}{
						add_events.AttrServerHost:     value,
						add_events.AttrOrigServerHost: "orig",
					},
					expected: "orig",
				},
				{
					name: "string serverHost, non-string __origServerHost",
					attrs: map[string]interface{}{
						add_events.AttrServerHost:     "attr",
						add_events.AttrOrigServerHost: value,
					},
					expected: "attr",
				},
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					bundle := &add_events.EventBundle{Event: &add_events.Event{Attrs: tc.attrs}}

					eWM := NewEventWithMeta(bundle, []string{add_events.AttrServerHost}, "default", false)

					assert.Equal(t, tc.expected, eWM.SessionInfo[add_events.AttrServerHost])
					assert.NotContains(t, bundle.Event.Attrs, add_events.AttrServerHost)
					assert.NotContains(t, bundle.Event.Attrs, add_events.AttrOrigServerHost)
				})
			}
		})
	}
}

// An empty string is still a string: it is used as is, with no fallback.
func TestNewEventWithMetaKeepsEmptyServerHostAttribute(t *testing.T) {
	for name, attrs := range map[string]map[string]interface{}{
		"serverHost":                    {add_events.AttrServerHost: ""},
		"serverHost and origServerHost": {add_events.AttrServerHost: "", add_events.AttrOrigServerHost: "orig"},
		"origServerHost":                {add_events.AttrOrigServerHost: ""},
	} {
		t.Run(name, func(t *testing.T) {
			bundle := &add_events.EventBundle{Event: &add_events.Event{Attrs: attrs}}

			eWM := NewEventWithMeta(bundle, []string{add_events.AttrServerHost}, "default", false)

			assert.Equal(t, "", eWM.SessionInfo[add_events.AttrServerHost])
		})
	}
}

// Event.ServerHost still wins over any attribute, valid or not.
func TestNewEventWithMetaPrefersEventServerHost(t *testing.T) {
	bundle := &add_events.EventBundle{Event: &add_events.Event{
		ServerHost: "event",
		Attrs: map[string]interface{}{
			add_events.AttrServerHost:     42,
			add_events.AttrOrigServerHost: "orig",
		},
	}}

	eWM := NewEventWithMeta(bundle, []string{add_events.AttrServerHost}, "default", false)

	assert.Equal(t, "event", eWM.SessionInfo[add_events.AttrServerHost])
}
