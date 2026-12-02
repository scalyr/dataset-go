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
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
)

func runOK(t *testing.T, args ...string) string {
	t.Helper()
	var out, errOut bytes.Buffer
	require.NoError(t, run(args, &out, &errOut), "stderr: %s", errOut.String())
	return out.String()
}

func TestTextFormatDefaults(t *testing.T) {
	out := runOK(t)
	lines := strings.Split(strings.TrimSuffix(out, "\n"), "\n")
	assert.Len(t, lines, 100)
	assert.Equal(t, out, runOK(t), "same flags, same output")
}

func TestPythonCompatibleFlags(t *testing.T) {
	out := runOK(t, "--lines", "3", "--line-length-mu", "10", "--line-length-sigma", "0", "--seed", "1")
	for _, l := range strings.Split(strings.TrimSuffix(out, "\n"), "\n") {
		assert.Regexp(t, `^10 .{10}$`, l)
	}
	assert.NotEqual(t, out, runOK(t, "--lines", "3", "--line-length-mu", "10", "--line-length-sigma", "0", "--seed", "2"))
}

// Conformance: every json line decodes into an EventBundle.
func TestJSONFormat(t *testing.T) {
	out := runOK(t, "-format", "json", "-lines", "5", "-attrs", "2", "-attr-len", "7", "-keys", "2")
	lines := strings.Split(strings.TrimSuffix(out, "\n"), "\n")
	require.Len(t, lines, 5)
	for i, l := range lines {
		var b add_events.EventBundle
		require.NoError(t, json.Unmarshal([]byte(l), &b))
		require.NotNil(t, b.Event)
		assert.Len(t, b.Event.Attrs["attr_1"], 7)
		assert.Equal(t, []string{"key-0", "key-1"}[i%2], b.Event.Attrs["key"])
	}
}

func TestZeroLines(t *testing.T) {
	assert.Empty(t, runOK(t, "-lines", "0"))
	assert.Empty(t, runOK(t, "-lines", "0", "-format", "json"))
}

func TestInvalidInput(t *testing.T) {
	for name, args := range map[string][]string{
		"negative lines":  {"-lines", "-1"},
		"negative sigma":  {"-line-length-sigma", "-1"},
		"unknown format":  {"-format", "xml"},
		"unknown flag":    {"-nope"},
		"positional args": {"extra"},
		"not a number":    {"-lines", "many"},
	} {
		t.Run(name, func(t *testing.T) {
			var out, errOut bytes.Buffer
			assert.Error(t, run(args, &out, &errOut))
			assert.Empty(t, out.String())
		})
	}
}
