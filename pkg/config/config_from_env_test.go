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

package config

import (
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/scalyr/dataset-go/pkg/buffer_config"
	"github.com/scalyr/dataset-go/pkg/server_host_config"
)

// envVars are every variable FromEnv reads, with the field it sets.
var envVars = map[string]func(*DataSetConfig) string{
	"SCALYR_SERVER":            func(c *DataSetConfig) string { return c.Endpoint },
	"SCALYR_WRITELOG_TOKEN":    func(c *DataSetConfig) string { return c.Tokens.WriteLog },
	"SCALYR_READLOG_TOKEN":     func(c *DataSetConfig) string { return c.Tokens.ReadLog },
	"SCALYR_WRITECONFIG_TOKEN": func(c *DataSetConfig) string { return c.Tokens.WriteConfig },
	"SCALYR_READCONFIG_TOKEN":  func(c *DataSetConfig) string { return c.Tokens.ReadConfig },
}

// unsetEnv removes every variable FromEnv reads for the duration of the test,
// so a value in the developer's or CI's environment cannot leak in.
func unsetEnv(t *testing.T) {
	t.Helper()
	for k := range envVars {
		t.Setenv(k, "") // restores the original value after the test
		require.NoError(t, os.Unsetenv(k))
	}
}

// customBufferSettings differs from the defaults in every field FromEnv could
// reset, and is valid.
func customBufferSettings(t *testing.T) buffer_config.DataSetBufferSettings {
	t.Helper()
	def := buffer_config.NewDefaultDataSetBufferSettings()
	b, err := def.WithOptions(
		buffer_config.WithMaxLifetime(2*time.Second),
		buffer_config.WithPurgeOlderThan(time.Minute),
		buffer_config.WithGroupBy([]string{"container"}),
		buffer_config.WithRetryInitialInterval(time.Second),
		buffer_config.WithRetryMaxInterval(10*time.Second),
		buffer_config.WithRetryMaxElapsedTime(time.Minute),
		buffer_config.WithRetryShutdownTimeout(20*time.Second),
		buffer_config.WithMaxParallelOutgoing(7),
		buffer_config.WithMaxSessions(123),
	)
	require.NoError(t, err)
	require.NoError(t, b.Validate())
	require.NotEqual(t, def, *b)
	return *b
}

var customServerHost = server_host_config.DataSetServerHostSettings{
	UseHostName: false,
	ServerHost:  "custom-host",
}

func TestFromEnvEachVariable(t *testing.T) {
	for name, get := range envVars {
		t.Run(name, func(t *testing.T) {
			t.Run("set", func(t *testing.T) {
				unsetEnv(t)
				t.Setenv(name, "https://from-env")
				cfg, err := New(FromEnv())
				require.NoError(t, err)
				assert.Equal(t, "https://from-env", get(cfg))
			})
			t.Run("unset", func(t *testing.T) {
				unsetEnv(t)
				cfg, err := New(FromEnv())
				require.NoError(t, err)
				assert.Empty(t, get(cfg))
			})
			t.Run("empty string is treated as unset", func(t *testing.T) {
				unsetEnv(t)
				t.Setenv(name, "")
				cfg, err := New(FromEnv())
				require.NoError(t, err)
				assert.Empty(t, get(cfg))
			})
			t.Run("unicode value is kept verbatim", func(t *testing.T) {
				unsetEnv(t)
				t.Setenv(name, "žluťoučký kůň")
				cfg, err := New(FromEnv())
				require.NoError(t, err)
				assert.Equal(t, "žluťoučký kůň", get(cfg))
			})
			t.Run("option before FromEnv wins", func(t *testing.T) {
				unsetEnv(t)
				t.Setenv(name, "https://from-env")
				cfg, err := New(
					WithEndpoint("https://from-option"),
					WithTokens(DataSetTokens{
						WriteLog:    "https://from-option",
						ReadLog:     "https://from-option",
						WriteConfig: "https://from-option",
						ReadConfig:  "https://from-option",
					}),
					FromEnv(),
				)
				require.NoError(t, err)
				assert.Equal(t, "https://from-option", get(cfg))
			})
			t.Run("empty string keeps option applied before", func(t *testing.T) {
				unsetEnv(t)
				t.Setenv(name, "")
				cfg, err := New(
					WithEndpoint("https://from-option"),
					WithTokens(DataSetTokens{
						WriteLog:    "https://from-option",
						ReadLog:     "https://from-option",
						WriteConfig: "https://from-option",
						ReadConfig:  "https://from-option",
					}),
					FromEnv(),
				)
				require.NoError(t, err)
				assert.Equal(t, "https://from-option", get(cfg))
			})
			t.Run("option after FromEnv wins", func(t *testing.T) {
				unsetEnv(t)
				t.Setenv(name, "https://from-env")
				cfg, err := New(
					FromEnv(),
					WithEndpoint("https://from-option"),
					WithTokens(DataSetTokens{
						WriteLog:    "https://from-option",
						ReadLog:     "https://from-option",
						WriteConfig: "https://from-option",
						ReadConfig:  "https://from-option",
					}),
				)
				require.NoError(t, err)
				assert.Equal(t, "https://from-option", get(cfg))
			})
		})
	}
}

// FromEnv does not validate. An invalid SCALYR_SERVER is reported by Validate,
// which NewClient calls.
func TestFromEnvInvalidServerFailsValidation(t *testing.T) {
	for _, v := range []string{"app.scalyr.com", "ftp://app.scalyr.com", "https://app.scalyr.com?x=1", " "} {
		t.Run(v, func(t *testing.T) {
			unsetEnv(t)
			t.Setenv("SCALYR_SERVER", v)
			cfg, err := New(FromEnv())
			require.NoError(t, err)
			assert.Equal(t, v, cfg.Endpoint)
			assert.ErrorContains(t, cfg.Validate(), "endpoint")
		})
	}
}

func TestFromEnvUnsetServerFailsValidation(t *testing.T) {
	unsetEnv(t)
	cfg, err := New(FromEnv())
	require.NoError(t, err)
	assert.EqualError(t, cfg.Validate(), "endpoint cannot be empty")
}

// With nothing applied before it, FromEnv fills in the defaults, so
// New(FromEnv()) alone stays a valid config.
func TestFromEnvFillsDefaultsWhenNothingApplied(t *testing.T) {
	unsetEnv(t)
	t.Setenv("SCALYR_SERVER", "https://app.scalyr.com")
	cfg, err := New(FromEnv())
	require.NoError(t, err)
	assert.Equal(t, buffer_config.NewDefaultDataSetBufferSettings(), cfg.BufferSettings)
	assert.Equal(t, server_host_config.NewDefaultDataSetServerHostSettings(), cfg.ServerHostSettings)
	assert.Equal(t, DebugModeDefault, cfg.Debug)
	assert.NoError(t, cfg.Validate())
}

func TestFromEnvKeepsOptionsAppliedBefore(t *testing.T) {
	unsetEnv(t)
	for k := range envVars {
		t.Setenv(k, "https://from-env")
	}
	buf := customBufferSettings(t)
	tokens := DataSetTokens{WriteLog: "w", ReadLog: "r", WriteConfig: "wc", ReadConfig: "rc"}

	cfg, err := New(
		WithEndpoint("https://from-option"),
		WithTokens(tokens),
		WithBufferSettings(buf),
		WithServerHostSettings(customServerHost),
		WithDebug(true),
		FromEnv(),
	)
	require.NoError(t, err)
	assert.Equal(t, "https://from-option", cfg.Endpoint)
	assert.Equal(t, tokens, cfg.Tokens)
	assert.Equal(t, buf, cfg.BufferSettings)
	assert.Equal(t, customServerHost, cfg.ServerHostSettings)
	assert.True(t, cfg.Debug)
	// seam: the result is what NewClient accepts
	assert.NoError(t, cfg.Validate())
}

// Only the settings the environment provides come from it; the rest keep the
// options applied before FromEnv.
func TestFromEnvMixesEnvironmentAndOptions(t *testing.T) {
	unsetEnv(t)
	t.Setenv("SCALYR_SERVER", "https://from-env")
	t.Setenv("SCALYR_WRITELOG_TOKEN", "writelog-env")
	buf := customBufferSettings(t)

	cfg, err := New(
		WithBufferSettings(buf),
		WithServerHostSettings(customServerHost),
		WithDebug(true),
		WithTokens(DataSetTokens{ReadLog: "readlog-option"}),
		FromEnv(),
	)
	require.NoError(t, err)
	assert.Equal(t, "https://from-env", cfg.Endpoint)
	assert.Equal(t, DataSetTokens{WriteLog: "writelog-env", ReadLog: "readlog-option"}, cfg.Tokens)
	assert.Equal(t, buf, cfg.BufferSettings)
	assert.Equal(t, customServerHost, cfg.ServerHostSettings)
	assert.True(t, cfg.Debug)
	assert.NoError(t, cfg.Validate())
}

func TestFromEnvOptionsAppliedAfterWin(t *testing.T) {
	unsetEnv(t)
	t.Setenv("SCALYR_SERVER", "https://from-env")
	buf := customBufferSettings(t)

	cfg, err := New(
		FromEnv(),
		WithBufferSettings(buf),
		WithServerHostSettings(customServerHost),
		WithDebug(true),
	)
	require.NoError(t, err)
	assert.Equal(t, "https://from-env", cfg.Endpoint)
	assert.Equal(t, buf, cfg.BufferSettings)
	assert.Equal(t, customServerHost, cfg.ServerHostSettings)
	assert.True(t, cfg.Debug)
	assert.NoError(t, cfg.Validate())
}

func TestFromEnvViaWithOptionsKeepsExistingConfig(t *testing.T) {
	unsetEnv(t)
	t.Setenv("SCALYR_WRITELOG_TOKEN", "writelog-env")
	base := NewDefaultDataSetConfig()
	base.BufferSettings = customBufferSettings(t)
	base.ServerHostSettings = customServerHost
	base.Debug = true

	cfg, err := base.WithOptions(FromEnv())
	require.NoError(t, err)
	assert.Equal(t, "https://app.scalyr.com", cfg.Endpoint)
	assert.Equal(t, "writelog-env", cfg.Tokens.WriteLog)
	assert.Equal(t, base.BufferSettings, cfg.BufferSettings)
	assert.Equal(t, customServerHost, cfg.ServerHostSettings)
	assert.True(t, cfg.Debug)
	assert.NoError(t, cfg.Validate())
}

// Buffer settings that set any field, even only GroupBy, are kept as they
// are: FromEnv does not merge them with the defaults. Validate then reports
// what is missing instead of silently picking defaults.
func TestFromEnvKeepsPartialBufferSettings(t *testing.T) {
	unsetEnv(t)
	t.Setenv("SCALYR_SERVER", "https://app.scalyr.com")
	partial := buffer_config.DataSetBufferSettings{GroupBy: []string{"a"}}

	cfg, err := New(WithBufferSettings(partial), FromEnv())
	require.NoError(t, err)
	assert.Equal(t, partial, cfg.BufferSettings)
	assert.ErrorContains(t, cfg.Validate(), "buffer settings are invalid")
}

// Zero settings are the same as not applying the option at all, whatever
// GroupBy's nil-ness: both get the defaults.
func TestFromEnvTreatsZeroSettingsAsUnset(t *testing.T) {
	for name, groupBy := range map[string][]string{"nil group by": nil, "empty group by": {}} {
		t.Run(name, func(t *testing.T) {
			unsetEnv(t)
			t.Setenv("SCALYR_SERVER", "https://app.scalyr.com")
			cfg, err := New(
				WithBufferSettings(buffer_config.DataSetBufferSettings{GroupBy: groupBy}),
				WithServerHostSettings(server_host_config.DataSetServerHostSettings{}),
				FromEnv(),
			)
			require.NoError(t, err)
			assert.Equal(t, buffer_config.NewDefaultDataSetBufferSettings(), cfg.BufferSettings)
			assert.Equal(t, server_host_config.NewDefaultDataSetServerHostSettings(), cfg.ServerHostSettings)
			assert.NoError(t, cfg.Validate())
		})
	}
}

func TestValidateReportsInvalidServerHostSettings(t *testing.T) {
	cfg := NewDefaultDataSetConfig()
	cfg.ServerHostSettings = server_host_config.DataSetServerHostSettings{UseHostName: false, ServerHost: ""}
	assert.EqualError(
		t,
		cfg.Validate(),
		"server host settings are invalid: when UseHostName is False, then ServerHost has to be set",
	)
}
