/*
 * Copyright 2023 SentinelOne, Inc.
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
	"fmt"
	"net/url"
	"reflect"

	"github.com/scalyr/dataset-go/pkg/server_host_config"

	osUtil "github.com/scalyr/dataset-go/internal/pkg/os/util"
	"github.com/scalyr/dataset-go/pkg/buffer_config"
)

const DebugModeDefault = false

// DataSetTokens wrap DataSet access tokens
type DataSetTokens struct {
	WriteLog    string
	ReadLog     string
	WriteConfig string
	ReadConfig  string
}

func (tokens DataSetTokens) String() string {
	return fmt.Sprintf(
		"WriteLog: %t, ReadLog: %t, WriteConfig: %t, ReadConfig: %t",
		tokens.WriteLog != "",
		tokens.ReadLog != "",
		tokens.WriteConfig != "",
		tokens.ReadConfig != "",
	)
}

// DataSetConfig wraps DataSet endpoint configuration (host, tokens, etc.)
type DataSetConfig struct {
	Endpoint           string
	Tokens             DataSetTokens
	BufferSettings     buffer_config.DataSetBufferSettings
	ServerHostSettings server_host_config.DataSetServerHostSettings
	Debug              bool
}

func NewDefaultDataSetConfig() DataSetConfig {
	return DataSetConfig{
		Endpoint:           "https://app.scalyr.com",
		Tokens:             DataSetTokens{},
		BufferSettings:     buffer_config.NewDefaultDataSetBufferSettings(),
		ServerHostSettings: server_host_config.NewDefaultDataSetServerHostSettings(),
		Debug:              DebugModeDefault,
	}
}

type DataSetConfigOption func(*DataSetConfig) error

func WithEndpoint(endpoint string) DataSetConfigOption {
	return func(c *DataSetConfig) error {
		c.Endpoint = endpoint
		return nil
	}
}

func WithTokens(tokens DataSetTokens) DataSetConfigOption {
	return func(c *DataSetConfig) error {
		c.Tokens = tokens
		return nil
	}
}

func WithBufferSettings(bufferSettings buffer_config.DataSetBufferSettings) DataSetConfigOption {
	return func(c *DataSetConfig) error {
		c.BufferSettings = bufferSettings
		return nil
	}
}

func WithServerHostSettings(serverHostSettings server_host_config.DataSetServerHostSettings) DataSetConfigOption {
	return func(c *DataSetConfig) error {
		c.ServerHostSettings = serverHostSettings
		return nil
	}
}

func WithDebug(debug bool) DataSetConfigOption {
	return func(c *DataSetConfig) error {
		c.Debug = debug
		return nil
	}
}

// FromEnv reads the endpoint (SCALYR_SERVER) and the tokens
// (SCALYR_WRITELOG_TOKEN, SCALYR_READLOG_TOKEN, SCALYR_WRITECONFIG_TOKEN,
// SCALYR_READCONFIG_TOKEN) from the environment. A variable that is unset or
// empty changes nothing, and a value already set by an earlier option wins over
// the environment. Buffer and server host settings that no earlier option set
// get their defaults; settings that were set are kept as they are.
func FromEnv() DataSetConfigOption {
	return func(c *DataSetConfig) error {
		if c.Tokens.WriteLog == "" {
			c.Tokens.WriteLog = osUtil.GetEnvVariableOrDefault("SCALYR_WRITELOG_TOKEN", "")
		}
		if c.Tokens.ReadLog == "" {
			c.Tokens.ReadLog = osUtil.GetEnvVariableOrDefault("SCALYR_READLOG_TOKEN", "")
		}
		if c.Tokens.ReadConfig == "" {
			c.Tokens.ReadConfig = osUtil.GetEnvVariableOrDefault("SCALYR_READCONFIG_TOKEN", "")
		}
		if c.Tokens.WriteConfig == "" {
			c.Tokens.WriteConfig = osUtil.GetEnvVariableOrDefault("SCALYR_WRITECONFIG_TOKEN", "")
		}
		if c.Endpoint == "" {
			c.Endpoint = osUtil.GetEnvVariableOrDefault("SCALYR_SERVER", "")
		}
		// The environment has no variables for these. Fill in the defaults only
		// when no option has set them, so New(FromEnv()) stays valid and
		// New(WithBufferSettings(x), FromEnv()) keeps x. Debug's default is
		// false, its zero value, so it needs nothing.
		if bufferSettingsUnset(c.BufferSettings) {
			c.BufferSettings = buffer_config.NewDefaultDataSetBufferSettings()
		}
		if c.ServerHostSettings == (server_host_config.DataSetServerHostSettings{}) {
			c.ServerHostSettings = server_host_config.NewDefaultDataSetServerHostSettings()
		}
		return nil
	}
}

// bufferSettingsUnset reports whether every field is zero. An empty GroupBy
// counts as unset whether it is nil or not.
func bufferSettingsUnset(b buffer_config.DataSetBufferSettings) bool {
	if len(b.GroupBy) != 0 {
		return false
	}
	b.GroupBy = nil
	return reflect.ValueOf(b).IsZero()
}

func New(opts ...DataSetConfigOption) (*DataSetConfig, error) {
	cfg := &DataSetConfig{}
	for _, opt := range opts {
		if err := opt(cfg); err != nil {
			return nil, err
		}
	}
	return cfg, nil
}

func (cfg *DataSetConfig) WithOptions(opts ...DataSetConfigOption) (*DataSetConfig, error) {
	newCfg := *cfg
	for _, opt := range opts {
		if err := opt(&newCfg); err != nil {
			return &newCfg, err
		}
	}
	return &newCfg, nil
}

func (cfg *DataSetConfig) String() string {
	return fmt.Sprintf(
		"Endpoint: %s, Tokens: (%s), BufferSettings: (%s), ServerHostSettings: (%s), Debug: (%t)",
		cfg.Endpoint,
		cfg.Tokens.String(),
		cfg.BufferSettings.String(),
		cfg.ServerHostSettings.String(),
		cfg.Debug,
	)
}

func (cfg *DataSetConfig) Validate() error {
	if cfg.Endpoint == "" {
		return fmt.Errorf("endpoint cannot be empty")
	}
	// net/http fails such an endpoint on every send, with an error the client
	// retries, so it would reject all events instead of failing here.
	u, err := url.Parse(cfg.Endpoint)
	if err != nil {
		return fmt.Errorf("endpoint is not a valid URL: %w", err)
	}
	// url.Parse lowercases the scheme.
	if (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
		return fmt.Errorf("endpoint %q must be an http or https URL with a host", cfg.Endpoint)
	}
	// NewClient appends "/api/addEvents" to the endpoint string, so a query or
	// fragment would swallow that path and every request would go to the wrong URL.
	if u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return fmt.Errorf("endpoint %q must not have a query or a fragment", cfg.Endpoint)
	}
	bufferErr := cfg.BufferSettings.Validate()
	if bufferErr != nil {
		return fmt.Errorf("buffer settings are invalid: %w", bufferErr)
	}
	serverHostErr := cfg.ServerHostSettings.Validate()
	if serverHostErr != nil {
		return fmt.Errorf("server host settings are invalid: %w", serverHostErr)
	}
	return nil
}
