package request

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"github.com/scalyr/dataset-go/pkg/config"
)

func (ap *AuthParams) setToken(token string) {
	ap.Token = token
}

type AuthParams struct {
	// Token must stay empty in requests this library sends: the API key goes
	// in the Authorization header, because a 307/308 redirect replays the body
	// to another host and net/http strips only the header (DPDV-20057).
	Token   string `json:"token,omitempty"`
	Message string `json:"message,omitempty"`
}

type TokenSetter interface {
	setToken(token string)
}

// ApiRequest represents a generic DataSet REST API request, with all its properties
type ApiRequest struct {
	httpMethod    string
	userAgent     string
	payload       []byte
	request       interface{}
	uri           string
	apiKey        string
	supportedKeys []string
	err           error
	// ctx is the context of the request HttpRequest builds; nil means
	// context.Background
	ctx context.Context
}

func NewApiRequest(requestType string, uri string) *ApiRequest {
	return &ApiRequest{httpMethod: requestType, uri: uri}
}

func (r *ApiRequest) WithWriteLog(tokens config.DataSetTokens) *ApiRequest {
	if r.apiKey != "" {
		return r
	}

	if tokens.WriteLog != "" {
		r.apiKey = tokens.WriteLog
	} else {
		r.supportedKeys = append(r.supportedKeys, "WriteLog")
	}
	return r
}

func (r *ApiRequest) WithReadLog(tokens config.DataSetTokens) *ApiRequest {
	if r.apiKey != "" {
		return r
	}

	if tokens.ReadLog != "" {
		r.apiKey = tokens.ReadLog
	} else {
		r.supportedKeys = append(r.supportedKeys, "ReadLog")
	}
	return r
}

func (r *ApiRequest) WithReadConfig(tokens config.DataSetTokens) *ApiRequest {
	if r.apiKey != "" {
		return r
	}

	if tokens.ReadConfig != "" {
		r.apiKey = tokens.ReadConfig
	} else {
		r.supportedKeys = append(r.supportedKeys, "ReadConfig")
	}
	return r
}

func (r *ApiRequest) WithWriteConfig(tokens config.DataSetTokens) *ApiRequest {
	if r.apiKey != "" {
		return r
	}

	if tokens.WriteConfig != "" {
		r.apiKey = tokens.WriteConfig
	} else {
		r.supportedKeys = append(r.supportedKeys, "WriteConfig")
	}
	return r
}

func (r *ApiRequest) jsonRequest(request TokenSetter) *ApiRequest {
	payload, err := json.Marshal(request)
	r.request = request
	if err != nil {
		r.err = err
		return r
	}
	r.payload = payload
	return r
}

func (r *ApiRequest) WithPayload(payload []byte) *ApiRequest {
	r.payload = payload
	return r
}

func (r *ApiRequest) WithUserAgent(userAgent string) *ApiRequest {
	r.userAgent = userAgent
	return r
}

// WithContext sets the context of the request, so that cancelling ctx aborts
// it. Without it the request uses context.Background. A nil ctx makes
// HttpRequest fail.
func (r *ApiRequest) WithContext(ctx context.Context) *ApiRequest {
	if ctx == nil {
		r.err = errors.New("request context must not be nil")
		return r
	}
	r.ctx = ctx
	return r
}

func (r *ApiRequest) emptyRequest() *ApiRequest {
	return r.jsonRequest(TokenSetter(&AuthParams{}))
}

func (r *ApiRequest) HttpRequest() (*http.Request, error) {
	if r.err != nil {
		return nil, r.err
	}

	if len(r.payload) == 0 {
		r.emptyRequest()
	}

	if r.apiKey == "" && len(r.supportedKeys) > 0 {
		return nil, fmt.Errorf("no API Key Found - Supported Tokens for %v are %v", r.uri, r.supportedKeys)
	}

	var err error
	var buf bytes.Buffer
	g := gzip.NewWriter(&buf)
	if _, err = g.Write(r.payload); err != nil {
		r.err = fmt.Errorf("cannot compress payload: %w", err)
		return nil, r.err
	}
	if err = g.Close(); err != nil {
		r.err = fmt.Errorf("cannot finish compression: %w", err)
		return nil, r.err
	}

	ctx := r.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	req, err := http.NewRequestWithContext(ctx, r.httpMethod, r.uri, &buf)
	if err != nil {
		r.err = fmt.Errorf("failed to create NewApiRequest: %w", err)
		return nil, r.err
	}
	req.Header.Add("Content-Type", "application/json")
	req.Header.Add("Content-Encoding", "gzip")
	req.Header.Add("User-Agent", r.userAgent)
	// The token goes in the header, never in the body: a 307/308 redirect
	// replays the body to wherever Location points, while net/http strips
	// Authorization when a redirect leaves the host name. It does not when the
	// scheme or port changes, which the redirect policy of client.NewClient
	// covers for https to http.
	if r.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+r.apiKey)
	}

	return req, nil
}
