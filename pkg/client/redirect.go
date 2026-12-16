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
	"errors"
	"fmt"
	"net/http"
)

// maxRedirects is the length of a chain of requests net/http allows by
// default: the original request and 9 redirects.
const maxRedirects = 10

// errHTTPSDowngrade is returned for a redirect from https to http.
var errHTTPSDowngrade = errors.New("refusing redirect from https to http")

// refuseHTTPSDowngrade is the CheckRedirect that NewClient installs on a
// client that has none. It follows redirects like net/http does (a chain of
// up to maxRedirects requests) except one from https to http, on any host.
//
// net/http strips Authorization only when a redirect leaves the host name,
// and compares neither scheme nor port, so https://app.example.com/ to
// http://app.example.com/ would send the token in clear text, and a 307/308
// would replay the body as well. Redirects that stay on https, and those
// from http, are followed.
func refuseHTTPSDowngrade(req *http.Request, via []*http.Request) error {
	if len(via) >= maxRedirects {
		return fmt.Errorf("stopped after %d redirects", maxRedirects)
	}
	if len(via) > 0 && via[len(via)-1].URL.Scheme == "https" && req.URL.Scheme == "http" {
		return errHTTPSDowngrade
	}
	return nil
}

// withRedirectPolicy returns client as it is when it has its own
// CheckRedirect, and otherwise a copy of it with refuseHTTPSDowngrade. The
// copy shares the Transport, Jar and Timeout values, and the client of the
// caller is left unchanged: it may be shared with the rest of the process.
func withRedirectPolicy(client *http.Client) *http.Client {
	if client.CheckRedirect != nil {
		return client
	}
	c := *client
	c.CheckRedirect = refuseHTTPSDowngrade
	return &c
}
