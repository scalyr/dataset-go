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

package session_manager

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func TestBasicFlow(t *testing.T) {
	// GIVEN
	seenKeys := make(map[string]int64)
	seenMutex := &sync.Mutex{}

	callback := func(key string, bundlesChannel <-chan interface{}) {
		for {
			msg, ok := <-bundlesChannel
			if !ok {
				return
			}
			seenMutex.Lock()
			seenKeys[fmt.Sprintf("%s-%s", key, msg)] = 1
			seenMutex.Unlock()
		}
		// do nothing
	}
	logger := zap.NewNop()
	manager := New(logger, callback)

	// WHEN
	manager.Sub("aaa")
	manager.Pub("aaa", "val-1")
	manager.Pub("aaa", "val-2")
	manager.Sub("bbb")
	manager.Pub("bbb", "val-1")
	manager.Pub("bbb", "val-2")
	manager.Unsub("aaa")
	manager.Unsub("bbb")

	// THEN
	time.Sleep(time.Second)
	seenMutex.Lock()
	assert.Equal(t, map[string]int64{"aaa-val-1": 1, "aaa-val-2": 1, "bbb-val-1": 1, "bbb-val-2": 1}, seenKeys)
	seenMutex.Unlock()
}

// A Pub whose session was unsubscribed after the caller's Sub (a purge in
// between) opens the session again instead of dropping the value.
func TestPubAfterUnsubReopensSession(t *testing.T) {
	seen := make(chan string, 10)
	callback := func(key string, ch <-chan interface{}) {
		for msg := range ch {
			seen <- fmt.Sprintf("%s-%s", key, msg)
		}
	}
	manager := New(zap.NewNop(), callback)

	manager.Sub("aaa")
	manager.Unsub("aaa")
	manager.Pub("aaa", "val-1")
	manager.Pub("never-subscribed", "val-2")

	// A bounded wait, so a dropped Pub fails with a message instead of
	// hanging until the go test timeout.
	recv := func() string {
		select {
		case s := <-seen:
			return s
		case <-time.After(5 * time.Second):
			require.FailNow(t, "a Pub after Unsub was not delivered: the session was not reopened")
			return ""
		}
	}
	got := []string{recv(), recv()}
	assert.ElementsMatch(t, []string{"aaa-val-1", "never-subscribed-val-2"}, got)
}

func TestMaxSessionsRejectsNewSessionsOnly(t *testing.T) {
	seen := make(chan string, 10)
	callback := func(key string, ch <-chan interface{}) {
		for msg := range ch {
			seen <- fmt.Sprintf("%s-%s", key, msg)
		}
	}
	var (
		mu       sync.Mutex
		rejected []string
	)
	manager := New(zap.NewNop(), callback, WithMaxSessions(2, func(key string, value interface{}) {
		mu.Lock()
		defer mu.Unlock()
		rejected = append(rejected, fmt.Sprintf("%s-%s", key, value))
	}))

	manager.Sub("aaa")
	manager.Pub("aaa", "val-1")
	manager.Sub("bbb")
	manager.Pub("bbb", "val-1")
	// a third session is over the limit
	manager.Sub("ccc")
	manager.Pub("ccc", "val-1")
	manager.Pub("ddd", "val-1")
	// existing sessions keep working at the limit
	manager.Pub("aaa", "val-2")
	// closing one frees a slot
	manager.Unsub("bbb")
	manager.Sub("ccc")
	manager.Pub("ccc", "val-2")

	got := []string{<-seen, <-seen, <-seen, <-seen}
	assert.ElementsMatch(t, []string{"aaa-val-1", "bbb-val-1", "aaa-val-2", "ccc-val-2"}, got)
	// Pub is synchronous with the manager goroutine, and the callback runs on
	// it, so both rejections happened before the last Pub returned
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []string{"ccc-val-1", "ddd-val-1"}, rejected)
}

func TestMaxSessionsZeroMeansNoLimit(t *testing.T) {
	seen := make(chan string, 10)
	callback := func(key string, ch <-chan interface{}) {
		for msg := range ch {
			seen <- fmt.Sprintf("%s-%s", key, msg)
		}
	}
	manager := New(zap.NewNop(), callback, WithMaxSessions(0, func(string, interface{}) {
		t.Error("nothing may be rejected without a limit")
	}))
	for _, key := range []string{"a", "b", "c"} {
		manager.Pub(key, "v")
	}
	assert.ElementsMatch(t, []string{"a-v", "b-v", "c-v"}, []string{<-seen, <-seen, <-seen})
}
