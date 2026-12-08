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
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// stopOnCleanup stops the manager and waits for its sessions when the test
// ends, so no goroutine outlives the test.
func stopOnCleanup(t *testing.T, manager *SessionManager) {
	t.Helper()
	t.Cleanup(func() {
		manager.Close()
		manager.Wait()
	})
}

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
	stopOnCleanup(t, manager)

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
	stopOnCleanup(t, manager)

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
	stopOnCleanup(t, manager)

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
	stopOnCleanup(t, manager)
	for _, key := range []string{"a", "b", "c"} {
		manager.Pub(key, "v")
	}
	assert.ElementsMatch(t, []string{"a-v", "b-v", "c-v"}, []string{<-seen, <-seen, <-seen})
}

// Close ends every session, so their callbacks return, and stops the manager.
// Nothing called after Close may block, and every value is either delivered or
// reported as dropped, exactly once.
func TestCloseEndsSessionsAndRejectsLaterPubs(t *testing.T) {
	var (
		mu        sync.Mutex
		ended     []string
		delivered []string
		dropped   []string
	)
	callback := func(key string, ch <-chan interface{}) {
		for msg := range ch {
			mu.Lock()
			delivered = append(delivered, fmt.Sprintf("%s-%s", key, msg))
			mu.Unlock()
		}
		mu.Lock()
		defer mu.Unlock()
		ended = append(ended, key)
	}
	manager := New(zap.NewNop(), callback, WithOnClosed(func(key string, value interface{}) {
		mu.Lock()
		defer mu.Unlock()
		dropped = append(dropped, fmt.Sprintf("%s-%s", key, value))
	}))
	manager.Pub("aaa", "val-1")
	manager.Pub("bbb", "val-1")

	finished := make(chan struct{})
	go func() {
		defer close(finished)
		manager.Close()
		manager.Wait()
		// after Close, none of these may block
		manager.Sub("ccc")
		manager.Pub("ccc", "val-2")
		manager.Unsub("aaa")
		manager.Close()
	}()
	select {
	case <-finished:
	case <-time.After(10 * time.Second):
		t.Fatal("the session manager blocked after Close")
	}

	mu.Lock()
	defer mu.Unlock()
	assert.ElementsMatch(t, []string{"aaa", "bbb"}, ended)
	// a value the manager was still handing over when Close came is dropped
	assert.ElementsMatch(t, []string{"aaa-val-1", "bbb-val-1", "ccc-val-2"}, append(delivered, dropped...))
	assert.Contains(t, dropped, "ccc-val-2")
}

// Without WithOnClosed, a Pub after Close is discarded without blocking.
func TestPubAfterCloseWithoutCallback(t *testing.T) {
	manager := New(zap.NewNop(), func(string, <-chan interface{}) {})
	manager.Close()
	manager.Wait()

	finished := make(chan struct{})
	go func() {
		defer close(finished)
		manager.Pub("aaa", "val-1")
	}()
	select {
	case <-finished:
	case <-time.After(10 * time.Second):
		t.Fatal("Pub blocked after Close")
	}
}

// The manager can be blocked handing a value to a session that is busy, for
// example waiting for a slow request to finish. Close must not wait for it:
// the value is reported as not delivered.
func TestCloseDoesNotWaitForBusySession(t *testing.T) {
	received := make(chan struct{})
	release := make(chan struct{})
	callback := func(_ string, ch <-chan interface{}) {
		<-ch
		close(received)
		<-release
		for range ch {
		}
	}
	dropped := make(chan string, 1)
	manager := New(zap.NewNop(), callback, WithOnClosed(func(key string, value interface{}) {
		dropped <- fmt.Sprintf("%s-%s", key, value)
	}))
	manager.Pub("aaa", "val-1")
	<-received
	// the manager takes this Pub and then blocks, as the session is busy
	manager.Pub("aaa", "val-2")

	closed := make(chan struct{})
	go func() {
		defer close(closed)
		manager.Close()
	}()
	select {
	case <-closed:
	case <-time.After(10 * time.Second):
		t.Fatal("Close waited for a busy session")
	}
	assert.Equal(t, "aaa-val-2", <-dropped)

	close(release)
	manager.Wait()
}

// Callers race with Close from every direction: none may block for good, and
// every value must be delivered or reported as dropped, exactly once.
func TestPubRacingCloseNeverBlocksAndCountsEveryValue(t *testing.T) {
	for round := 0; round < 50; round++ {
		var delivered, dropped atomic.Int64
		callback := func(_ string, ch <-chan interface{}) {
			for range ch {
				delivered.Add(1)
			}
		}
		manager := New(zap.NewNop(), callback, WithOnClosed(func(string, interface{}) { dropped.Add(1) }))

		const callers, perCaller = 8, 200
		start := make(chan struct{})
		var wg sync.WaitGroup
		for c := 0; c < callers; c++ {
			wg.Add(1)
			go func(c int) {
				defer wg.Done()
				<-start
				key := fmt.Sprintf("key-%d", c%3)
				for i := 0; i < perCaller; i++ {
					manager.Sub(key)
					manager.Pub(key, i)
				}
			}(c)
		}
		close(start)
		runtime.Gosched()
		manager.Close()

		finished := make(chan struct{})
		go func() {
			wg.Wait()
			manager.Wait()
			close(finished)
		}()
		select {
		case <-finished:
		case <-time.After(30 * time.Second):
			t.Fatalf("round %d: a caller or a callback is blocked after Close", round)
		}
		require.Equal(t, int64(callers*perCaller), delivered.Load()+dropped.Load(), "round %d", round)
	}
}

// Callers that keep publishing after Close started must not keep Close from
// returning.
func TestCloseReturnsWhileCallersKeepPublishing(t *testing.T) {
	var dropped atomic.Int64
	manager := New(zap.NewNop(), func(_ string, ch <-chan interface{}) {
		for range ch {
		}
	}, WithOnClosed(func(string, interface{}) { dropped.Add(1) }))
	var stop atomic.Bool
	var wg sync.WaitGroup
	for c := 0; c < 8; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				manager.Pub("k", 1)
			}
		}()
	}
	defer func() { stop.Store(true); wg.Wait() }()

	closed := make(chan struct{})
	go func() { manager.Close(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not return while callers keep publishing")
	}
	// the publishers are still running, and their values are now reported
	before := dropped.Load()
	require.Eventually(t, func() bool { return dropped.Load() > before }, 5*time.Second, time.Millisecond)
}

// Wait called before Close blocks until Close, and does not race with the
// callbacks that sessions opened in the meantime start.
func TestWaitBeforeCloseWaitsForClose(t *testing.T) {
	ended := make(chan struct{})
	manager := New(zap.NewNop(), func(_ string, ch <-chan interface{}) {
		for range ch {
		}
		close(ended)
	})
	waited := make(chan struct{})
	go func() { manager.Wait(); close(waited) }()
	// Pub returns once the manager has received the value, so the session
	// and its callback have started by now
	manager.Pub("k", 1)
	select {
	case <-waited:
		t.Fatal("Wait returned before Close")
	default:
	}
	manager.Close()
	<-waited
	// Wait returned only after the callback had returned
	select {
	case <-ended:
	default:
		t.Fatal("Wait returned before the callback returned")
	}
}

// Wait is safe to call more than once, and from several goroutines.
func TestWaitCalledConcurrentlyAndRepeatedly(t *testing.T) {
	manager := New(zap.NewNop(), func(_ string, ch <-chan interface{}) {
		for range ch {
		}
	})
	manager.Pub("a", 1)
	manager.Pub("b", 1)
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); manager.Wait() }()
	}
	manager.Close()
	wg.Wait()
	manager.Wait()
}
