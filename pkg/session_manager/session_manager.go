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
	"runtime"
	"sync"
	"sync/atomic"

	"go.uber.org/zap"
)

type (
	Func          func(string) (interface{}, error)
	EventCallback func(key string, eventsChannel <-chan interface{})
)

type Operation string

const (
	Sub   Operation = "sub"
	Pub   Operation = "pub"
	Unsub Operation = "unsub"

	// closeOp is sent by Close only
	closeOp Operation = "close"
)

// command represents command used to communicate within the session manager
type command struct {
	op    Operation
	key   string
	value interface{}
}

// SessionManager is a manager for session channels
// It allows to subscribe, publish and unsubscribe to/from channels
type SessionManager struct {
	eventCallback EventCallback
	channels      map[string]chan interface{}
	logger        *zap.Logger
	operations    chan command
	maxSessions   int
	onRejected    func(key string, value interface{})
	onClosed      func(key string, value interface{})
	// closing is closed first by Close. It tells callers to stop sending, and
	// wakes the manager if it is blocked handing a value to a busy session.
	closing chan struct{}
	// done is closed when processCommands has returned
	done      chan struct{}
	closeOnce sync.Once
	callbacks sync.WaitGroup
	// inflight counts the callers inside send that may still be sending to the
	// manager, see send
	inflight atomic.Int64
}

// Option configures a SessionManager.
type Option func(*SessionManager)

// WithMaxSessions limits the number of sessions open at the same time. A Pub
// that would open another session is not delivered: onRejected is called with
// its key and value instead. onRejected runs on the manager's goroutine, so it
// must not block or call back into the manager. With a nil onRejected the
// value is discarded silently. maxSessions <= 0 means no limit. The limit
// counts subscribed keys: a session that was just unsubscribed frees its slot
// at once, even while its goroutine still finishes its last buffer.
func WithMaxSessions(maxSessions int, onRejected func(key string, value interface{})) Option {
	return func(manager *SessionManager) {
		manager.maxSessions = maxSessions
		manager.onRejected = onRejected
	}
}

// WithOnClosed sets the function called with the key and value of a Pub that
// is not delivered because of Close: one that arrives after Close, or one the
// manager was still handing to a session when Close started. It may run on the
// manager's goroutine, so it must not block or call back into the manager.
// With no function set, such a value is discarded silently.
func WithOnClosed(onClosed func(key string, value interface{})) Option {
	return func(manager *SessionManager) {
		manager.onClosed = onClosed
	}
}

// New creates a new SessionManager
func New(
	logger *zap.Logger,
	eventsCallback EventCallback,
	opts ...Option,
) *SessionManager {
	manager := &SessionManager{
		eventCallback: eventsCallback,
		channels:      make(map[string]chan interface{}),
		logger:        logger,
		operations:    make(chan command),
		closing:       make(chan struct{}),
		done:          make(chan struct{}),
	}
	for _, opt := range opts {
		opt(manager)
	}

	go manager.processCommands()

	return manager
}

// Sub subscribes to a channel key
// It's fine to call this function multiple times with the same key - only one
// channel will be created
func (manager *SessionManager) Sub(key string) {
	manager.send(command{op: Sub, key: key})
}

// Pub sends value to the session for key. If the session does not exist, for
// example because it was unsubscribed after the caller's Sub, it is opened.
func (manager *SessionManager) Pub(key string, value interface{}) {
	if !manager.send(command{op: Pub, key: key, value: value}) && manager.onClosed != nil {
		manager.onClosed(key, value)
	}
}

// Unsub unsubscribes from a channel key
// It's fine to call this function multiple times with the same key - only if the key
// still exists, it will be closed.
func (manager *SessionManager) Unsub(key string) {
	manager.send(command{op: Unsub, key: key})
}

// Close closes every session channel, so each callback can finish, and stops
// the manager's goroutine. It returns once that goroutine has stopped, without
// waiting for a session that is busy: a value the manager was handing to one is
// reported to the WithOnClosed function instead. After Close, Sub and Unsub do
// nothing, and Pub reports the value to the WithOnClosed function. Calling
// Close more than once is fine.
func (manager *SessionManager) Close() {
	manager.closeOnce.Do(func() {
		// Wake a manager that is stuck handing a value to a busy session, then
		// ask it to stop. It always comes back to receive.
		close(manager.closing)
		manager.operations <- command{op: closeOp}
	})
	<-manager.done
}

// Wait returns once Close has stopped the manager and every callback it
// started has returned. Called before Close, it blocks until then.
func (manager *SessionManager) Wait() {
	// no callback can start once done is closed, so callbacks.Wait never
	// runs concurrently with callbacks.Add, as sync.WaitGroup requires
	<-manager.done
	manager.callbacks.Wait()
}

// send reports whether the command reached the manager, which it does unless
// Close has started.
//
// This runs for every event, so it is a plain channel send, not a select with
// the closing channel: a select locks both channels, and the callers would all
// contend on the second one. A caller that has passed the check is counted in
// inflight, and the manager serves it before it stops (see processClose), so
// the send cannot block for good. The counter goes up before the second check:
// if that check saw that Close had not started, the manager reads the counter
// only after that, and sees the caller. The first check keeps callers that
// arrive after Close away from the counter; without it, callers publishing in
// a loop keep it above zero and processClose never returns.
func (manager *SessionManager) send(cmd command) bool {
	if manager.isClosing() {
		return false
	}
	manager.inflight.Add(1)
	if manager.isClosing() {
		manager.inflight.Add(-1)
		return false
	}
	manager.operations <- cmd
	manager.inflight.Add(-1)
	return true
}

func (manager *SessionManager) isClosing() bool {
	select {
	case <-manager.closing:
		return true
	default:
		return false
	}
}

func (manager *SessionManager) atLimit() bool {
	return manager.maxSessions > 0 && len(manager.channels) >= manager.maxSessions
}

func (manager *SessionManager) processSubCommand(key string) {
	_, found := manager.channels[key]
	if !found {
		if manager.atLimit() {
			// the Pub that follows reports the rejection
			return
		}
		manager.logger.Debug("Subscribing to key", zap.String("key", key))
		ch := make(chan interface{})
		manager.channels[key] = ch
		manager.callbacks.Add(1)
		go func() {
			defer manager.callbacks.Done()
			manager.eventCallback(key, ch)
		}()
	}
}

func (manager *SessionManager) processPubCommand(key string, value interface{}) {
	ch, found := manager.channels[key]
	if !found {
		if manager.atLimit() {
			if manager.onRejected != nil {
				manager.onRejected(key, value)
			}
			return
		}
		// The session was unsubscribed between the caller's Sub and Pub, for
		// example by a purge. Open it again rather than lose the value.
		manager.processSubCommand(key)
		ch = manager.channels[key]
	}
	// A session is usually waiting for its next value, so try without waiting
	// first: a send that cannot block is much cheaper than a two-way select.
	select {
	case ch <- value:
		return
	default:
	}
	// The session is busy, for example sending a request. Close must not wait
	// for it, so stop waiting then.
	select {
	case ch <- value:
	case <-manager.closing:
		if manager.onClosed != nil {
			manager.onClosed(key, value)
		}
	}
}

func (manager *SessionManager) processUnsubCommand(key string) {
	ch, found := manager.channels[key]
	if found {
		manager.logger.Debug("Unsubscribing to key", zap.String("key", key))
		delete(manager.channels, key)
		close(ch)
	}
}

func (manager *SessionManager) processClose() {
	for key, ch := range manager.channels {
		delete(manager.channels, key)
		close(ch)
	}
	// A caller that passed the check in send is committed to sending. Serve it
	// until none is left, so that none blocks for good.
	for manager.inflight.Load() > 0 {
		select {
		case cmd := <-manager.operations:
			if cmd.op == Pub && manager.onClosed != nil {
				manager.onClosed(cmd.key, cmd.value)
			}
		default:
			runtime.Gosched()
		}
	}
	close(manager.done)
}

func (manager *SessionManager) processCommands() {
	for {
		cmd := <-manager.operations
		// manager.logger.Debug("SessionManager - processCommands - START", zap.String("cmd", cmd.op), zap.String("key", cmd.key))
		switch cmd.op {
		case Sub:
			manager.processSubCommand(cmd.key)
		case Unsub:
			manager.processUnsubCommand(cmd.key)
		case Pub:
			manager.processPubCommand(cmd.key, cmd.value)
		case closeOp:
			manager.processClose()
			return
		}
		// manager.logger.Debug("SessionManager - processCommands - END", zap.String("cmd", cmd.op), zap.String("key", cmd.key))
	}
}
