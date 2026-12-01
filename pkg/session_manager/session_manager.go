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
	"sync"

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
	// closed by Close, and seen by processCommands even while it is blocked
	// handing a value to a session
	closing chan struct{}
	// closed when processCommands has returned
	done      chan struct{}
	closeOnce sync.Once
	callbacks sync.WaitGroup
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
		close(manager.closing)
	})
	<-manager.done
}

// Wait returns once every callback started by the manager has returned. Call
// it only after Close, as no callback can start after that.
func (manager *SessionManager) Wait() {
	manager.callbacks.Wait()
}

// send reports whether the command reached the manager, which it does unless
// the manager is closed.
func (manager *SessionManager) send(cmd command) bool {
	select {
	case manager.operations <- cmd:
		return true
	case <-manager.done:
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
	close(manager.done)
}

func (manager *SessionManager) processCommands() {
	for {
		var cmd command
		select {
		case cmd = <-manager.operations:
		case <-manager.closing:
			manager.processClose()
			return
		}
		// manager.logger.Debug("SessionManager - processCommands - START", zap.String("cmd", cmd.op), zap.String("key", cmd.key))
		switch cmd.op {
		case Sub:
			manager.processSubCommand(cmd.key)
		case Unsub:
			manager.processUnsubCommand(cmd.key)
		case Pub:
			manager.processPubCommand(cmd.key, cmd.value)
		}
		// manager.logger.Debug("SessionManager - processCommands - END", zap.String("cmd", cmd.op), zap.String("key", cmd.key))
	}
}
