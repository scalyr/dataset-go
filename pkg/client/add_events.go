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

package client

import (
	"bytes"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/cenkalti/backoff/v4"

	"github.com/scalyr/dataset-go/pkg/api/response"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
	"github.com/scalyr/dataset-go/pkg/api/request"
	"github.com/scalyr/dataset-go/pkg/buffer"

	"go.uber.org/zap"
)

const (
	errMsgUnableToSentRequest   = "unable to send request"
	errMsgUnableToReadResponse  = "unable to read response"
	errMsgUnableToParseResponse = "unable to parse response"
	errMsgAlreadyShutDown       = "client is already shut down"
	errMsgNilConfig             = "config must not be nil"
	oversizedBundleDroppedMsg   = "Bundle does not fit into an empty buffer, dropping it"
	sessionInfoTrimmedMsg       = "Session info is too large, sending the session with a trimmed copy"
	// maxResponseBodySize bounds what apiCall reads: an addEvents response is
	// a few hundred bytes, and the endpoint (or a proxy in front of it) must
	// not be able to make the collector buffer an unbounded body.
	maxResponseBodySize = 1 << 20

	// senderStopTimeout is how long Shutdown waits for the sender after it
	// cancelled its requests, on top of RetryShutdownTimeout.
	senderStopTimeout = 2 * time.Second
)

// errCannotCreatePayload marks a buffer whose payload cannot be built. That
// fails the same way on every attempt and says nothing about the server.
var errCannotCreatePayload = errors.New("cannot create payload")

// errShutdownDeadline marks a buffer dropped because Shutdown reached its
// deadline before the buffer was sent.
var errShutdownDeadline = errors.New("shutdown deadline reached")

// errSenderDidNotStop is returned by Shutdown when the sender is still in a
// request senderStopTimeout after the cancel: the transport of the caller's
// http.Client does not honour the request context.
var errSenderDidNotStop = errors.New("the sender did not stop after its requests were cancelled")

/*
Wrapper around: https://app.scalyr.com/help/api#addEvents
*/

type EventWithMeta struct {
	EventBundle *add_events.EventBundle
	Key         string
	SessionInfo add_events.SessionInfo
}

// NewEventWithMeta computes the session key of bundle. It modifies the bundle
// in place: it sets the serverHost attribute (to Event.ServerHost, else the
// serverHost attribute, else the __origServerHost attribute, else the
// serverHost argument), removes __origServerHost, and moves the groupBy
// attributes from bundle.Event.Attrs into the returned SessionInfo. It creates
// Event.Attrs when it is nil. The result keeps the bundle pointer, and the
// SessionInfo holds the caller's attribute values, not copies.
func NewEventWithMeta(
	bundle *add_events.EventBundle,
	groupBy []string,
	serverHost string,
	debug bool,
) EventWithMeta {
	info := make(add_events.SessionInfo)

	// adjust server host attribute
	adjustServerHost(bundle, serverHost)

	// construct Key
	bundleKey := extractKeyAndUpdateInfo(bundle, groupBy, info)

	// in debug mode include bundleKey
	if debug {
		info[add_events.AttrSessionKey] = bundleKey
	}

	return EventWithMeta{
		EventBundle: bundle,
		Key:         bundleKey,
		SessionInfo: info,
	}
}

// extractKeyAndUpdateInfo returns the session key of the bundle and moves its
// groupBy attributes into info. Events with the same key share a session and
// are sent with the session info of the first of them, so two events whose
// groupBy values differ must never get the same key.
//
// The key is the md5 of one part per groupBy attribute, in groupBy order:
//
//   - "-" if the attribute is missing
//   - "s" + byte length + ":" + the value, for a string
//   - "j" + byte length + ":" + the JSON encoding, for any other value
//   - "u" for a value that cannot be encoded as JSON
//
// Every part says where it ends, and groupBy is the same for every event of a
// client, so no value can forge the boundary to the next part, and a missing
// attribute differs from an empty string. Every number type encodes as its
// JSON number, so 42 and int64(42), which have the same session info, share a
// key.
func extractKeyAndUpdateInfo(bundle *add_events.EventBundle, groupBy []string, info add_events.SessionInfo) string {
	// a typical key fits the stack array, so building it does not allocate
	var scratch [512]byte
	enc := scratch[:0]
	for _, k := range groupBy {
		val, ok := bundle.Event.Attrs[k]
		if !ok {
			enc = append(enc, '-')
			continue
		}
		enc = appendSessionKeyValue(enc, val)

		// move to session info and remove from attributes
		info[k] = val
		delete(bundle.Event.Attrs, k)
	}

	// use md5 to shorten the key
	hash := md5.Sum(enc)
	return hex.EncodeToString(hash[:])
}

// appendSessionKeyValue appends the part of one present groupBy value (see
// extractKeyAndUpdateInfo). Strings, by far the common case, and bools and
// ints are encoded without encoding/json. Other values go through
// encoding/json, which, unlike fmt, detects cycles.
func appendSessionKeyValue(dst []byte, val interface{}) []byte {
	switch v := val.(type) {
	case string:
		return appendSessionKeyPart(dst, 's', v)
	case bool:
		return appendSessionKeyPart(dst, 'j', strconv.FormatBool(v))
	case int:
		var num [20]byte
		return appendSessionKeyPart(dst, 'j', strconv.AppendInt(num[:0], int64(v), 10))
	case int64:
		var num [20]byte
		return appendSessionKeyPart(dst, 'j', strconv.AppendInt(num[:0], v, 10))
	}
	ser, err := json.Marshal(val)
	if err != nil {
		return append(dst, 'u')
	}
	return appendSessionKeyPart(dst, 'j', ser)
}

func appendSessionKeyPart[T string | []byte](dst []byte, kind byte, value T) []byte {
	dst = append(dst, kind)
	dst = strconv.AppendInt(dst, int64(len(value)), 10)
	dst = append(dst, ':')
	return append(dst, value...)
}

func adjustServerHost(bundle *add_events.EventBundle, serverHost string) {
	// figure out serverHost value
	usedServerHost := serverHost
	// if event's ServerHost is set, use it
	if len(bundle.Event.ServerHost) > 0 {
		usedServerHost = bundle.Event.ServerHost
	} else {
		// if somebody is using library directly and forget to set Event.ServerHost,
		// lets check the attributes first

		// check serverHost attribute, then __origServerHost. Attributes can
		// hold any type, so a value that is not a string counts as missing.
		// An empty string counts as missing too, as it does for
		// Event.ServerHost and in the collector's datasetexporter.
		if attrHost, ok := bundle.Event.Attrs[add_events.AttrServerHost].(string); ok && attrHost != "" {
			usedServerHost = attrHost
		} else if attrOrigHost, okOrig := bundle.Event.Attrs[add_events.AttrOrigServerHost].(string); okOrig && attrOrigHost != "" {
			usedServerHost = attrOrigHost
		}
	}

	// for the SessionInfo, it has to be in the serverHost
	// therefore remove the orig and set the serverHost
	// so that it can be in the next step moved to sessionInfo
	delete(bundle.Event.Attrs, add_events.AttrOrigServerHost)
	if bundle.Event.Attrs == nil {
		bundle.Event.Attrs = make(map[string]interface{}, 1)
	}
	bundle.Event.Attrs[add_events.AttrServerHost] = usedServerHost
}

// AddEvents enqueues given events for processing (sending to Dataset).
// It returns an error if the batch was not accepted (e.g. exporter in error state and retrying handle previous batches or client is being shutdown).
//
// The client takes ownership of the bundles: it modifies them (see
// [NewEventWithMeta]) and reads them from other goroutines after AddEvents
// returns. The caller must not modify or reuse a bundle, its Event, Thread or
// Log, or any map or slice they hold, after the call. Doing so is a data race,
// and concurrent map access makes the Go runtime terminate the process, which
// cannot be recovered. Build new values for every call instead.
//
// Each bundle needs its own Event, and each Event its own Attrs map. Do not
// share them between bundles of one call, between calls or with other
// goroutines: the groupBy attributes are removed from the map while the
// bundles are keyed, so a later bundle that shares the map is routed to a
// different session.
//
// Ownership does not end when an event is sent. The values of the groupBy
// attributes of a session's first bundle become its session info, which is
// sent with every later request of that session until the session is purged
// or the client shuts down. A slice or map used as such a value must not be
// modified for that long.
//
// If AddEvents returns an error, it has not touched the bundles.
func (client *DataSetClient) AddEvents(bundles []*add_events.EventBundle) error {
	client.statistics.AddEventsEnteredAdd(1)
	defer func() { client.statistics.AddEventsExitedAdd(1) }()

	if client.finished.Load() {
		return fmt.Errorf("client has finished - rejecting all new events")
	}

	shouldReject, errR := client.isInErrorState()
	if shouldReject {
		return fmt.Errorf("AddEvents - reject batch: %w", errR)
	}

	// then, figure out which keys are part of the batch
	// store there information about the host
	bundlesWithMeta := make(map[string][]EventWithMeta)
	invalid := 0
	for _, bundle := range bundles {
		// a bundle without an Event cannot be sent
		if bundle == nil || bundle.Event == nil {
			invalid++
			continue
		}
		bWM := NewEventWithMeta(bundle, client.Config.BufferSettings.GroupBy, client.serverHost, client.Config.Debug)

		session := fmt.Sprintf("%s-%s", client.Id, bWM.Key)
		list, found := bundlesWithMeta[session]
		if !found {
			bundlesWithMeta[session] = []EventWithMeta{bWM}
		} else {
			bundlesWithMeta[session] = append(list, bWM)
		}
	}

	if invalid > 0 {
		// count them as enqueued and dropped, so Enqueued stays equal to
		// Processed + Dropped + Broken once everything is handled
		client.statistics.EventsEnqueuedAdd(uint64(invalid))
		client.statistics.EventsDroppedAdd(uint64(invalid))
		client.Logger.Warn("Dropping bundles without an event", zap.Int("count", invalid))
	}

	// update time when the first batch was received
	if client.firstReceivedAt.Load() == 0 {
		client.firstReceivedAt.Store(time.Now().UnixNano())
	}

	for key, list := range bundlesWithMeta {
		// start listening for events
		// if the purge time for buffer is just few ms, this is the cause of problems
		// in real life the purge time should be in minutes.
		client.sessionManager.Sub(key)
		for _, bundle := range list {
			// count it before Pub: the event can be processed or dropped
			// before Pub returns, and Enqueued must never be lower than
			// Processed + Dropped + Broken
			client.statistics.EventsEnqueuedAdd(1)
			client.sessionManager.Pub(key, bundle)
		}
	}

	// Shutdown closed the session manager while this call was publishing, so
	// some of its events may have been dropped. Return an error, so that the
	// caller does not treat the batch as sent. The error can be a false alarm
	// when every event got through before the close. It misses an event the
	// manager had already taken for a busy session and dropped after this
	// check; that one is only counted as dropped.
	if client.sessionsClosed.Load() {
		return fmt.Errorf("client was shut down while adding events - some of them may have been dropped")
	}

	return nil
}

func (client *DataSetClient) newBufferForEvents(session string, info *add_events.SessionInfo) *buffer.Buffer {
	buf := buffer.NewEmptyBuffer(session, client.Config.Tokens.WriteLog)

	client.initBuffer(buf, info)

	return buf
}

func (client *DataSetClient) processEvents(key string, eventsChannel <-chan interface{}) {
	client.Logger.Info(
		"Listening to events with key - BEGIN",
		zap.String("key", key),
	)
	client.statistics.SessionsOpenedAdd(1)

	defer func() {
		client.Logger.Info(
			"Listening to events with key - END",
			zap.String("key", key),
		)
		client.statistics.SessionsClosedAdd(1)
	}()

	// DataSet accepts one request at a time per session (D1), and mainLoop
	// sends buffers in parallel, so a buffer is published only once the
	// session's gate is free, see sendGate.
	publishWith := func(buf *buffer.Buffer, gate *sendGate) *buffer.Buffer {
		client.publishBuffer(buf, gate)
		return client.newBufferForEvents(buf.Session, buf.SessionInfo())
	}
	publish := func(key string, buf *buffer.Buffer) *buffer.Buffer {
		if buf == nil {
			return nil
		}
		if !buf.HasEvents() {
			return buf
		}
		return publishWith(buf, client.acquireSendGate(key))
	}

	process := func(buf *buffer.Buffer, bundle EventWithMeta) *buffer.Buffer {
		defer func() {
			client.lastAcceptedAt.Store(time.Now().UnixNano())
		}()
		if buf == nil {
			buf = client.newBufferForEvents(key, &bundle.SessionInfo)
		}
		added, err := buf.AddBundle(bundle.EventBundle)
		if err != nil {
			// AddBundle rolls the bundle back on an error, so it is never sent:
			// count it, or Enqueued never matches Processed+Dropped+Broken.
			client.Logger.Warn("Cannot add bundle", zap.Error(err))
			client.statistics.EventsDroppedAdd(1)
			return buf
		}

		if buf.ShouldSendSize() || added == buffer.TooMuch && buf.HasEvents() {
			buf = publish(key, buf)
		}

		if added == buffer.TooMuch {
			added, err = buf.AddBundle(bundle.EventBundle)
			if err != nil {
				client.Logger.Error("Cannot add bundle", zap.Error(err))
				client.statistics.EventsDroppedAdd(1)
				return buf
			}
			if buf.ShouldSendSize() {
				buf = publish(key, buf)
			}
			// buf is empty here, so the bundle can never be sent: its Thread or
			// Log alone exceeds LimitBufferSize (they are not trimmed), or its
			// event is still too large after trimming. If even the event
			// without attributes does not fit, AddBundle returns an error
			// instead, and the bundle does not reach this branch.
			if added == buffer.TooMuch {
				client.Logger.Error(oversizedBundleDroppedMsg, append(buf.ZapStats(), zap.String("key", key))...)
				client.statistics.EventsDroppedAdd(1)
				return buf
			}
		}
		return buf
	}

	// create ticker to submit
	lifeTime := time.Hour
	if client.Config.BufferSettings.MaxLifetime > 0 {
		lifeTime = client.Config.BufferSettings.MaxLifetime
	}
	tickerLifetime := time.NewTicker(lifeTime)
	defer func() {
		tickerLifetime.Stop()
	}()

	purgeTime := time.Hour
	if client.Config.BufferSettings.PurgeOlderThan > 0 {
		purgeTime = client.Config.BufferSettings.PurgeOlderThan
	}
	tickerPurge := time.NewTicker(purgeTime)
	defer func() {
		tickerPurge.Stop()
	}()

	var buf *buffer.Buffer = nil
	for {
		select {
		case <-client.eventsProcessingDone:
			client.Logger.Debug("Shutting down listener for key", zap.String("key", key))
			buf = publish(key, buf)
			for msg := range eventsChannel {
				event, ok := msg.(EventWithMeta)
				if !ok {
					client.statistics.EventsBrokenAdd(1)
				} else {
					buf = process(buf, event)
					buf = publish(key, buf)
				}
			}
			publish(key, buf)
			return
		case msg, ok := <-eventsChannel:
			// client.Logger.Debug("Processing message for key", zap.String("key", key))
			if !ok {
				// closed by the session manager's Close. Shutdown may have
				// closed eventsProcessingDone too, and select picks either.
				publish(key, buf)
				return
			}
			event, ok := msg.(EventWithMeta)
			if !ok {
				client.statistics.EventsBrokenAdd(1)
			} else {
				prev, prevHadEvents := buf, buf != nil && buf.HasEvents()
				buf = process(buf, event)
				// MaxLifetime is the age of a buffer, measured from its first
				// event (I2.3), so restart the ticker only when this event
				// started a buffer: it was empty, or process sent it and put
				// the event into a new one. Restarting it on every event would
				// never send a session whose events come more often.
				if buf.HasEvents() && (buf != prev || !prevHadEvents) {
					tickerLifetime.Reset(lifeTime)
				}
			}
			tickerPurge.Reset(purgeTime)
		case <-tickerLifetime.C:
			// While the previous buffer is in flight, keep filling this one
			// instead of waiting here, where the session would take no
			// events. It is published at a later tick, or when it is full.
			if buf != nil && buf.HasEvents() && (client.lifetimeTickHook == nil || client.lifetimeTickHook(buf)) {
				if gate := client.tryAcquireSendGate(key); gate != nil {
					buf = publishWith(buf, gate)
				}
			}
		case <-tickerPurge.C:
			// client.Logger.Debug("Processing purge ticker for key", zap.String("key", key))
			// if buffer is null => we haven't received event
			// lets wait until we receive something
			if buf == nil {
				continue
			}
			// Every event resets tickerPurge, so a tick means no event for
			// purgeTime. The age of buf does not: the MaxLifetime ticker
			// replaces buf with an empty one after the last event.
			// A buffer of the session can still be in flight, or be
			// published below by the drain, after this goroutine returns.
			// A session reopened for the key waits for it at its gate.
			if buf.CountEvents() == 0 {
				client.Logger.Info("Purging key", zap.String("key", key))
				if client.beforePurgeHook != nil {
					client.beforePurgeHook(key)
				}
				// The session manager may be blocked right now handing this
				// session an event, and only this goroutine reads it. So send
				// Unsub from another goroutine and keep reading until the
				// manager closes the channel.
				go client.sessionManager.Unsub(key)
				for msg := range eventsChannel {
					event, ok := msg.(EventWithMeta)
					if !ok {
						client.statistics.EventsBrokenAdd(1)
					} else {
						buf = process(buf, event)
					}
				}
				publish(key, buf)
				return
			}
		}
	}
}

// isProcessingBuffers returns True if there are still some unprocessed buffers.
// False otherwise.
func (client *DataSetClient) isProcessingBuffers() bool {
	return client.statistics.BuffersEnqueued() > (client.statistics.BuffersProcessed() + client.statistics.BuffersDropped() + client.statistics.BuffersBroken())
}

// isProcessingEvents returns True if there are still some unprocessed events.
// False otherwise.
func (client *DataSetClient) isProcessingEvents() bool {
	return client.statistics.EventsEnqueued() > (client.statistics.EventsProcessed() + client.statistics.EventsDropped() + client.statistics.EventsBroken())
}

// eventsWaiting is the number of events that are neither processed, dropped
// nor broken yet
func (client *DataSetClient) eventsWaiting() uint64 {
	return client.statistics.Export(0).Events.Waiting()
}

// buffersWaiting is the number of buffers that are neither processed, dropped
// nor broken yet
func (client *DataSetClient) buffersWaiting() uint64 {
	return client.statistics.Export(0).Buffers.Waiting()
}

// isProcessingAddEvents returns True while some AddEvents call has not
// returned yet. False otherwise.
func (client *DataSetClient) isProcessingAddEvents() bool {
	return client.statistics.AddEventsEntered() > client.statistics.AddEventsExited()
}

// Shutdown takes care of shutdown of client. It does following steps
//   - stops processing of new events,
//   - tries (till 50% of shutdownMaxTimeout) to finish processing of all the incoming events
//   - tries (till 80% of shutdownMaxTimeout) to process (add into buffers) all the events,
//   - tries (till 100% of shutdownMaxTimeout) to send processed events (buffers) into DataSet,
//   - then cancels the requests still in flight and the retries still waiting,
//     drops the buffers that were not sent, and counts them and their events
//     as dropped.
//
// When Shutdown returns, no request of the client is running any more (unless
// the transport ignores the request context, see below), and none will start.
// The error reports what was dropped. A request cancelled
// after the server accepted it, but before its response was read, also counts
// as dropped: the client cannot tell whether the server kept it.
//
// The cancel ends a request at once only if the transport of the http.Client
// honours the request context, as http.Transport does. If it does not,
// Shutdown waits for the sender at most two more seconds, then returns an
// error that says the sender did not stop; that request may still finish
// after Shutdown has returned.
//
// It is safe to call Shutdown more than once, also concurrently. Only the first
// call shuts down. Every other call logs a warning, waits until the first call
// has finished and returns the same error.
func (client *DataSetClient) Shutdown() error {
	// mark as finished to prevent processing of further events. Only the
	// first call shuts down, as the steps close channels. A later call must
	// not return before the first one has finished: its caller may exit the
	// process and lose the buffers that are still being sent.
	if !client.finished.CompareAndSwap(false, true) {
		client.Logger.Warn(errMsgAlreadyShutDown)
		<-client.shutdownDone
		return client.shutdownErr
	}
	// shutdownErr is written before shutdownDone is closed and read only
	// after it is closed, so it needs no lock
	client.shutdownErr = client.shutdown()
	close(client.shutdownDone)
	return client.shutdownErr
}

func (client *DataSetClient) shutdown() error {
	// count drops from here on: a buffer in flight, or one flushed by an
	// AddEvents still running, can be dropped before the later steps start
	initialEventsDropped := client.statistics.EventsDropped()
	initialBuffersDropped := client.statistics.BuffersDropped()
	client.Logger.Info("Shutting down - BEGIN")
	// start measuring processing time
	processingStart := time.Now()

	// log statistics when finish was called
	client.logStatistics()

	useUpTo := func(ratio float64, start time.Time, end time.Time) time.Duration {
		elapsedFromStart := time.Since(start)
		expectedFromStart := time.Duration(float64(end.Sub(start)) * ratio)
		return expectedFromStart - elapsedFromStart
	}

	retryShutdownTimeout := client.Config.BufferSettings.RetryShutdownTimeout
	expFinishTime := processingStart.Add(retryShutdownTimeout)

	maxTimeForAddEvents := useUpTo(0.5, processingStart, expFinishTime)
	client.Logger.Info(
		"Shutting down - waiting for incoming add_events",
		zap.Time("expFinishTime", expFinishTime),
		zap.Duration("maxElapsedTime", maxTimeForAddEvents),
		zap.Duration("retryShutdownTimeout", retryShutdownTimeout),
		zap.Duration("elapsedTime", time.Since(processingStart)),
	)

	var lastError error = nil
	expBackoff := client.createBackOff(maxTimeForAddEvents)
	expBackoff.Reset()
	retryNum := 0
	for client.isProcessingAddEvents() {
		// log statistics
		client.logStatistics()

		backoffDelay := expBackoff.NextBackOff()
		client.Logger.Info(
			"Shutting down - processing incoming add_events",
			zap.Int("retryNum", retryNum),
			zap.Duration("backoffDelay", backoffDelay),
			zap.Uint64("addEventsEntered", client.statistics.AddEventsEntered()),
			zap.Uint64("addEventsExited", client.statistics.AddEventsExited()),
			zap.Time("expFinishTime", expFinishTime),
			zap.Duration("elapsedTime", time.Since(processingStart)),
			zap.Duration("maxElapsedTime", maxTimeForAddEvents),
		)
		if backoffDelay == backoff.Stop {
			break
		}
		time.Sleep(backoffDelay)
		retryNum++
	}

	maxTimeForProcessingEvents := useUpTo(0.8, processingStart, expFinishTime)
	client.Logger.Info(
		"Shutting down - waiting processing events",
		zap.Time("expFinishTime", expFinishTime),
		zap.Duration("maxElapsedTime", maxTimeForProcessingEvents),
		zap.Duration("retryShutdownTimeout", retryShutdownTimeout),
		zap.Duration("elapsedTime", time.Since(processingStart)),
	)

	expBackoff = client.createBackOff(maxTimeForProcessingEvents)
	expBackoff.Reset()
	retryNum = 0
	close(client.eventsProcessingDone)
	for client.isProcessingEvents() {
		// log statistics
		client.logStatistics()

		backoffDelay := expBackoff.NextBackOff()
		client.Logger.Info(
			"Shutting down - processing events",
			zap.Int("retryNum", retryNum),
			zap.Duration("backoffDelay", backoffDelay),
			zap.Uint64("eventsEnqueued", client.statistics.EventsEnqueued()),
			zap.Uint64("eventsProcessed", client.statistics.EventsProcessed()),
			zap.Duration("elapsedTime", time.Since(processingStart)),
			zap.Duration("maxElapsedTime", maxTimeForProcessingEvents),
			zap.Time("expFinishTime", expFinishTime),
		)
		if backoffDelay == backoff.Stop {
			break
		}
		time.Sleep(backoffDelay)
		retryNum++
	}

	maxTimeForProcessingBuffers := useUpTo(1.0, processingStart, expFinishTime)
	client.Logger.Info(
		"Shutting down - waiting for buffers",
		zap.Time("expFinishTime", expFinishTime),
		zap.Duration("maxElapsedTime", maxTimeForProcessingBuffers),
		zap.Duration("retryShutdownTimeout", retryShutdownTimeout),
		zap.Duration("elapsedTime", time.Since(processingStart)),
	)
	expBackoff = client.createBackOff(maxTimeForProcessingBuffers)
	expBackoff.Reset()
	retryNum = 0
	close(client.buffersProcessingDone)
	for client.isProcessingBuffers() {
		// log statistics
		client.logStatistics()

		backoffDelay := expBackoff.NextBackOff()
		client.Logger.Info(
			"Shutting down - processing buffers",
			zap.Int("retryNum", retryNum),
			zap.Duration("backoffDelay", backoffDelay),
			zap.Uint64("buffersEnqueued", client.statistics.BuffersEnqueued()),
			zap.Uint64("buffersProcessed", client.statistics.BuffersProcessed()),
			zap.Uint64("buffersDropped", client.statistics.BuffersDropped()),
			zap.Duration("elapsedTime", time.Since(processingStart)),
			zap.Time("expFinishTime", expFinishTime),
			zap.Duration("maxElapsedTime", maxTimeForProcessingBuffers),
		)
		if backoffDelay == backoff.Stop {
			break
		}
		time.Sleep(backoffDelay)
		retryNum++
	}

	// End the sessions, so their goroutines return. Once none of them can
	// publish another buffer, close bufferChannel, so mainLoop returns after
	// sending what is left. What is left may still be sent until the
	// deadline. Then cancel sendCtx: mainLoop drops the buffers it has not
	// sent, and returns at once, so waiting for it is bounded.
	client.sessionsClosed.Store(true)
	client.sessionManager.Close()
	go func() {
		client.sessionManager.Wait()
		close(client.bufferChannel)
	}()
	deadline := time.NewTimer(time.Until(expFinishTime))
	select {
	case <-client.mainLoopDone:
	case <-deadline.C:
	}
	deadline.Stop()
	client.cancelSend()
	// The cancel ends the request at once only if the transport honours the
	// request context. A caller's RoundTripper may not, and Shutdown must not
	// hang on it: give up on the sender after a short wait. The buffer it is
	// sending is then reported below as not processed.
	senderStopped := true
	stopTimer := time.NewTimer(senderStopTimeout)
	select {
	case <-client.mainLoopDone:
	case <-stopTimer.C:
		senderStopped = false
		client.Logger.Error(
			"Shutting down - "+errSenderDidNotStop.Error(),
			zap.Duration("senderStopTimeout", senderStopTimeout),
		)
	}
	stopTimer.Stop()

	// construct error messages
	if client.isProcessingEvents() {
		lastError = fmt.Errorf(
			"not all events have been processed - %d",
			client.eventsWaiting(),
		)
		client.Logger.Error(
			"Shutting down - not all events have been processed",
			zap.Uint64("eventsEnqueued", client.statistics.EventsEnqueued()),
			zap.Uint64("eventsProcessed", client.statistics.EventsProcessed()),
			zap.Uint64("eventsDropped", client.statistics.EventsDropped()),
			zap.Uint64("eventsBroken", client.statistics.EventsBroken()),
		)
	}

	if client.isProcessingBuffers() {
		lastError = fmt.Errorf(
			"not all buffers have been processed - %d",
			client.buffersWaiting(),
		)
		client.Logger.Error(
			"Shutting down - not all buffers have been processed",
			zap.Int("retryNum", retryNum),
			zap.Uint64("buffersEnqueued", client.statistics.BuffersEnqueued()),
			zap.Uint64("buffersProcessed", client.statistics.BuffersProcessed()),
			zap.Uint64("buffersDropped", client.statistics.BuffersDropped()),
		)
	}

	eventsDropped := client.statistics.EventsDropped() - initialEventsDropped
	if eventsDropped > 0 {
		lastError = fmt.Errorf(
			"some events were dropped during finishing - %d",
			eventsDropped,
		)
		client.Logger.Error(
			"Shutting down - events were dropped during shutdown",
			zap.Uint64("eventsDropped", eventsDropped),
		)
	}

	buffersDropped := client.statistics.BuffersDropped() - initialBuffersDropped
	if buffersDropped > 0 {
		lastError = fmt.Errorf(
			"some buffers were dropped during finishing - %d",
			buffersDropped,
		)
		client.Logger.Error(
			"Shutting down - buffers were dropped during shutdown",
			zap.Uint64("buffersDropped", buffersDropped),
		)
	}

	if !senderStopped {
		lastError = errors.Join(errSenderDidNotStop, lastError)
	}

	// print final statistics
	client.logStatistics()

	if lastError == nil {
		client.Logger.Info(
			"Shutting down - success",
			zap.Duration("retryShutdownTimeout", retryShutdownTimeout),
			zap.Duration("elapsedTime", time.Since(processingStart)),
		)
	} else {
		client.Logger.Error(
			"Shutting down - error", zap.Error(lastError),
			zap.Duration("retryShutdownTimeout", retryShutdownTimeout),
			zap.Duration("elapsedTime", time.Since(processingStart)),
		)
		// a sender that did not stop matters more than the last request's error
		if client.LastError() == nil || !senderStopped {
			return lastError
		}
	}

	return client.LastError()
}

func (client *DataSetClient) sendAddEventsBuffer(buf *buffer.Buffer) (*add_events.AddEventsResponse, int, error) {
	client.Logger.Debug("Sending buf", buf.ZapStats()...)

	payload, err := buf.Payload()
	if err != nil {
		client.Logger.Warn("Cannot create payload", buf.ZapStats(zap.Error(err))...)
		return nil, 0, fmt.Errorf("%w: %w", errCannotCreatePayload, err)
	}
	client.Logger.Debug(
		"Created payload",
		buf.ZapStats(
			zap.Int("payload", len(payload)),
			zap.Float64("payloadRatio", float64(len(payload))/buffer.ShouldSentBufferSize),
		)...,
	)
	resp := &add_events.AddEventsResponse{}
	client.statistics.PayloadSizeRecord(int64(len(payload)))

	httpRequest, err := request.NewApiRequest(
		http.MethodPost, client.addEventsEndpointUrl,
	).WithWriteLog(client.Config.Tokens).WithPayload(payload).WithUserAgent(client.userAgent).WithContext(client.sendCtx).HttpRequest()
	if err != nil {
		return nil, len(payload), fmt.Errorf("cannot create request: %w", err)
	}

	apiCallStart := time.Now()
	err = client.apiCall(httpRequest, resp)
	apiCallEnd := time.Now()
	client.statistics.ResponseTimeRecord(apiCallEnd.Sub(apiCallStart))
	client.statistics.BytesAPISentAdd(uint64(len(payload)))

	if strings.HasPrefix(resp.Status, "error") {
		client.Logger.Error(
			"Problematic payload",
			zap.String("message", resp.Message),
			zap.String("status", resp.Status),
			zap.Int("payloadLength", len(payload)),
		)
	}

	return resp, len(payload), err
}

//func (client *DataSetClient) groupBundles(bundles []*add_events.EventBundle) map[string][]*add_events.EventBundle {
//	grouped := make(map[string][]*add_events.EventBundle)
//
//	// group batch
//	for _, bundle := range bundles {
//		if bundle == nil {
//			continue
//		}
//		key := bundle.Key(client.Config.GroupBy)
//		grouped[key] = append(grouped[key], bundle)
//	}
//	client.Logger.Debug("Batch was grouped",
//		zap.Int("batchSize", len(bundles)),
//		zap.Int("distinctStreams", len(grouped)),
//	)
//	return grouped
//}

func (client *DataSetClient) apiCall(req *http.Request, response response.ResponseObjSetter) error {
	resp, err := client.httpClient().Do(req)
	if err != nil {
		return fmt.Errorf("%s: %w", errMsgUnableToSentRequest, err)
	}

	defer func() {
		if err = resp.Body.Close(); err != nil {
			client.Logger.Error("Error when closing:", zap.Error(err))
		}
	}()

	client.Logger.Debug(
		"Received response",
		zap.Int("statusCode", resp.StatusCode),
		zap.String("status", resp.Status),
		zap.Int64("contentLength", resp.ContentLength),
	)

	if resp.StatusCode != http.StatusOK {
		// TODO improve docs - why dont we return error in this case
		client.Logger.Warn(
			"!!!!! PAYLOAD WAS NOT ACCEPTED !!!!",
			zap.Int("statusCode", resp.StatusCode),
		)
	}

	responseBody, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBodySize+1))
	if err == nil && len(responseBody) > maxResponseBodySize {
		err = fmt.Errorf("response is larger than %d bytes", maxResponseBodySize)
	}
	if err != nil {
		return fmt.Errorf("%s: %w", errMsgUnableToReadResponse, err)
	}

	// Unmarshal into the concrete value, not a pointer to the interface: a
	// `null` body would set the interface to nil. A `null` body into the value
	// is a no-op that would pass as a response with no status, so reject it.
	err = json.Unmarshal(responseBody, response)
	if err == nil && bytes.Equal(bytes.TrimSpace(responseBody), []byte("null")) {
		err = errors.New("response is null")
	}
	if err != nil {
		return fmt.Errorf("%s: %w, url: %s, status: %d, response: %s", errMsgUnableToParseResponse, err, client.addEventsEndpointUrl, resp.StatusCode, truncateText(string(responseBody), 1000))
	}

	response.SetResponseObj(resp)

	return nil
}

// Truncate provided text to the provided length
func truncateText(text string, length int) string {
	if len(text) > length {
		text = string([]byte(text)[:length]) + "..."
	}

	return text
}
