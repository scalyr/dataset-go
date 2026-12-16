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
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/scalyr/dataset-go/pkg/session_manager"

	"github.com/scalyr/dataset-go/pkg/meter_config"

	"golang.org/x/exp/slices"

	"github.com/scalyr/dataset-go/pkg/version"

	"github.com/cenkalti/backoff/v4"

	"github.com/scalyr/dataset-go/pkg/api/add_events"
	"github.com/scalyr/dataset-go/pkg/buffer"
	"github.com/scalyr/dataset-go/pkg/config"
	"github.com/scalyr/dataset-go/pkg/server_host_config"
	"github.com/scalyr/dataset-go/pkg/statistics"

	"github.com/google/uuid"
	"go.uber.org/zap"
)

const (
	HttpErrorCannotConnect = 600
	HttpErrorCannotProcess = 601
	// HttpErrorServerStatusInBody is the status of a request the server
	// answered with 200, but with an error/server status (busy, backoff) in
	// the body. It is retried, and starts the error state, as a 5xx does.
	HttpErrorServerStatusInBody = 602
)

// errMsgErrorStatusInBody starts the error of a request the server answered
// with 200 and an error status in the body.
const errMsgErrorStatusInBody = "the server did not accept the request"

// defaultHTTPTimeout is the timeout of the HTTP client NewClient creates when
// it is given none. It matches the client the collector exporter passes.
// Without a timeout a server that never answers blocks the session's only
// sender forever.
const defaultHTTPTimeout = 60 * time.Second

// isOkStatus returns true if status code is 200, false otherwise.
func isOkStatus(status uint32) bool {
	return status == http.StatusOK
}

// isRetryableStatus returns true if status code is 401, 403, 429, or any 5xx, false otherwise.
// Note from DataSet API request handling perspective 401 and 403 may be considered as retryable, see DSET-2201
func isRetryableStatus(status uint32) bool {
	return status == http.StatusUnauthorized || status == http.StatusForbidden || status == http.StatusTooManyRequests || status >= http.StatusInternalServerError
}

// isErrorBodyStatus reports whether the status of an addEvents response body
// says the request was not accepted ("error", "error/client/badParam", ...).
func isErrorBodyStatus(status string) bool {
	return strings.HasPrefix(status, "error")
}

// isServerErrorBodyStatus reports whether the status of an addEvents response
// body is an error/server status: the server is busy or restarting, and the
// same request can succeed later.
func isServerErrorBodyStatus(status string) bool {
	return status == "error/server" || strings.HasPrefix(status, "error/server/")
}

type Purge struct{}

// DataSetClient represent a DataSet REST API client. Client is the
// *http.Client passed to NewClient, unchanged; requests are sent through httpClient,
// a copy made in NewClient. Assigning a new Client after NewClient has no effect:
// pass the client you want to NewClient.
type DataSetClient struct {
	Id             uuid.UUID
	Config         *config.DataSetConfig
	Client         *http.Client
	LastHttpStatus atomic.Uint32
	lastError      error
	lastErrorTs    time.Time
	lastErrorMu    sync.RWMutex
	retryAfter     time.Time
	retryAfterMu   sync.RWMutex
	// indicates that client has been shut down and no further processing is possible
	finished atomic.Bool
	// sessionsClosed is set by Shutdown just before it closes the session
	// manager, after which Pub drops events, see AddEvents
	sessionsClosed atomic.Bool
	Logger         *zap.Logger
	// redirectClient is Client with the redirect policy, see withRedirectPolicy
	redirectClient *http.Client

	firstReceivedAt atomic.Int64
	// timestamp of last event so far processed by client
	lastAcceptedAt atomic.Int64
	// Stores sanitized complete URL to the addEvents API endpoint, e.g.
	// https://app.scalyr.com/api/addEvents
	addEventsEndpointUrl string
	userAgent            string
	serverHost           string

	statistics     *statistics.Statistics
	sessionManager *session_manager.SessionManager

	eventsProcessingDone  chan struct{}
	buffersProcessingDone chan struct{}
	// shutdownDone is closed when the first Shutdown call has finished, and
	// shutdownErr then holds its result
	shutdownDone chan struct{}
	shutdownErr  error

	// bufferSendingSema holds a token for every buffer being sent, so at
	// most MaxParallelOutgoing are sent at once
	bufferSendingSema chan struct{}
	bufferChannel     chan sendJob
	// sendGates has an entry for every session with a buffer in flight or
	// waiting to be, see acquireSendGate
	sendGates   map[string]*sendGate
	sendGatesMu sync.Mutex
	// mainLoopDone is closed when mainLoop returns, after every buffer it
	// took has been sent or dropped
	mainLoopDone chan struct{}

	// sendCtx is the context of every request, and the backoff and
	// Retry-After sleeps wait on it. Shutdown cancels it at its deadline, so
	// that no request outlives Shutdown: a sender that waits on a server that
	// never answers, or sleeps until a retry, would otherwise keep running,
	// and send, after Shutdown returned. A buffer the sender has once it is
	// cancelled is dropped and counted.
	sendCtx    context.Context
	cancelSend context.CancelFunc

	// sessionRejectedWarnAt is when the last "too many sessions" warning was
	// logged, as nanoseconds of sessionClock
	sessionRejectedWarnAt atomic.Int64
	// sessionClock returns the time since the client was created. It reads
	// the monotonic clock, so a wall-clock step back cannot silence the
	// warning. Tests replace it.
	sessionClock func() time.Duration

	// beforePurgeHook, when set by a test, runs on the session goroutine just
	// before it unsubscribes an idle session.
	beforePurgeHook func(key string)
	// lifetimeTickHook, when set by a test, runs on the session goroutine at a
	// MaxLifetime tick for a buffer with events. Returning false keeps the
	// buffer for a later tick, so a test can wait until all its events are in.
	lifetimeTickHook func(buf *buffer.Buffer) bool
}

// NewClient creates a client that sends events to the DataSet addEvents API.
//
// cfg is required: a nil cfg returns an error, and so does a cfg that fails
// Validate. The other arguments are optional:
//   - a nil client is replaced by an *http.Client with a 60 s timeout;
//   - a client without a CheckRedirect is not changed, but requests are sent
//     through a copy of it that refuses a redirect from https to http, which
//     would send the token in clear text (see RefuseHTTPSDowngrade). Set
//     CheckRedirect on your client to use your own policy instead. The copy is
//     made here, so later changes to the fields of your client are not seen;
//   - a nil logger means no logs;
//   - a nil userAgentSuffix adds nothing to the User-Agent;
//   - a nil meterConfig, or one with no meter, means no metrics.
//
// Call Shutdown when the client is no longer needed.
func NewClient(
	cfg *config.DataSetConfig,
	client *http.Client,
	logger *zap.Logger,
	userAgentSuffix *string,
	meterConfig *meter_config.MeterConfig,
) (*DataSetClient, error) {
	if cfg == nil {
		return nil, errors.New(errMsgNilConfig)
	}
	if client == nil {
		client = &http.Client{Timeout: defaultHTTPTimeout}
	}
	if logger == nil {
		logger = zap.NewNop()
	}

	logger.Info(
		"Using config: ",
		zap.String("config", cfg.String()),
		zap.String("version", version.Version),
		zap.String("releaseDate", version.ReleasedDate),
	)

	validationErr := cfg.Validate()
	if validationErr != nil {
		return nil, validationErr
	}

	// update group by, so that logs from the same host
	// belong to the same session
	adjustGroupByWithSpecialAttributes(cfg)
	logger.Info(
		"Adjusted config: ",
		zap.String("config", cfg.String()),
	)

	serverHost, err := getServerHost(cfg.ServerHostSettings)
	if err != nil {
		return nil, fmt.Errorf("it was not get server host: %w", err)
	}

	id, err := uuid.NewRandom()
	if err != nil {
		return nil, fmt.Errorf("it was not possible to generate UUID: %w", err)
	}

	addEventsEndpointUrl := cfg.Endpoint
	if strings.HasSuffix(addEventsEndpointUrl, "/") {
		addEventsEndpointUrl += "api/addEvents"
	} else {
		addEventsEndpointUrl += "/api/addEvents"
	}

	userAgent := fmt.Sprintf(
		"%s;%s;%s;%s;%s;%s;%d",
		"dataset-go",
		version.Version,
		version.ReleasedDate,
		id,
		runtime.GOOS,
		runtime.GOARCH,
		runtime.NumCPU(),
	)
	if userAgentSuffix != nil && *userAgentSuffix != "" {
		userAgent = userAgent + ";" + *userAgentSuffix
	}
	logger.Info("Using User-Agent: ", zap.String("User-Agent", userAgent))

	stats, err := statistics.NewStatistics(meterConfig, logger)
	if err != nil {
		return nil, fmt.Errorf("it was not possible to create statistics: %w", err)
	}

	sendCtx, cancelSend := context.WithCancel(context.Background())
	dataClient := &DataSetClient{
		Id:                   id,
		Config:               cfg,
		Client:               client,
		redirectClient:       withRedirectPolicy(client),
		LastHttpStatus:       atomic.Uint32{},
		retryAfter:           time.Now(),
		retryAfterMu:         sync.RWMutex{},
		lastErrorMu:          sync.RWMutex{},
		Logger:               logger,
		finished:             atomic.Bool{},
		firstReceivedAt:      atomic.Int64{},
		lastAcceptedAt:       atomic.Int64{},
		addEventsEndpointUrl: addEventsEndpointUrl,
		userAgent:            userAgent,
		serverHost:           serverHost,
		statistics:           stats,

		eventsProcessingDone:  make(chan struct{}),
		buffersProcessingDone: make(chan struct{}),
		shutdownDone:          make(chan struct{}),

		bufferSendingSema: make(chan struct{}, cfg.BufferSettings.MaxParallelOutgoing),
		bufferChannel:     make(chan sendJob),
		sendGates:         make(map[string]*sendGate),
		mainLoopDone:      make(chan struct{}),

		sendCtx:    sendCtx,
		cancelSend: cancelSend,
	}

	createdAt := time.Now()
	dataClient.sessionClock = func() time.Duration { return time.Since(createdAt) }
	// the first rejection always warns
	dataClient.sessionRejectedWarnAt.Store(-int64(time.Minute))

	dataClient.sessionManager = session_manager.New(
		logger,
		dataClient.processEvents,
		session_manager.WithMaxSessions(cfg.BufferSettings.EffectiveMaxSessions(), dataClient.onSessionRejected),
		session_manager.WithOnClosed(dataClient.onSessionManagerClosed),
	)

	// run statistics sweeper
	go dataClient.statisticsSweeper()

	go dataClient.mainLoop()

	dataClient.Logger.Info(
		"DataSetClient was created",
		zap.String("id", dataClient.Id.String()),
	)

	//// Server for pprof
	//go func() {
	//	fmt.Println(http.ListenAndServe("localhost:6060", nil))
	//}()

	return dataClient, nil
}

func getServerHost(settings server_host_config.DataSetServerHostSettings) (string, error) {
	err := settings.Validate()
	if err != nil {
		return "", err
	}
	if len(settings.ServerHost) > 0 {
		return settings.ServerHost, nil
	}
	return os.Hostname()
}

// adjustGroupByWithSpecialAttributes adds attributes that have special meaning in the UI
// serverHost and logfile are used in the drop-down, so they have to be part of the
// SessionInfo.
func adjustGroupByWithSpecialAttributes(cfg *config.DataSetConfig) {
	// Clip, so that append copies instead of writing into spare capacity of
	// the caller's slice, which other configs may share.
	groupBy := slices.Clip(cfg.BufferSettings.GroupBy)
	if !slices.Contains(groupBy, add_events.AttrLogFile) {
		groupBy = append(groupBy, add_events.AttrLogFile)
	}
	if !slices.Contains(groupBy, add_events.AttrServerHost) {
		groupBy = append(groupBy, add_events.AttrServerHost)
	}

	cfg.BufferSettings.GroupBy = groupBy
}

func (client *DataSetClient) initBuffer(buff *buffer.Buffer, info *add_events.SessionInfo) {
	client.Logger.Debug(
		"Creating new buf",
		zap.String("uuid", buff.Id.String()),
		zap.String("session", buff.Session),
	)

	// Initialise
	err := buff.Initialise(info)
	// only reason why Initialise may fail is because SessionInfo cannot be
	// serialised into JSON. We do not care, so we can set it to nil and continue
	if err != nil {
		client.Logger.Error(
			"Cannot initialize buffer, using it without session info",
			zap.String("session", buff.Session),
			zap.Error(err),
		)
		// a nil SessionInfo is not serialised, so this cannot fail today
		if err = buff.SetSessionInfo(nil); err != nil {
			client.Logger.Error(
				"Cannot clear session info of buffer",
				zap.String("session", buff.Session),
				zap.Error(err),
			)
		}
		return
	}
	// Happens when a session starts, and again if it is purged and reopened:
	// the next buffers of the session take the trimmed copy.
	if buff.SessionInfoTrimmed() {
		client.statistics.SessionInfoTrimmedAdd(1)
		client.Logger.Warn(
			sessionInfoTrimmedMsg,
			zap.String("session", buff.Session),
			zap.Int("maxSessionInfoSize", buffer.MaxSessionInfoSize),
		)
	}
}

func (client *DataSetClient) callServer(buf *buffer.Buffer) {
	// sleep until retry time, unless Shutdown cancels the sleep, in which
	// case sendBufferWithRetryPolicy drops the buffer
	for client.RetryAfter().After(time.Now()) {
		if !client.sleep(client.RetryAfter(), buf) {
			break
		}
	}
	if !buf.HasEvents() {
		client.Logger.Warn("Buffer is empty, skipping", buf.ZapStats()...)
		client.statistics.BuffersProcessedAdd(1)
		return
	}
	if client.sendBufferWithRetryPolicy(buf) {
		client.statistics.BuffersProcessedAdd(1)
	}

	client.lastAcceptedAt.Store(time.Now().UnixNano())
}

// Sends buffer to DataSet. If not succeeds and try is possible (it retryable), try retry until possible (timeout)
func (client *DataSetClient) sendBufferWithRetryPolicy(buf *buffer.Buffer) bool {
	expBackoff := client.createBackOff(client.Config.BufferSettings.RetryMaxElapsedTime)
	expBackoff.Reset()
	retryNum := int64(0)
	for {
		if client.sendCtx.Err() != nil {
			// Shutdown has reached its deadline: do not even build the payload
			client.onBufferDrop(buf, client.LastHttpStatus.Load(), errShutdownDeadline)
			return false
		}
		response, payloadLen, err := client.sendAddEventsBuffer(buf)
		if err != nil && client.sendCtx.Err() != nil {
			// Shutdown cancelled the request. That says nothing about the
			// server, so it neither sets the last error nor the error state.
			client.onBufferDrop(buf, client.LastHttpStatus.Load(), fmt.Errorf("%w: %w", errShutdownDeadline, err))
			return false
		}
		if response == nil {
			// The payload or request could not be built (e.g. no WriteLog
			// token), so nothing was sent; the error below says why.
			response = &add_events.AddEventsResponse{}
		}
		if errors.Is(err, errCannotCreatePayload) {
			// retrying cannot help, and it must not put the client into the
			// error state, which would reject every AddEvents (C5)
			if retryNum > 0 {
				// an earlier attempt of this buffer may have started the
				// error state; nothing is retried any more, so end it as
				// the backoff.Stop drop below does
				client.setLastErrorTimestamp(time.Time{})
			}
			client.onBufferDrop(buf, HttpErrorCannotProcess, err)
			return false
		}
		lastHttpStatus := uint32(0)
		if response.ResponseObj != nil && response.ResponseObj.StatusCode == http.StatusOK && isErrorBodyStatus(response.Status) {
			// The server answered, but did not accept the request. A
			// response with a ResponseObj comes with no err (apiCall).
			err = fmt.Errorf("%s: status %q, message %q", errMsgErrorStatusInBody, response.Status, truncateText(response.Message, 1000))
			if isServerErrorBodyStatus(response.Status) {
				lastHttpStatus = HttpErrorServerStatusInBody
			}
		}
		client.setLastError(err)
		if err != nil && response.ResponseObj == nil {
			client.Logger.Error("unable to send addEvents buffers", zap.Error(err))
			client.setLastErrorTimestamp(time.Now())
			if strings.Contains(err.Error(), errMsgUnableToSentRequest) {
				lastHttpStatus = HttpErrorCannotConnect
			} else {
				lastHttpStatus = HttpErrorCannotProcess
			}
			client.LastHttpStatus.Store(lastHttpStatus)
		}
		zaps := make([]zap.Field, 0)
		if response.ResponseObj != nil {
			zaps = append(
				zaps,
				zap.String("httpStatus", response.ResponseObj.Status),
				zap.Int("httpCode", response.ResponseObj.StatusCode),
			)
			if lastHttpStatus == 0 {
				lastHttpStatus = uint32(response.ResponseObj.StatusCode)
			}
			if isRetryableStatus(lastHttpStatus) {
				// A failure the server reports in a well-formed response has no
				// err, but it must still start the error state (C5): AddEvents
				// rejects batches until the retries succeed or give up. The
				// timestamp goes first, because isInErrorState reads it only
				// for a retryable status.
				client.setLastErrorTimestamp(time.Now())
			}
			client.LastHttpStatus.Store(lastHttpStatus)
		}

		zaps = append(
			zaps,
			zap.String("status", response.Status),
			zap.String("message", response.Message),
		)
		client.Logger.Debug(
			"Events were sent to DataSet",
			zaps...,
		)

		if isOkStatus(lastHttpStatus) && err == nil {
			// everything was fine, there is no need for retries
			client.statistics.BytesAPIAcceptedAdd(uint64(payloadLen))
			return true // exit loop (buffer sent)
		}

		backoffDelay := expBackoff.NextBackOff()
		client.Logger.Info("Backoff + Retries: ", zap.Int64("retryNum", retryNum), zap.Duration("backoffDelay", backoffDelay))
		if backoffDelay == backoff.Stop {
			// throw away the batch
			err = fmt.Errorf("max elapsed time expired %w", err)
			// Nothing is retried any more, so stop rejecting: the next batch
			// probes the server instead of waiting out another budget.
			client.setLastErrorTimestamp(time.Time{})
			client.onBufferDrop(buf, lastHttpStatus, err)
			return false // exit loop (failed to send buffer)
		}

		if isRetryableStatus(lastHttpStatus) {
			// check whether header is specified and get its value
			retryAfter, specified := client.getRetryAfter(
				response.ResponseObj,
				backoffDelay,
			)

			if specified {
				// retry after is specified, we should update
				// client state, so we do not send more requests

				client.setRetryAfter(retryAfter)
			}
			// Another sender may have been told to wait longer: the
			// Retry-After of the server holds for every session.
			if shared := client.RetryAfter(); shared.After(retryAfter) {
				retryAfter = shared
			}

			if !client.sleep(retryAfter, buf) {
				client.onBufferDrop(buf, lastHttpStatus, fmt.Errorf("%w: %w", errShutdownDeadline, err))
				return false
			}
		} else {
			err = fmt.Errorf("non recoverable error %w", err)
			client.onBufferDrop(buf, lastHttpStatus, err)
			return false // exit loop (failed to send buffer)
		}
		retryNum++
	}
}

func (client *DataSetClient) statisticsSweeper() {
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		client.logStatistics()
		select {
		case <-client.buffersProcessingDone:
			// Shutdown logs the statistics from here on
			return
		case <-ticker.C:
		}
	}
}

// sendJob is a buffer to send, and the gate of its session, which the
// sender releases when the buffer has been sent or dropped.
type sendJob struct {
	buf  *buffer.Buffer
	gate *sendGate
}

// sendGate makes the buffers of one session go out one at a time (D1). Its
// slot is full while a buffer of the session is in flight. It belongs to the
// session key, not to the session goroutine: a session can be purged with a
// buffer still in flight, and the session reopened for the same key must
// wait for that buffer too.
type sendGate struct {
	session string
	slot    chan struct{}
	// users counts the holder and the goroutines waiting for the slot; the
	// gate is removed from the map when it drops to 0
	users int
}

// gateFor returns the gate of session with one more user. The caller holds
// sendGatesMu.
func (client *DataSetClient) gateFor(session string) *sendGate {
	gate, ok := client.sendGates[session]
	if !ok {
		gate = &sendGate{session: session, slot: make(chan struct{}, 1)}
		client.sendGates[session] = gate
	}
	gate.users++
	return gate
}

// acquireSendGate waits until no buffer of session is in flight, and takes
// the slot for the next one.
func (client *DataSetClient) acquireSendGate(session string) *sendGate {
	client.sendGatesMu.Lock()
	gate := client.gateFor(session)
	client.sendGatesMu.Unlock()
	gate.slot <- struct{}{}
	return gate
}

// tryAcquireSendGate takes the slot for a buffer of session if none is in
// flight, and returns nil otherwise.
func (client *DataSetClient) tryAcquireSendGate(session string) *sendGate {
	client.sendGatesMu.Lock()
	defer client.sendGatesMu.Unlock()
	gate := client.gateFor(session)
	select {
	case gate.slot <- struct{}{}:
		return gate
	default:
		client.dropGateUser(gate)
		return nil
	}
}

// releaseSendGate frees the slot taken by acquireSendGate or
// tryAcquireSendGate.
func (client *DataSetClient) releaseSendGate(gate *sendGate) {
	<-gate.slot
	client.sendGatesMu.Lock()
	client.dropGateUser(gate)
	client.sendGatesMu.Unlock()
}

// dropGateUser removes one user of gate. The caller holds sendGatesMu.
func (client *DataSetClient) dropGateUser(gate *sendGate) {
	gate.users--
	if gate.users == 0 {
		delete(client.sendGates, gate.session)
	}
}

// mainLoop sends the buffers the sessions publish, each on its own goroutine,
// at most MaxParallelOutgoing at a time. A session publishes its next buffer
// only after its previous one was sent (D1, see sendGate), so the buffers in
// flight belong to different sessions. mainLoop returns once Shutdown has closed
// bufferChannel and every buffer it took has been sent or dropped.
func (client *DataSetClient) mainLoop() {
	defer close(client.mainLoopDone)
	var senders sync.WaitGroup
	defer senders.Wait()
	statsTicker := time.NewTicker(30 * time.Second)
	defer statsTicker.Stop()
	for {
		// Take a token before a buffer, so that a buffer leaves
		// bufferChannel only when it can be sent: with MaxParallelOutgoing 1
		// this is a loop that sends one buffer after the other.
		select {
		case client.bufferSendingSema <- struct{}{}:
		case <-statsTicker.C:
			client.logStatistics()
			continue
		}
		job, ok := client.nextJob(statsTicker)
		if !ok {
			return
		}
		senders.Add(1)
		go func() {
			defer senders.Done()
			client.callServer(job.buf)
			<-client.bufferSendingSema
			client.releaseSendGate(job.gate)
		}()
	}
}

// nextJob waits for the next buffer to send. It returns false when Shutdown
// has closed bufferChannel.
func (client *DataSetClient) nextJob(statsTicker *time.Ticker) (sendJob, bool) {
	for {
		select {
		case job, ok := <-client.bufferChannel:
			return job, ok
		case <-statsTicker.C:
			client.logStatistics()
		}
	}
}

func (client *DataSetClient) createBackOff(maxElapsedTime time.Duration) backoff.BackOff {
	return &backoff.ExponentialBackOff{
		InitialInterval:     client.Config.BufferSettings.RetryInitialInterval,
		RandomizationFactor: client.Config.BufferSettings.RetryRandomizationFactor,
		Multiplier:          client.Config.BufferSettings.RetryMultiplier,
		MaxInterval:         client.Config.BufferSettings.RetryMaxInterval,
		MaxElapsedTime:      maxElapsedTime,
		Stop:                backoff.Stop,
		Clock:               backoff.SystemClock,
	}
}

// Statistics returns statistics about events, buffers processing from the start time.
// It is never nil. Before the first buffer was sent its processing time is 0.
func (client *DataSetClient) Statistics() *statistics.ExportedStatistics {
	return client.statistics.Export(max(client.processingDuration(), 0))
}

// processingDuration is the time from the first received event to the last
// sent buffer. It is not positive until a buffer was sent.
func (client *DataSetClient) processingDuration() time.Duration {
	firstAt := time.Unix(0, client.firstReceivedAt.Load())
	lastAt := time.Unix(0, client.lastAcceptedAt.Load())
	return lastAt.Sub(firstAt)
}

func (client *DataSetClient) logStatistics() {
	// if nothing was processed, do not log statistics
	processingDur := client.processingDuration()
	if processingDur <= 0 {
		return
	}
	stats := client.statistics.Export(processingDur)

	a := stats.AddEvents
	client.Logger.Info(
		"Add Events' Stats:",
		zap.Uint64("entered", a.Entered()),
		zap.Uint64("exited", a.Exited()),
		zap.Uint64("waiting", a.Waiting()),
		zap.Float64("processingS", a.ProcessingTime().Seconds()),
		zap.Duration("processing", a.ProcessingTime()),
	)

	// log events stats
	e := stats.Events
	client.Logger.Info(
		"Events' Queue Stats:",
		zap.Uint64("processed", e.Processed()),
		zap.Uint64("enqueued", e.Enqueued()),
		zap.Uint64("dropped", e.Dropped()),
		zap.Uint64("broken", e.Broken()),
		zap.Uint64("waiting", e.Waiting()),
		zap.Float64("successRate", e.SuccessRate()),
		zap.Float64("processingS", e.ProcessingTime().Seconds()),
		zap.Duration("processing", e.ProcessingTime()),
	)

	b := stats.Buffers
	client.Logger.Info(
		"Buffers' Queue Stats:",
		zap.Uint64("processed", b.Processed()),
		zap.Uint64("enqueued", b.Enqueued()),
		zap.Uint64("dropped", b.Dropped()),
		zap.Uint64("broken", b.Broken()),
		zap.Uint64("waiting", b.Waiting()),
		zap.Float64("successRate", b.SuccessRate()),
		zap.Float64("processingS", b.ProcessingTime().Seconds()),
		zap.Duration("processing", b.ProcessingTime()),
	)

	// log transferred stats
	mb := float64(1024 * 1024)
	t := stats.Transfer
	client.Logger.Info(
		"Transfer Stats:",
		zap.Float64("bytesSentMB", float64(t.BytesSent())/mb),
		zap.Float64("bytesAcceptedMB", float64(t.BytesAccepted())/mb),
		zap.Float64("throughputMBpS", t.ThroughputBpS()/mb),
		zap.Uint64("buffersProcessed", t.BuffersProcessed()),
		zap.Float64("perBufferMB", t.AvgBufferBytes()/mb),
		zap.Float64("successRate", t.SuccessRate()),
		zap.Float64("processingS", t.ProcessingTime().Seconds()),
		zap.Duration("processing", t.ProcessingTime()),
	)

	// log session stats
	s := stats.Sessions
	client.Logger.Info(
		"Sessions Stats:",
		zap.Uint64("sessionsOpened", s.SessionsOpened()),
		zap.Uint64("sessionsClosed", s.SessionsClosed()),
		zap.Uint64("sessionsActive", s.SessionsActive()),
		zap.Uint64("sessionInfoTrimmed", s.SessionInfoTrimmed()),
	)
}

// publishBuffer hands buf to mainLoop. gate is the slot of buf's session,
// which the sender releases when buf has been sent or dropped.
func (client *DataSetClient) publishBuffer(buf *buffer.Buffer, gate *sendGate) {
	client.Logger.Debug("publishing buffer", buf.ZapStats()...)

	// publish buffer so it can be sent
	client.statistics.BuffersEnqueuedAdd(+1)
	client.statistics.EventsProcessedAdd(uint64(buf.CountEvents()))
	client.bufferChannel <- sendJob{buf: buf, gate: gate}
}

// Exporter rejects handling of incoming batches if is in error state
func (client *DataSetClient) isInErrorState() (bool, error) {
	// In case one of session failed (with retryable status) to send request (batch of event to DataSet), client retries sending this request. Unless retry attempts timed out
	if isRetryableStatus(client.LastHttpStatus.Load()) && !client.isLastRetryableErrorTimedOut() {
		err := client.LastError()
		if err != nil {
			return true, fmt.Errorf("rejecting - Last HTTP request contains an error: %w", err)
		} else {
			return true, fmt.Errorf("rejecting - Last HTTP request had retryable status")
		}
	}

	// DataSet can limit rate using RetryAfter header. In such case client rejects incoming events
	if client.RetryAfter().After(time.Now()) {
		return true, fmt.Errorf("rejecting - should retry after %s", client.RetryAfter().Format(time.RFC1123))
	}

	return false, nil
}

func (client *DataSetClient) getRetryAfter(response *http.Response, def time.Duration) (time.Time, bool) {
	if response == nil {
		return time.Now().Add(def), false
	}
	after := response.Header.Get("Retry-After")

	// if it's not specified, return default
	if len(after) == 0 {
		return time.Now().Add(def), false
	}

	// The value comes from the server or anything on the path to it, and
	// AddEvents rejects every batch until then. Keep it between now and
	// RetryMaxElapsedTime, after which the buffer would be dropped anyway.
	now := time.Now()
	maxWait := client.Config.BufferSettings.RetryMaxElapsedTime
	clamp := func(t time.Time) time.Time {
		if t.Before(now) {
			return now
		}
		if t.After(now.Add(maxWait)) {
			return now.Add(maxWait)
		}
		return t
	}

	// it is specified in seconds?
	afterS, errS := strconv.ParseInt(after, 10, 64)
	if errS == nil {
		// compare in seconds, so that a huge value cannot overflow Duration
		if afterS <= 0 {
			return now, true
		}
		if afterS > int64(maxWait/time.Second) {
			return now.Add(maxWait), true
		}
		return clamp(now.Add(time.Duration(afterS) * time.Second)), true
	}

	// https://developer.mozilla.org/en-US/docs/Web/HTTP/Headers/Date
	afterT, errT := time.Parse(time.RFC1123, after)
	if errT == nil {
		return clamp(afterT), true
	}

	client.Logger.Warn(
		"Illegal value of Retry-After, using default",
		zap.String("retryAfter", after),
		zap.Duration("default", def),
		zap.Error(errS),
		zap.Error(errT),
	)

	return time.Now().Add(def), false
}

// sleepDuration is how long to wait at now for retryAfter, never negative.
func sleepDuration(retryAfter, now time.Time) time.Duration {
	// An integer Retry-After is already turned into now+N seconds, so the
	// deadline needs no rounding: rounding now down would lengthen every
	// wait by the part of the second that has already passed.
	if d := retryAfter.Sub(now); d > 0 {
		return d
	}
	return 0
}

// sleep waits until retryAfter on the sending goroutine. It returns false,
// at once, when Shutdown cancels sendCtx before then.
func (client *DataSetClient) sleep(retryAfter time.Time, buffer *buffer.Buffer) bool {
	sleepFor := sleepDuration(retryAfter, time.Now())
	client.Logger.Info(
		"RetryAfter is in the future, waiting...",
		zap.Duration("sleepFor", sleepFor),
		zap.String("bufferSession", buffer.Session),
		zap.String("bufferUuid", buffer.Id.String()),
	)
	if sleepFor <= 0 {
		return client.sendCtx.Err() == nil
	}
	timer := time.NewTimer(sleepFor)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-client.sendCtx.Done():
		return false
	}
}

func (client *DataSetClient) LastError() error {
	client.lastErrorMu.RLock()
	defer client.lastErrorMu.RUnlock()
	return client.lastError
}

func (client *DataSetClient) setLastError(err error) {
	client.lastErrorMu.Lock()
	defer client.lastErrorMu.Unlock()
	client.lastError = err
}

func (client *DataSetClient) RetryAfter() time.Time {
	client.retryAfterMu.RLock()
	defer client.retryAfterMu.RUnlock()
	return client.retryAfter
}

func (client *DataSetClient) setRetryAfter(t time.Time) {
	client.retryAfterMu.Lock()
	defer client.retryAfterMu.Unlock()
	client.retryAfter = t
}

func (client *DataSetClient) onBufferDrop(buf *buffer.Buffer, status uint32, err error) {
	client.statistics.BuffersDroppedAdd(1)
	// publishBuffer counted these events as processed, but they are lost
	client.statistics.EventsMoveProcessedToDropped(uint64(buf.CountEvents()))
	client.Logger.Error(
		"Dropping buffer",
		buf.ZapStats(
			zap.Uint32("httpStatus", status),
			zap.Error(err),
		)...,
	)
}

func (client *DataSetClient) setLastErrorTimestamp(timestamp time.Time) {
	client.lastErrorMu.Lock()
	defer client.lastErrorMu.Unlock()
	client.lastErrorTs = timestamp
}

func (client *DataSetClient) lastErrorTimestamp() time.Time {
	client.lastErrorMu.RLock()
	defer client.lastErrorMu.RUnlock()
	return client.lastErrorTs
}

func (client *DataSetClient) isLastRetryableErrorTimedOut() bool {
	return client.lastErrorTimestamp().Add(client.Config.BufferSettings.RetryMaxElapsedTime).Before(time.Now())
}

func (client *DataSetClient) ServerHost() string {
	return client.serverHost
}

// onSessionRejected runs on the session manager's goroutine for an event that
// would open a session above MaxSessions. It drops the event and warns at most
// once a minute, because the senders choose how many sessions there are.
func (client *DataSetClient) onSessionRejected(_ string, _ interface{}) {
	client.statistics.EventsDroppedAdd(1)
	now := int64(client.sessionClock())
	last := client.sessionRejectedWarnAt.Load()
	if now-last < int64(time.Minute) || !client.sessionRejectedWarnAt.CompareAndSwap(last, now) {
		return
	}
	client.Logger.Warn(
		"Too many sessions, dropping events for new sessions",
		// the key is left out: it is built from sender-controlled values
		zap.Int("maxSessions", client.Config.BufferSettings.EffectiveMaxSessions()),
	)
}

// onSessionManagerClosed is called for an event published after Shutdown
// closed the session manager, by an AddEvents that passed the finished check
// just before, or one the manager was still handing to a busy session. The
// event is dropped and counted; AddEvents reports it, see sessionsClosed.
func (client *DataSetClient) onSessionManagerClosed(_ string, _ interface{}) {
	client.statistics.EventsDroppedAdd(1)
}

// httpClient is the client that sends the requests. A DataSetClient built
// without NewClient has no redirectClient and sends through Client.
func (client *DataSetClient) httpClient() *http.Client {
	if client.redirectClient != nil {
		return client.redirectClient
	}
	return client.Client
}
