// Copyright 2026 Vasiliy Vdovin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package wire

import (
	"bytes"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/stamp"
)

// Error is a refusal of the exchange.
type Error struct {
	Status int    // of HTTP and WS-API; 0 on a stream connection, which has none
	Code   int    // -1121
	Msg    string // "Invalid symbol."; empty if the reply is not from the API but, say, a page of a proxy

	server, until stamp.Time    // what it says of the time now and of when to come again; 0: nothing
	unit          time.Duration // the precision of server
}

var (
	// ErrArgument: the exchange would refuse such a request, so it has not been
	// sent. A refusal has its weight, too.
	ErrArgument = errors.New("binance: wrong argument")

	// ErrNoReply is what a TransportError has if nothing has gone wrong but
	// that there was no reply in time.
	ErrNoReply = errors.New("timeout")
)

// TransportError: there is no reply. The connection could not be opened, broke,
// or was silent for too long, and so did the second one.
type TransportError struct {
	Err error // of the connection, the last one
}

func (e *TransportError) Error() string { return "binance: no reply: " + e.Err.Error() }
func (e *TransportError) Unwrap() error { return e.Err }

func (e *Error) Error() string {
	switch {
	case e.Msg == "" && e.Code == 0:
		return fmt.Sprintf("binance: status %d", e.Status)
	case e.Status == 0:
		return fmt.Sprintf("binance: %s (code %d)", e.Msg, e.Code)
	default:
		return fmt.Sprintf("binance: %s (code %d, status %d)", e.Msg, e.Code, e.Status)
	}
}

// Name returns an error unless there is a value: a symbol or a pair.
func Name(what, value string) error {
	if value == "" {
		return fmt.Errorf("%w: no %s", ErrArgument, what)
	}
	return nil
}

// Limit returns an error unless n, how many records to return, is from 1 to
// most.
func Limit(n, most int) error {
	if n < 1 || n > most {
		return fmt.Errorf("%w: limit %d, may be from 1 to %d", ErrArgument, n, most)
	}
	return nil
}

// Response reads what a reply of REST, or a refusal of a WebSocket handshake,
// says about the limits, and the error unless the status is 2xx or 101. header returns
// a header by its name, as the method Header of rscl.Response does.
//
// The end of a ban comes in the header Retry-After, or in the text of the
// error: the documentation of Spot promises both, that of futures the text.
func Response(status int, header func(name string) (string, bool), body []byte) (pool.Reply, *Error) {
	p := limitsOf(status, header)
	if status == http.StatusSwitchingProtocols || status >= 200 && status < 300 {
		return p, nil
	}
	e := parseError(status, body)
	p.RetryAt, p.Code, p.Text = e.until, e.Code, e.Msg
	return p, e
}

// Again reports whether the same request may succeed over another connection:
// there was no reply, or the exchange does not work, status 5xx and 403.
func Again(err error) bool {
	if e, ok := errors.AsType[*Error](err); ok {
		return e.Status >= 500 || e.Status == http.StatusForbidden
	}
	_, ok := errors.AsType[*TransportError](err)
	return ok
}

// Limited reports whether the refusal is about the limits, status 429 or 418.
// Package pool writes those to the log.
func (e *Error) Limited() bool {
	return e.Status == http.StatusTooManyRequests || e.Status == http.StatusTeapot
}

func parseError(status int, body []byte) *Error {
	var r Reader
	r.Reset(body)
	e := r.error()
	if r.End() != nil {
		e = &Error{}
	}
	e.Status = status
	return e
}

var (
	errorFields = Need("code", "msg").May("data")
	retryFields = new(Fields).May("serverTime", "retryAfter")
)

// error reads {"code":…,"msg":…}.
func (r *Reader) error() *Error {
	e := &Error{}
	for name := range r.Object(errorFields) {
		switch name {
		case "code":
			e.Code = int(r.Int())
		case "msg":
			e.Msg = string(r.Text())
			if e.until.IsZero() {
				e.until = bannedUntil(e.Msg)
			}
		case "data": // depends on the code
			if r.dec.PeekKind() != '{' {
				continue
			}
			for name := range r.Object(retryFields) {
				switch name {
				case "serverTime":
					e.server, e.unit = r.moment()
				case "retryAfter":
					e.until, _ = r.moment()
				}
			}
		}
	}
	return e
}

// bannedUntil finds the end of a ban in the text of an error: "Way too many
// requests; IP banned until 1659146400000." It returns 0 if there is none.
func bannedUntil(msg string) stamp.Time {
	_, rest, ok := strings.Cut(msg, "banned until ")
	if !ok {
		return 0
	}
	end := strings.IndexFunc(rest, func(c rune) bool { return c < '0' || c > '9' })
	if end < 0 {
		end = len(rest)
	}
	n, err := strconv.ParseInt(rest[:end], 10, 64)
	if err != nil {
		return 0
	}
	until, _, err := moment(n)
	if err != nil {
		return 0
	}
	return until
}

// moment takes a time that is in milliseconds or in microseconds. The
// documentation of Spot does not say in which a refusal is on a connection that
// has asked for microseconds, and only a ban would show it. In milliseconds
// numbers so large are of the year 5138.
func moment(n int64) (stamp.Time, time.Duration, error) {
	const micro = 1e14
	if n >= micro {
		t, err := stamp.Micro(n)
		return t, time.Microsecond, err
	}
	t, err := stamp.Milli(n)
	return t, time.Millisecond, err
}

func (r *Reader) moment() (stamp.Time, time.Duration) {
	n := r.Int()
	if r.err != nil {
		return 0, 0
	}
	t, unit, err := moment(n)
	if err != nil {
		r.fail(err)
	}
	return t, unit
}

// Message is what comes on a connection of streams: an event, or the answer to
// a request such as SUBSCRIBE.
type Message struct {
	Stream []byte // "btcusdt@trade"; empty on a connection of one stream, /ws/<stream>
	Data   []byte // the event, for the Reader of its package; nil in an answer

	Answer bool
	ID     int64  // of the request; 0 if the exchange could not read it
	Result []byte // null for SUBSCRIBE
	Err    *Error
}

var messageFields = new(Fields).May("stream", "data", "result", "id", "error", "code", "msg")

// Message reads the envelope of msg. The parts of the result are parts of msg.
// The Reader is free for the event after that.
func (r *Reader) Message(msg []byte) (Message, error) {
	if len(msg) > 0 && msg[0] == '[' { // an event of /ws/!miniTicker@arr
		return Message{Data: msg}, nil
	}
	var m Message
	r.Reset(msg)
	for name := range r.Object(messageFields) {
		switch name {
		case "stream":
			m.Stream = r.Text()
		case "data":
			m.Data = r.Raw()
		case "result":
			m.Answer, m.Result = true, r.Raw()
		case "id":
			m.ID = r.id()
		case "error":
			m.Answer = true
			m.Err = r.error()

		// The documentation of Spot shows errors without the "error" around.
		case "code":
			m.Answer = true
			m.refuse().Code = int(r.Int())
		case "msg":
			m.Answer = true
			m.refuse().Msg = string(r.Text())
		}
	}
	switch {
	case m.Answer:
	case m.Data == nil && m.Stream == nil:
		m.Data = msg
	case m.Data == nil:
		r.failAt("/data", errMissing)
	}
	if err := r.End(); err != nil {
		return Message{}, err
	}
	return m, nil
}

var (
	eventStart = []byte(`{"stream":"`)
	eventData  = []byte(`","data":`)
)

// Event takes an event out of an envelope that looks exactly as the exchange
// makes it, {"stream":"btcusdt@trade","data":…}, without parsing it. Data is
// not checked: the Reader of the event does that. If the envelope looks
// different, or more has been put in it after the data, that is for Message.
func Event(msg []byte) (stream, data []byte, ok bool) {
	rest, ok := bytes.CutPrefix(msg, eventStart)
	if !ok {
		return nil, nil, false
	}
	end := bytes.IndexByte(rest, '"')
	if end < 0 || !bytes.HasPrefix(rest[end:], eventData) || rest[len(rest)-1] != '}' {
		return nil, nil, false
	}
	stream = rest[:end]
	if bytes.IndexByte(stream, '\\') >= 0 {
		return nil, nil, false
	}
	return stream, rest[end+len(eventData) : len(rest)-1], true
}

func (m *Message) refuse() *Error {
	if m.Err == nil {
		m.Err = &Error{}
	}
	return m.Err
}

// id reads the id of a request: ours are numbers from 1 on. It is null if the
// exchange could not read the request.
func (r *Reader) id() int64 {
	if r.Null() {
		return 0
	}
	return r.Int()
}

// Reply is what comes on a connection to WS-API.
type Reply struct {
	ID     int64 // of the request; 0 if the exchange could not read it
	Result []byte
	Err    *Error

	Pool   pool.Reply    // for Ticket.Done
	Limits []pool.Window // the limits, if the reply tells

	Event []byte // not a reply but an event of the connection, such as serverShutdown
}

var replyFields = new(Fields).May("id", "status", "result", "error", "rateLimits", "event")

// Reply reads the envelope of msg. The parts of the result are parts of msg.
//
// Even with an error Reply.Pool has what could be read: the pool must hear of
// 429 and 418 whatever happens to the rest.
func (r *Reader) Reply(msg []byte) (Reply, error) {
	var p Reply
	r.Reset(msg)
	for name := range r.Object(replyFields) {
		switch name {
		case "id":
			p.ID = r.id()
		case "status":
			p.Pool.Status = int(r.Int())
		case "result":
			p.Result = r.Raw()
		case "error":
			p.Err = r.error()
			p.Pool.RetryAt, p.Pool.Code, p.Pool.Text = p.Err.until, p.Err.Code, p.Err.Msg
			if p.Pool.Server = p.Err.server; !p.Pool.Server.IsZero() {
				p.Pool.Unit = p.Err.unit
			}
		case "rateLimits":
			p.Limits, p.Pool.Used = r.RateLimits()
		case "event":
			p.Event = r.Raw()
		}
	}
	if p.Err != nil {
		p.Err.Status = p.Pool.Status
	}
	if p.Pool.Status == 0 && p.Event == nil {
		r.failAt("/status", errMissing)
	}
	return p, r.End()
}

var timeFields = Need("serverTime")

// ServerTime reads the result of the method time, and what the precision of it
// is.
func (r *Reader) ServerTime() (t stamp.Time, unit time.Duration) {
	for range r.Object(timeFields) {
		t, unit = r.moment()
	}
	return t, unit
}

// Request makes a message for the exchange: SUBSCRIBE with a list of streams,
// or a method of WS-API with its parameters. id is from 1 on.
func Request(id int64, method string, params any) ([]byte, error) {
	return json.Marshal(struct {
		ID     int64  `json:"id"`
		Method string `json:"method"`
		Params any    `json:"params,omitzero"`
	}{id, method, params})
}
