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

// Package journal is how the module tells of errors and bans, so that every one
// can be found afterwards and traced to its cause. It writes no files: the events
// go to a function of the user, see Sink.
//
// The rules:
//
//   - An event is written once, by the one who knows all about it. Packages
//     that only return errors, such as wire, write nothing.
//   - The names of events and attributes are the constants below. People search
//     for them, so they do not change without need.
//   - The logger comes from above, with the venue and the host in it already.
//     There is no global one.
//   - All times are in UTC, whatever the time zone of the machine is. The time
//     of a record is by the clock of the machine, which may be wrong. The time
//     of the exchange, if known, is the attribute Server.
//   - What a record holds must not change afterwards: copy a message that is
//     valid only during a callback.
package journal

import (
	"context"
	"fmt"
	"log"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"
)

// Events.
const (
	Banned     = "banned"            // ERROR: status 418
	BadFormat  = "unexpected format" // ERROR: the exchange has sent what we cannot read
	BadLimit   = "limit not told"    // ERROR: the exchange does not tell a limit, or tells nonsense; the last one that we know stays in force
	FileFailed = "file failed"       // ERROR: a file could not be read or written
	TooMany    = "too many requests" // WARN: status 429
	Refused    = "refused"           // WARN: any other error of the exchange
	NoConnect  = "cannot connect"    // WARN
	Lost       = "connection lost"   // WARN
	Gap        = "data gap"          // WARN: some events of a stream are missing
	Unfamiliar = "unknown value"     // WARN: a field has a value that we do not know; the event is given out
	Reserve    = "reserve used"      // WARN: a request went the other way, by WS-API
	Unknown    = "unknown limit"     // WARN: the exchange has a limit that we do not count
	Limits     = "limits loaded"     // INFO: a pool is open
	Changed    = "exchange changed"  // INFO: a weight or a limit
	Connected  = "connected"         // INFO
	Replacing  = "replacing"         // INFO: a new connection is opened next to a good one
	Load       = "load"              // INFO: a burst has begun or ended, or the machine is short of something
	Moved      = "moved"             // INFO: a stream is on another connection now
	NotMoved   = "move failed"       // WARN: it is not, and stays where it was
	Dropped    = "move dropped"      // INFO: a move that had failed is not needed any more
	Overdue    = "action overdue"    // WARN: somebody has not told the conductor that it is done
	Mute       = "mute stream"       // WARN: one address of the exchange does not send a stream, and the other does
	Resent     = "subscribed again"  // WARN: the exchange had lost a subscription
	Restarted  = "numbers restarted" // WARN: the exchange has started to number the events of a stream anew
	Split      = "socket split"      // WARN: a connection has shown that it can carry only so many streams
	Polled     = "polled"            // INFO: what a queue of requests has done in an hour
	Missing    = "data missing"      // WARN: the exchange has not told in time what it should have
	Refilled   = "gap refilled"      // INFO: the trades of a gap have been asked for
	Outdated   = "old snapshot"      // WARN: an order book of the exchange does not go together with the changes
	Withheld   = "stream withheld"   // ERROR: the exchange has new data and does not send it; another stream takes its place
	Returned   = "stream is back"    // INFO: and that one is not needed any more
	Overflow   = "events left out"   // WARN: whoever takes the events is too slow
	Request    = "request"           // DEBUG: every request
)

// Attributes. The first group tells events with one name apart.
const (
	Venue  = "venue"
	Host   = "host"
	Pool   = "pool"
	Call   = "call"
	Stream = "stream"
	File   = "file"
	Action = "action" // "read" or "write" of a file
	Path   = "path"
	Code   = "code"
	Reason = "reason" // why, in a word or two that do not vary

	Status   = "status"
	Text     = "text"   // what the exchange says
	Server   = "server" // the time of the exchange
	Err      = "err"
	Repeated = "repeated" // how many records like this one have been left out
)

var apart = []string{Venue, Host, Pool, Call, Stream, File, Action, Path, Code, Reason}

// interval is how often a warning or an error may be repeated.
const interval = time.Minute

// New prepares the logger of a user for the module; nil is slog.Default.
//
// If the program has not set slog.Default, records go where package log writes,
// as text: the handler that slog starts with takes the time from package log,
// in the time zone of the machine.
//
// A warning or an error that comes again and again is written at once and then
// once a minute, with the number of those left out: a stream whose format has
// changed would write thousands a second. Bans and status 429 are always
// written.
func New(user *slog.Logger) *slog.Logger {
	if user == nil {
		user = slog.Default()
	}
	if _, ok := user.Handler().(*handler); ok {
		return user
	}
	next := user.Handler()
	if fmt.Sprintf("%T", next) == "*slog.defaultHandler" { // the type has no other name outside slog
		next = slog.NewTextHandler(log.Writer(), nil)
	}
	return slog.New(&handler{next: next, repeats: &repeats{seen: map[string]*repeat{}}})
}

type handler struct {
	next    slog.Handler
	key     string // the attributes from With that tell events apart
	grouped bool   // the attributes are in a group now, so their names mean something else
	*repeats
}

func (h *handler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.next.Enabled(ctx, level)
}

func (h *handler) WithAttrs(attrs []slog.Attr) slog.Handler {
	c := *h
	c.next = h.next.WithAttrs(attrs)
	if !h.grouped {
		for _, a := range attrs {
			c.key += keyOf(a)
		}
	}
	return &c
}

func (h *handler) WithGroup(name string) slog.Handler {
	c := *h
	c.next = h.next.WithGroup(name)
	c.grouped = c.grouped || name != ""
	return &c
}

func (h *handler) Handle(ctx context.Context, r slog.Record) error {
	r.Time = r.Time.UTC()
	if r.Level < slog.LevelWarn || r.Message == Banned || r.Message == TooMany {
		return h.next.Handle(ctx, r)
	}
	var key strings.Builder
	key.WriteString(r.Message)
	key.WriteString(h.key)
	if !h.grouped {
		r.Attrs(func(a slog.Attr) bool {
			key.WriteString(keyOf(a))
			return true
		})
	}
	if h.again(key.String(), h.next, r) {
		return nil
	}
	return h.next.Handle(ctx, r)
}

func keyOf(a slog.Attr) string {
	if !slices.Contains(apart, a.Key) {
		return ""
	}
	return "\x00" + a.Key + "\x00" + a.Value.String()
}

// repeats is the warnings and errors of the last minute.
type repeats struct {
	mu   sync.Mutex
	seen map[string]*repeat
}

type repeat struct {
	left int // records left out since the last one written
	last slog.Record
	next slog.Handler // of the last
}

// again reports whether there has been such a record within the interval, and
// remembers r.
func (s *repeats) again(key string, next slog.Handler, r slog.Record) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e := s.seen[key]; e != nil {
		e.left++
		e.last, e.next = r.Clone(), next
		return true
	}
	s.seen[key] = &repeat{}
	time.AfterFunc(interval, func() { s.flush(key) })
	return false
}

// flush writes the last of the records that have been left out, if any, and
// goes on for another interval.
func (s *repeats) flush(key string) {
	s.mu.Lock()
	e := s.seen[key]
	if e == nil { // it was the end
		s.mu.Unlock()
		return
	}
	left, last, next := e.left, e.last, e.next
	if left == 0 {
		delete(s.seen, key)
		s.mu.Unlock()
		return
	}
	*e = repeat{}
	time.AfterFunc(interval, func() { s.flush(key) })
	s.mu.Unlock()

	write(next, last, left)
}

// end writes at once what would have to wait.
func (s *repeats) end() {
	s.mu.Lock()
	seen := s.seen
	s.seen = map[string]*repeat{}
	s.mu.Unlock()
	for _, key := range slices.Sorted(maps.Keys(seen)) {
		if e := seen[key]; e.left > 0 {
			write(e.next, e.last, e.left)
		}
	}
}

func write(next slog.Handler, last slog.Record, left int) {
	last.AddAttrs(slog.Int(Repeated, left))
	// The logger has nobody to tell of an error, and neither do we.
	_ = next.Handle(context.Background(), last)
}
