// Copyright 2026 Vasiliy Vdovin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package journal

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"
)

// Event is a record of the log as it goes to the user of the module: an error, a
// warning, or, at Info, something worth knowing. What to do with it, write it to
// a file, count it, call somebody, is up to him.
type Event struct {
	Time  time.Time   // UTC, by the clock of the machine
	Level slog.Level  // slog.LevelError, LevelWarn, LevelInfo; LevelDebug is every request
	Name  string      // one of the events above: "connection lost"
	Attrs []slog.Attr // what it is about: "host", "stream", "err"
}

// Record is the event for a slog.Handler, for whoever wants to have it in a log
// of slog.
func (e Event) Record() slog.Record {
	r := slog.NewRecord(e.Time, e.Level, e.Name, 0)
	r.AddAttrs(e.Attrs...)
	return r
}

// String is the event on one line: "WARN connection lost host=stream reason=broken".
func (e Event) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "%v %s", e.Level, e.Name)
	for _, a := range e.Attrs {
		text := a.Value.String()
		if text == "" || strings.ContainsAny(text, " \"=\n") {
			text = fmt.Sprintf("%q", text)
		}
		fmt.Fprintf(&b, " %s=%s", a.Key, text)
	}
	return b.String()
}

// most is how many events wait at most for a user who is slow. The next ones are
// left out, and he is told how many.
const most = 10000

// Sink gives the events of a log to a function.
type Sink struct {
	f     func(Event)
	level slog.Level
	done  sync.WaitGroup

	repeats *repeats // records that wait to be joined; nil: there are none

	mu     sync.Mutex
	news   sync.Cond
	queue  []Event
	left   int // events left out
	closed bool
}

// NewSink starts a sink for events of level and above. f gets them one by one, in
// order, on a goroutine of its own: however slow it is, nothing else waits for it.
func NewSink(level slog.Level, f func(Event)) *Sink {
	s := &Sink{f: f, level: level}
	s.news.L = &s.mu
	s.done.Go(s.run)
	return s
}

// Open returns a logger for a part of the module whose user takes the events with
// f, and what to close after everything else. If f is nil, there is nothing to
// close: the records go to slog.Default.
func Open(level slog.Level, f func(Event)) (*slog.Logger, *Sink) {
	if f == nil {
		return New(nil), nil
	}
	s := NewSink(level, f)
	l := New(s.Logger())
	s.repeats = l.Handler().(*handler).repeats
	return l, s
}

// Logger returns a logger whose records go to the sink.
func (s *Sink) Logger() *slog.Logger { return slog.New(&sinkHandler{sink: s}) }

// Close waits until f has got all that has happened before it. What happens
// later is dropped.
func (s *Sink) Close() {
	if s.repeats != nil {
		s.repeats.end()
	}
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	s.news.Signal()
	s.done.Wait()
}

func (s *Sink) run() {
	for {
		s.mu.Lock()
		for len(s.queue) == 0 && !s.closed {
			s.news.Wait()
		}
		queue, left := s.queue, s.left
		s.queue, s.left = nil, 0
		s.mu.Unlock()
		if len(queue) == 0 {
			return
		}
		for _, e := range queue {
			s.f(e)
		}
		if left > 0 {
			s.f(Event{Time: time.Now().UTC(), Level: slog.LevelWarn, Name: Overflow, Attrs: []slog.Attr{slog.Int("events", left)}})
		}
	}
}

func (s *Sink) add(e Event) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.closed:
	case len(s.queue) >= most:
		s.left++
	default:
		s.queue = append(s.queue, e)
		s.news.Signal()
	}
}

// sinkHandler is a slog.Handler that makes an Event of every record.
type sinkHandler struct {
	sink  *Sink
	attrs []slog.Attr
	group string // of the attributes to come: "a.b."
}

func (h *sinkHandler) Enabled(_ context.Context, level slog.Level) bool { return level >= h.sink.level }

func (h *sinkHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	c := *h
	c.attrs = slices.Concat(h.attrs, h.named(attrs))
	return &c
}

func (h *sinkHandler) WithGroup(name string) slog.Handler {
	c := *h
	if name != "" {
		c.group += name + "."
	}
	return &c
}

func (h *sinkHandler) named(attrs []slog.Attr) []slog.Attr {
	attrs = slices.Clone(attrs)
	for i := range attrs {
		attrs[i].Key = h.group + attrs[i].Key
	}
	return attrs
}

func (h *sinkHandler) Handle(_ context.Context, r slog.Record) error {
	var attrs []slog.Attr
	r.Attrs(func(a slog.Attr) bool {
		a.Value = a.Value.Resolve() // now, not when somebody reads it
		attrs = append(attrs, a)
		return true
	})
	h.sink.add(Event{Time: r.Time.UTC(), Level: r.Level, Name: r.Message, Attrs: slices.Concat(h.attrs, h.named(attrs))})
	return nil
}
