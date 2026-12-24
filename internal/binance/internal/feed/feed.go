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

// Package feed brings the streams of one type, such as the trades of all
// symbols, in two copies each and without a loss as long as one copy lives.
//
// The unit is a stream: one symbol, one type. A Feed spreads its streams over
// connections, sockets for short: busy ones get a socket of their own, quiet
// ones share. A socket carries one type and one copy of each of its streams;
// the second copies start minutes after the first ones, on sockets of their
// own. What the copies bring is joined into one stream in order and without
// repeats, see stream.
//
// If the exchange has two addresses for the same data, the first copies come
// from the one and the second ones from the other, so that a failure of either
// address leaves one copy. When an address does not work, its copies come from
// the other until it does.
//
// So nothing here has to be done in a hurry or at the risk of the data. A
// stream moves to another socket by getting one more copy there, and only when
// that works the old one goes. A connection is replaced in the same way.
//
// # Who does what
//
// One goroutine, the dispatcher, owns the layout: which stream is on which
// socket. Others do not touch it but send the dispatcher a letter, a function
// to run, and never wait for it; and it never waits for the network, for a
// callback of the user or for the lock of a stream. The goroutine of a socket
// reads its messages, finds the stream in a table that the dispatcher has made
// for it, and gives the event out under the lock of the stream.
package feed

import (
	"bytes"
	"log"
	"log/slog"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pequin/wscl"

	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/binance/internal/session"
	"github.com/pequin/exmd/internal/binance/internal/wire"
	"github.com/pequin/exmd/internal/conductor"
	"github.com/pequin/exmd/internal/journal"
	"github.com/pequin/exmd/internal/market"
)

// Kind is what is special about a type of streams.
type Kind[E any] struct {
	Suffix string // "@trade": the name of a stream is its symbol in lower case and this

	// Name makes the name of a stream in another way. nil: as Suffix tells.
	Name func(symbol string) string

	// Read reads an event. e is the last one that was read, and all of it must
	// be set anew; its slices may be used again.
	Read func(r *wire.Reader, symbol string, e *E)

	// Order tells the place of an event in its stream.
	Order func(e *E) Order

	// Key finds Order.Last in the text of an event without parsing it, so that
	// repeats, which are half of all messages, cost little. It says no if it is
	// not sure. nil: never sure. Number makes one.
	Key func(data []byte) (last int64, ok bool)

	// Newest: only the newest event matters, that of each Lane, and those that
	// are missing do not. An event counts as newer if its number is higher by
	// Apart at least; 0 is taken for 1.
	Newest bool
	Apart  int64

	// Silent: the stream may be silent for weeks, so that a hole would not show
	// in time. Whenever there was no copy for a while, and at the beginning, the
	// user is told with a Gap whose Next is 0.
	Silent bool

	PerSocket int // how many streams share a socket at most
}

// Order is what an event covers, by the numbers of the exchange: from First to
// Last. Prev is the Last of the event before it if the exchange tells that, else
// 0; then First follows the Last before it.
//
// Lane is for streams that are several in one, of a kind without a Key: every
// lane has numbers of its own, and its events are not newer or older than those
// of others. A Gap is that of a lane and has its name for a Symbol. What was
// before the first event of a lane, nobody knows.
//
// Void: the event has a number and nothing else. It counts, but is not given
// out.
type Order struct {
	First, Last, Prev int64
	Lane              string
	Void              bool
}

// Number returns a Key that takes the first field with this name whose value is
// a whole number without quotes. unit is what a one of it is in Order.Last.
func Number(field string, unit int64) func(data []byte) (int64, bool) {
	start := []byte(`"` + field + `":`)
	return func(data []byte) (n int64, ok bool) {
		_, after, ok := bytes.Cut(data, start)
		if !ok {
			return 0, false
		}
		for i, c := range after {
			switch {
			case c >= '0' && c <= '9' && i < 18:
				n = n*10 + int64(c-'0')
			case i > 0 && (c == ',' || c == '}') && n <= math.MaxInt64/unit:
				return n * unit, true
			default:
				return 0, false
			}
		}
		return 0, false
	}
}

// Config is what a Feed is made of.
type Config struct {
	Host, URL string            // as in session.Config, for the first copies
	Second    session.Address   // for the second copies; zero: the same
	Set       *pool.Set         // the limits of the exchange
	Member    *conductor.Member // the market, for our own limits
	Log       *slog.Logger      // nil: slog.Default
	Options   []wscl.Option     // a proxy, TLS
}

// Stream is one stream to bring.
type Stream struct {
	Symbol string
	Load   float64 // how many bytes a second to expect; 0: unknown. What it really is, the Feed measures
}

// Feed brings all streams of one type. It is safe for concurrent use.
type Feed[E any] struct {
	cfg    Config
	kind   Kind[E]
	emit   func(e *E)
	gap    func(g market.Gap)
	log    *slog.Logger
	limits *pool.Socket // of any connection, at either address
	begin  time.Time
	closed atomic.Bool
	work   sync.WaitGroup // sockets that are being closed
	done   sync.WaitGroup // the dispatcher

	mail struct {
		sync.Mutex
		letters []func()
		shut    bool
		wake    chan struct{}
	}

	events, repeats, waited, gaps atomic.Int64

	names sync.Map // the streams of the dispatcher by symbol, for others

	board[E] // of the dispatcher
}

// Open starts a Feed without streams.
//
// The events of one stream come in order and one at a time, those of different
// streams in parallel. An event is valid until emit returns. gap tells that the
// events between two numbers will not come; it takes turns with emit. If Next is
// not above After, the exchange has started its numbers anew. Both must be quick,
// may call Add and Remove, and must not call Close.
func Open[E any](cfg Config, kind Kind[E], emit func(e *E), gap func(g market.Gap)) *Feed[E] {
	f := &Feed[E]{cfg: cfg, kind: kind, emit: emit, gap: gap, begin: time.Now()}
	f.limits = f.limitsOf(cfg.Host)
	if cfg.Second.URL != "" { // any copy may have to come from either
		s := f.limitsOf(cfg.Second.Host)
		f.limits.Streams, f.limits.Request = min(f.limits.Streams, s.Streams), min(f.limits.Request, s.Request)
		f.limits.Load, f.limits.Lifetime = min(f.limits.Load, s.Load), min(f.limits.Lifetime, s.Lifetime)
	}
	if kind.PerSocket <= 0 || kind.Suffix == "" {
		log.Fatalf("feed: kind %q with %d streams a socket", kind.Suffix, kind.PerSocket)
	}
	f.kind.Apart = max(1, kind.Apart)
	if kind.Key == nil {
		f.kind.Key = func([]byte) (int64, bool) { return 0, false }
	}
	f.cfg.Log = journal.New(cfg.Log).With("type", kind.Suffix)
	f.log = f.cfg.Log
	f.mail.wake = make(chan struct{}, 1)
	f.board.init(&f.kind, f.limits)
	f.done.Go(f.run)
	return f
}

func (f *Feed[E]) limitsOf(host string) *pool.Socket {
	l := f.cfg.Set.Socket(host)
	if l == nil || l.Streams == 0 {
		log.Fatalf("feed: %q is not a host of streams", host)
	}
	return l
}

// now is the time since the start, by a clock that nobody sets.
func (f *Feed[E]) now() int64 { return int64(time.Since(f.begin)) }

// Add adds streams. It does not wait until they come. A stream that is there
// already stays as it is.
func (f *Feed[E]) Add(streams ...Stream) {
	f.post(func() { f.add(streams) })
}

// Remove removes streams. An event or two may still come after it returns.
func (f *Feed[E]) Remove(symbols ...string) {
	f.post(func() { f.remove(symbols) })
}

// Unbroken reports whether everything that the exchange has sent of a stream
// between two moments has come. Then what is missing the exchange has not sent.
// If in doubt it says no, and so it does for the last second or two: ask again.
func (f *Feed[E]) Unbroken(symbol string, from, to time.Time) bool {
	s, ok := f.names.Load(symbol)
	return ok && s.(*stream[E]).unbroken(from, to, true)
}

// Listened reports whether the exchange had a working connection all the time
// between two moments to send a stream over. If nothing has come, it was not our
// fault. Otherwise it is like Unbroken.
func (f *Feed[E]) Listened(symbol string, from, to time.Time) bool {
	s, ok := f.names.Load(symbol)
	return ok && s.(*stream[E]).unbroken(from, to, false)
}

// Close ends all streams. After it returns, there are no more events.
func (f *Feed[E]) Close() {
	f.closed.Store(true)
	f.mail.Lock()
	f.mail.shut = true
	f.mail.Unlock()
	f.poke()
	f.done.Wait()
	f.work.Wait()
	for _, s := range f.streams { // the dispatcher has gone
		s.mu.Lock() // a timer may be giving out what was held
		s.mu.Unlock()
	}
}

// post sends the dispatcher a letter. It returns false if nobody will read it.
func (f *Feed[E]) post(letter func()) bool {
	f.mail.Lock()
	defer f.mail.Unlock()
	if f.mail.shut {
		return false
	}
	f.mail.letters = append(f.mail.letters, letter)
	f.poke()
	return true
}

func (f *Feed[E]) poke() {
	select {
	case f.mail.wake <- struct{}{}:
	default:
	}
}

// read runs the letters that have come. It returns false if there will be no
// more.
func (f *Feed[E]) read() bool {
	for {
		f.mail.Lock()
		letters, shut := f.mail.letters, f.mail.shut
		f.mail.letters = nil
		f.mail.Unlock()
		if len(letters) == 0 {
			return !shut
		}
		for _, letter := range letters {
			letter()
		}
	}
}

// run is the dispatcher.
func (f *Feed[E]) run() {
	const beat = 250 * time.Millisecond
	tick := time.NewTicker(beat)
	defer tick.Stop()
	for f.read() {
		select {
		case <-tick.C:
			f.tick(time.Now())
		case <-f.mail.wake:
		}
	}
	f.end()
}

// StreamOf returns what the exchange calls the stream of a symbol.
func (k *Kind[E]) StreamOf(symbol string) string {
	if k.Name != nil {
		return k.Name(symbol)
	}
	return strings.ToLower(symbol) + k.Suffix
}
