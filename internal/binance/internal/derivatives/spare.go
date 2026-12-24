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

package derivatives

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pequin/exmd/internal/binance/internal/feed"
	"github.com/pequin/exmd/internal/journal"
)

const (
	// A type of streams that has been silent for so long is suspected, and after
	// a question that has found nothing, so long again.
	suspicion = 2 * time.Minute

	// grace is how long what the exchange has just told of may be on its way.
	grace = 5 * time.Second

	watching = 10 * time.Second
)

// streams is a Feed of any kind.
type streams interface {
	Add(streams ...feed.Stream)
	Remove(symbols ...string)
	Close()
}

// listener is a Feed that is watched.
type listener interface {
	Listened(symbol string, from, to time.Time) bool
}

// spare watches over a type of streams that is not in the documentation of the
// exchange, so that it may go away without a word: the connections would live, and
// nothing would come. Then another type takes its place, until the first one is
// back.
//
// That nothing comes is no proof: a few quiet contracts may have no trade for
// hours. So the exchange is asked whether it has something new. And if there was no
// connection for a while, nothing could come: that is not its fault either.
type spare struct {
	log    *slog.Logger
	events atomic.Int64 // that the watched streams have brought
	on     atomic.Bool  // the others are needed
	open   func() streams
	watch  atomic.Pointer[watched]
	ask    func(ctx context.Context) (missing func() bool, err error) // nil: silence is proof
	cancel context.CancelFunc
	group  sync.WaitGroup

	mu     sync.Mutex
	other  streams // nil: it has not been needed yet
	wanted map[string]bool
}

// watched is the streams and one of them to look at.
type watched struct {
	listener
	symbol func() string
}

// over tells which streams are watched, as soon as they are there.
func (s *spare) over(l listener, symbol func() string) { s.watch.Store(&watched{l, symbol}) }

// listened reports whether something could have come for as long as nothing has.
func (s *spare) listened() bool {
	w := s.watch.Load()
	now := time.Now()
	return w != nil && w.Listened(w.symbol(), now.Add(-suspicion), now.Add(-grace))
}

// newSpare starts to watch. open opens the other streams. ask asks the exchange
// about one symbol; missing reports whether what it has told of has not come yet.
func newSpare(logger *slog.Logger, open func() streams, ask func(ctx context.Context) (missing func() bool, err error)) *spare {
	s := &spare{log: logger, open: open, ask: ask, wanted: map[string]bool{}}
	ctx, cancel := context.WithCancel(context.Background())
	s.cancel = cancel
	s.group.Go(func() { s.run(ctx) })
	return s
}

func (s *spare) close() {
	s.cancel()
	s.group.Wait()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.other != nil {
		s.other.Close()
	}
}

// set tells whether the data of a symbol is wanted.
func (s *spare) set(symbol string, wanted bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if wanted {
		s.wanted[symbol] = true
	} else {
		delete(s.wanted, symbol)
	}
	switch {
	case s.other == nil || !s.on.Load():
	case wanted:
		s.other.Add(feed.Stream{Symbol: symbol})
	default:
		s.other.Remove(symbol)
	}
}

func (s *spare) needed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.wanted) > 0
}

func (s *spare) run(ctx context.Context) {
	tick := time.NewTicker(watching)
	defer tick.Stop()
	count, since := int64(0), time.Now()
	for {
		select {
		case <-tick.C:
		case <-ctx.Done():
			return
		}
		n := s.events.Load()
		switch {
		case n != count:
			if s.on.Load() {
				s.turn(false)
			}
			count, since = n, time.Now()
		case !s.needed():
			since = time.Now()
		case !s.on.Load() && time.Since(since) >= suspicion:
			switch {
			case !s.listened(): // look again soon
			case s.withheld(ctx, n):
				s.turn(true)
				since = time.Now()
			default:
				since = time.Now()
			}
		}
	}
}

// withheld reports whether the exchange has something and does not send it.
func (s *spare) withheld(ctx context.Context, count int64) bool {
	if s.ask == nil {
		return true
	}
	missing, err := s.ask(ctx)
	if err != nil || !missing() {
		return false
	}
	select {
	case <-time.After(grace):
	case <-ctx.Done():
		return false
	}
	return s.events.Load() == count && missing()
}

func (s *spare) turn(on bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.on.Store(on)
	if s.other == nil {
		s.other = s.open()
	}
	for symbol := range s.wanted {
		if on {
			s.other.Add(feed.Stream{Symbol: symbol})
		} else {
			s.other.Remove(symbol)
		}
	}
	if on {
		s.log.Error(journal.Withheld, "silent for", suspicion, "symbols", len(s.wanted))
	} else {
		s.log.Info(journal.Returned)
	}
}
