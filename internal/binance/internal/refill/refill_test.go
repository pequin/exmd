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

package refill

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pequin/dnum"

	"github.com/pequin/exmd/internal/binance/internal/poll"
	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/binance/internal/wire"
	"github.com/pequin/exmd/internal/market"
	"github.com/pequin/exmd/internal/stamp"
)

const (
	testWeights = `{"rest": {"time": {"pool": "main", "weight": 1, "service": true}}}`
	testLimits  = `{"pools": {"main": {"usage": "none", "fixed": true, "parallel": 3, "windows": [{"kind": "weight", "every": "1m", "limit": 6000, "sliding": true}]}}, "hosts": {"rest": {"tells": {}}}}`
)

var clockCall = pool.Call{Host: "rest", Name: "time"}

// newClock makes a clock of the exchange that is right.
func newClock(t testing.TB) poll.Clock {
	t.Helper()
	set, err := pool.Open(pool.Config{Weights: []byte(testWeights), Limits: []byte(testLimits), Log: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	ticket, err := set.Acquire(t.Context(), clockCall)
	if err != nil {
		t.Fatal(err)
	}
	ticket.Done(pool.Reply{Status: 200, Server: stamp.Time(time.Now().UnixNano()), Unit: time.Millisecond})
	return poll.Clock{Set: set, Call: clockCall}
}

func now() stamp.Time { return stamp.Time(time.Now().UnixNano()) }

// rig is a Trades whose Source the test makes up. What is given out is written
// down.
type rig struct {
	*Trades
	t *testing.T

	mu     sync.Mutex
	source Source
	whole  bool // what Unbroken says
	got    []string
}

func run(t *testing.T, name string, f func(t *testing.T, r *rig)) {
	t.Run(name, func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := &rig{t: t}
			r.Trades = Open(Config{
				Source: func(ctx context.Context, symbol string, after, next int64) (Found, error) {
					time.Sleep(time.Microsecond) // what happens at this moment is written down before
					r.write("ask %s %d %d", symbol, after, next)
					r.mu.Lock()
					s := r.source
					r.mu.Unlock()
					select {
					case <-time.After(100 * time.Millisecond):
					case <-ctx.Done():
						return Found{}, ctx.Err()
					}
					return s(ctx, symbol, after, next)
				},
				Parallel: 2, Clock: newClock(t), Log: slog.New(slog.DiscardHandler),
				Unbroken: func(symbol string, from, to time.Time) bool {
					r.mu.Lock()
					defer r.mu.Unlock()
					return r.whole && !to.After(time.Now().Add(-time.Second))
				},
				Trade: func(e *market.Trade) { r.write("%s %d", e.Symbol, e.ID) },
				Agg:   func(e *market.AggTrade) { r.write("%s %d-%d", e.Symbol, e.First, e.Last) },
				Gap:   func(g market.Gap) { r.write("gap %s %d %d", g.Symbol, g.After, g.Next) },
				Refill: func(f *market.Refill) {
					text := fmt.Sprintf("refill %s %d %d", f.Symbol, f.After, f.Next)
					for i := range f.Agg {
						text += fmt.Sprintf(" %d-%d", f.Agg[i].First, f.Agg[i].Last)
					}
					for i := range f.Trades {
						text += fmt.Sprintf(" %d", f.Trades[i].ID)
					}
					if f.Lost {
						text += " lost"
					}
					if f.Unsent {
						text += " unsent"
					}
					r.write("%s", text)
				},
			})
			defer r.Close()
			f(t, r)
		})
	})
}

func (r *rig) write(format string, a ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.got = append(r.got, fmt.Sprintf(format, a...))
}

func (r *rig) set(s Source) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.source = s
}

// has sets the reply: the last trades, from one to another, a second apart, the
// last one now.
func (r *rig) has(from, to int64) {
	l := series(from, to)
	r.set(FromRecent(func(context.Context, string, int) ([]market.Trade, error) { return l, nil }, 100))
}

func series(from, to int64) (l []market.Trade) {
	for id := from; id <= to; id++ {
		l = append(l, market.Trade{ID: id, Time: now() - stamp.Time(to-id)*stamp.Time(time.Second)})
	}
	return l
}

func (r *rig) see(what string, want ...string) {
	r.t.Helper()
	synctest.Wait()
	r.mu.Lock()
	defer r.mu.Unlock()
	if !slices.Equal(r.got, want) {
		r.t.Errorf("%s: %q, want %q", what, r.got, want)
	}
	r.got = nil
}

func (r *rig) trade(ids ...int64) {
	for _, id := range ids {
		synctest.Wait() // so that requests are written down after it
		r.Trade(&market.Trade{Symbol: "A", ID: id, Time: now()})
	}
}

func TestTrades(t *testing.T) {
	begun := market.Gap{Symbol: "A", After: -1}
	run(t, "a hole", func(t *testing.T, r *rig) {
		r.has(0, 20)
		r.trade(1)
		r.AggTrade(&market.AggTrade{Symbol: "A"})
		r.Gap(begun)
		r.Remove("A")
		r.Add("A", Now, 0)
		r.Gap(begun)
		time.Sleep(time.Hour)
		r.see("nothing yet")
		r.trade(5, 6, 6, 5, 9)
		r.Gap(market.Gap{Symbol: "A", After: 6, Next: 9}) // it is known
		r.trade(10)
		r.see("the trades do not wait", "A 5", "A 6", "gap A 6 9", "A 9", "A 10")
		time.Sleep(time.Second)
		r.see("", "ask A 6 9", "refill A 6 9 7 8")
		r.trade(7, 8, 11)
		r.see("they do not come twice", "A 11")
	})
	run(t, "since the last time", func(t *testing.T, r *rig) {
		r.has(3, 20)
		r.Add("A", 4, 0)
		r.trade(8)
		time.Sleep(time.Second)
		r.see("", "gap A 3 8", "A 8", "ask A 3 8", "refill A 3 8 4 5 6 7")
		r.Add("A", 2, 0)
		r.trade(9)
		r.see("what we know is newer", "A 9")
		r.Remove("A")
		r.trade(10)
		r.Add("A", Now, 0)
		r.trade(11)
		time.Sleep(time.Second)
		r.see("off and on again", "gap A 9 11", "A 11", "ask A 9 11", "refill A 9 11 10")
	})
	run(t, "from the first", func(t *testing.T, r *rig) {
		r.has(0, 1)
		r.Add("A", 0, 0)
		r.Gap(begun)
		time.Sleep(settle - time.Second)
		r.see("not at once")
		time.Sleep(5 * time.Second)
		r.see("", "ask A -1 0", "gap A -1 2", "refill A -1 2 0 1")
	})
	run(t, "a quiet symbol", func(t *testing.T, r *rig) {
		r.has(4, 5)
		r.Add("A", Now, 0)
		r.Gap(begun)
		r.trade(5)
		r.Gap(begun)
		r.Gap(begun)
		time.Sleep(time.Minute)
		r.see("nothing was missing", "A 5", "ask A 5 0")
		r.has(4, 7)
		r.Gap(begun)
		time.Sleep(time.Minute)
		r.see("two", "ask A 5 0", "gap A 5 8", "refill A 5 8 6 7")
		r.Gap(begun)
		r.trade(8)
		time.Sleep(time.Minute)
		r.see("it is not quiet", "A 8")
		r.Gap(begun)
		time.Sleep(settle + 50*time.Millisecond)
		r.trade(9)
		time.Sleep(time.Minute)
		r.see("a trade comes during the request", "ask A 8 0", "A 9")
		r.has(4, 9)
		r.Gap(begun)
		time.Sleep(time.Minute)
		r.see("checked again later", "ask A 9 0")
		r.set(func(context.Context, string, int64, int64) (Found, error) { return Found{}, &wire.Error{Status: 400} })
		r.Gap(begun)
		time.Sleep(time.Minute)
		r.see("it has gone", "ask A 9 0")
	})
	run(t, "a symbol without trades", func(t *testing.T, r *rig) {
		r.has(4, 5)
		r.Add("A", Now, 0)
		time.Sleep(time.Minute)
		r.Gap(begun)
		begin := now()
		r.Gap(begun)
		time.Sleep(settle + time.Second)
		r.see("those are from before", "ask A -2 0")
		r.Traded("A", begin-stamp.Time(time.Second))
		time.Sleep(settle + 500*time.Millisecond)
		r.see("nor this one")
		r.has(100, 199) // the last 21 are from after the beginning, and one may be
		r.Gap(begun)
		time.Sleep(time.Minute)
		text := "refill A 177 200"
		for id := range 22 {
			text += fmt.Sprint(" ", 178+id)
		}
		r.see("those are", "ask A -2 0", "gap A 177 200", text)
	})
	run(t, "another source tells of a trade", func(t *testing.T, r *rig) {
		r.has(4, 7)
		missing := func(what string, id int64, at stamp.Time, want bool) {
			t.Helper()
			if r.Missing(&market.Trade{Symbol: "A", ID: id, Time: at}) != want {
				t.Errorf("%s: missing is not %v", what, want)
			}
		}
		missing("no symbol", 5, now(), false)
		r.Add("A", Now, 0)
		missing("no stream", 5, now(), false)
		before := now() - stamp.Time(time.Second)
		r.Begun("A")
		r.Begun("B")
		time.Sleep(time.Second)
		r.Begun("A")
		missing("before the beginning", 5, before, false)
		missing("after it", 5, now()-stamp.Time(time.Second/2), true)
		r.Traded("A", now())
		r.Traded("B", now())
		r.trade(5)
		missing("by number", 5, now(), false)
		missing("by number", 6, 0, true)
		at := now()
		time.Sleep(time.Minute)
		r.Traded("A", 0)
		r.Traded("A", at)
		time.Sleep(time.Minute)
		r.see("it is known", "A 5")
		r.Traded("A", now())
		time.Sleep(settle / 2)
		r.trade(6)
		time.Sleep(time.Minute)
		r.see("it was on its way", "A 6")
		r.has(4, 7)
		at7 := now()
		time.Sleep(time.Minute)
		r.Traded("A", now()-stamp.Time(time.Minute))
		r.Traded("A", now()-stamp.Time(time.Minute))
		time.Sleep(time.Minute)
		r.see("it was not", "ask A 6 0", "gap A 6 8", "refill A 6 8 7")
		r.Traded("A", at7)
		time.Sleep(time.Minute)
		r.see("known by now")
	})
	run(t, "unsent", func(t *testing.T, r *rig) {
		r.has(1, 20)
		r.whole = true
		r.Add("A", 2, 0)
		r.trade(5)
		time.Sleep(time.Second)
		r.see("it was not there before", "gap A 1 5", "A 5", "ask A 1 5", "refill A 1 5 2 3 4")
		r.trade(7)
		time.Sleep(500 * time.Millisecond)
		r.see("it takes a moment to be sure", "gap A 5 7", "A 7", "ask A 5 7")
		time.Sleep(3 * time.Second)
		r.see("sure", "refill A 5 7 6 unsent")
		r.trade(9)
		time.Sleep(200 * time.Millisecond)
		r.mu.Lock()
		r.whole = false
		r.mu.Unlock()
		time.Sleep(time.Second)
		r.see("not sure in the end", "gap A 7 9", "A 9", "ask A 7 9")
		time.Sleep(10 * time.Second)
		r.see("", "refill A 7 9 8")
		r.trade(11)
		time.Sleep(200 * time.Millisecond)
		r.see("at once", "gap A 9 11", "A 11", "ask A 9 11", "refill A 9 11 10")
		r.mu.Lock()
		r.whole = true
		r.mu.Unlock()
		r.has(1, 12)
		time.Sleep(time.Minute)
		r.Traded("A", now()-stamp.Time(20*time.Second))
		time.Sleep(time.Minute)
		r.see("a quiet one", "ask A 11 0", "gap A 11 13", "refill A 11 13 12 unsent")
		r.trade(13)
		r.Remove("A")
		r.Add("A", Now, 0)
		r.has(1, 15)
		r.trade(15)
		time.Sleep(time.Minute)
		r.see("nobody wanted it", "A 13", "gap A 13 15", "A 15", "ask A 13 15", "refill A 13 15 14")
	})
	run(t, "errors", func(t *testing.T, r *rig) {
		r.Add("A", Now, 0)
		r.set(func(context.Context, string, int64, int64) (Found, error) { return Found{}, errors.New("no reply") })
		r.trade(1, 3)
		time.Sleep(5 * time.Second)
		r.see("again and again", "A 1", "gap A 1 3", "A 3", "ask A 1 3", "ask A 1 3", "ask A 1 3")
		time.Sleep(time.Hour)
		r.mu.Lock()
		if n := len(r.got); n < 50 || n > 70 {
			t.Errorf("%d requests in an hour", n)
		}
		r.got = nil
		r.mu.Unlock()
		r.has(1, 3)
		time.Sleep(time.Minute)
		r.see("it works", "ask A 1 3", "refill A 1 3 2")
		r.set(func(context.Context, string, int64, int64) (Found, error) { return Found{}, &wire.Error{Status: 400} })
		r.trade(5)
		time.Sleep(time.Minute)
		r.see("the symbol has gone", "gap A 3 5", "A 5", "ask A 3 5", "refill A 3 5 lost")
	})
	run(t, "a server that is behind", func(t *testing.T, r *rig) {
		r.has(1, 5)
		r.Add("A", Now, 0)
		r.trade(5, 9)
		time.Sleep(500 * time.Millisecond)
		r.has(1, 9)
		time.Sleep(time.Second)
		r.see("asked again", "A 5", "gap A 5 9", "A 9", "ask A 5 9", "ask A 5 9", "refill A 5 9 6 7 8")
		r.trade(20)
		time.Sleep(time.Minute)
		r.see("not for ever", "gap A 9 20", "A 20", "ask A 9 20", "ask A 9 20", "ask A 9 20", "ask A 9 20", "ask A 9 20", "refill A 9 20")
	})
	run(t, "in parts", func(t *testing.T, r *rig) {
		r.set(func(_ context.Context, _ string, after, next int64) (Found, error) {
			if next == 0 {
				next = 8
			}
			l := series(after+1, next-1)
			return Found{Trades: l[:min(2, len(l))], More: len(l) > 2}, nil
		})
		r.Add("A", 1, 0)
		r.Gap(begun)
		time.Sleep(time.Minute)
		r.see("to the end", "ask A 0 0", "gap A 0 3", "refill A 0 3 1 2", "ask A 2 0", "gap A 2 5", "refill A 2 5 3 4", "ask A 4 0", "gap A 4 7", "refill A 4 7 5 6", "ask A 6 0", "gap A 6 8", "refill A 6 8 7")
		r.trade(13)
		time.Sleep(time.Minute)
		r.see("a hole", "gap A 7 13", "A 13", "ask A 7 13", "refill A 7 10 8 9", "ask A 9 13", "refill A 9 12 10 11", "ask A 11 13", "refill A 11 13 12")
	})
	run(t, "the other stream", func(t *testing.T, r *rig) {
		r.has(1, 50)
		agg := func(first, last int64) {
			r.AggTrade(&market.AggTrade{Symbol: "A", First: first, Last: last, Time: now()})
			synctest.Wait()
		}
		r.Add("A", Now, 0)
		r.trade(1, 2, 3)
		agg(1, 2)
		agg(3, 4) // not all of it is new
		agg(5, 8)
		time.Sleep(time.Second)
		agg(10, 12)
		r.trade(11, 12, 13)
		time.Sleep(time.Second)
		defer func() {
			r.has(1, 16)
			agg(12, 16)
			time.Sleep(settle / 2)
			r.trade(14)
			time.Sleep(time.Minute)
			r.see("the rest comes by itself", "A 14")
			agg(14, 16)
			time.Sleep(time.Minute)
			r.see("it does not, and then it is quiet", "ask A 14 0", "gap A 14 17", "refill A 14 17 15 16")
			r.Forget("A")
			r.trade(17)
			r.Add("A", Now, 0)
			r.trade(30)
			r.see("forgotten", "A 30")
		}()
		r.see("", "A 1", "A 2", "A 3", "gap A 3 5", "A 5-8", "ask A 3 5", "refill A 3 5 4", "gap A 8 10", "A 10-12", "A 13", "ask A 8 10", "refill A 8 10 9")
	})
	run(t, "numbers start anew", func(t *testing.T, r *rig) {
		r.Add("A", Now, 0)
		r.trade(100)
		r.Gap(market.Gap{Symbol: "A", After: 100, Next: 3})
		r.trade(3, 4)
		time.Sleep(time.Hour)
		r.see("", "A 100", "gap A 100 3", "A 3", "A 4")
	})
	run(t, "removed", func(t *testing.T, r *rig) {
		r.has(1, 5)
		r.Add("A", Now, 0)
		r.trade(1, 3)
		r.Remove("A")
		r.Remove("B")
		r.trade(4)
		r.Gap(begun)
		r.Traded("A", 1)
		time.Sleep(time.Minute)
		r.see("", "A 1", "gap A 1 3", "A 3", "ask A 1 3")
		r.has(1, 5)
		r.Add("A", Now, 0)
		r.Gap(begun)
		time.Sleep(settle + 50*time.Millisecond)
		r.Remove("A")
		time.Sleep(time.Minute)
		r.see("during a check", "ask A 3 0")
	})
	run(t, "the end", func(t *testing.T, r *rig) {
		r.has(1, 5)
		r.Add("A", Now, 0)
		r.trade(1, 3)
		synctest.Wait()
		r.Close()
		r.trade(5)
		time.Sleep(time.Minute)
		r.see("no Refill", "A 1", "gap A 1 3", "A 3", "ask A 1 3", "gap A 3 5", "A 5")
	})
}

// TestLatest: one request tells which of the quiet symbols have trades that have
// not come.
func TestLatest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var got []string
		write := func(format string, a ...any) {
			mu.Lock()
			defer mu.Unlock()
			got = append(got, fmt.Sprintf(format, a...))
		}
		see := func(what string, want ...string) {
			t.Helper()
			synctest.Wait()
			mu.Lock()
			defer mu.Unlock()
			slices.Sort(got)
			slices.Sort(want)
			if !slices.Equal(got, want) {
				t.Errorf("%s: %q, want %q", what, got, want)
			}
			got = nil
		}
		ids := map[string]int64{}
		own := map[string][]market.Trade{} // instead of what is made up
		var fail error
		set := func(f func()) { mu.Lock(); defer mu.Unlock(); f() }
		x := Open(Config{
			Parallel: 2, Clock: newClock(t), Log: slog.New(slog.DiscardHandler),
			Unbroken: func(string, time.Time, time.Time) bool { return true },
			Latest: func(context.Context) (l []market.Ticker, err error) {
				write("latest")
				time.Sleep(100 * time.Millisecond)
				mu.Lock()
				defer mu.Unlock()
				for s, id := range ids {
					l = append(l, market.Ticker{Symbol: s, Trade: id})
				}
				return l, fail
			},
			Source: func(_ context.Context, s string, after, next int64) (Found, error) {
				write("ask %s %d %d", s, after, next)
				time.Sleep(100 * time.Millisecond)
				mu.Lock()
				defer mu.Unlock()
				if l, ok := own[s]; ok {
					return among(l, after, next), nil
				}
				if next == 0 {
					next = after + 2
				}
				if s == "NEW" {
					return Found{}, nil
				}
				return Found{Trades: series(after+1, next-1)}, nil
			},
			Trade: func(e *market.Trade) { write("%s %d", e.Symbol, e.ID) },
			Gap:   func(g market.Gap) { write("gap %s %d %d", g.Symbol, g.After, g.Next) },
			Refill: func(r *market.Refill) {
				text := fmt.Sprintf("refill %s %d %d %d %v", r.Symbol, r.After, r.Next, len(r.Trades), r.Unsent)
				if r.Lost {
					text += " lost"
				}
				write("%s", text)
			},
		})
		defer x.Close()
		trade := func(s string, id int64) { x.Trade(&market.Trade{Symbol: s, ID: id, Time: now()}) }
		cut := func(l ...string) {
			for _, s := range l {
				x.Gap(market.Gap{Symbol: s, After: -1})
			}
		}
		all := []string{"A", "B", "C", "NEW", "OLD"}
		for _, s := range all[:4] {
			x.Add(s, Now, 0)
		}
		x.Add("OLD", 5, 0) // the program begins where it has stopped days ago
		set(func() { ids = map[string]int64{"A": 10, "B": 20, "C": -1, "OLD": -1} })
		cut(all...)
		time.Sleep(time.Minute)
		see("the beginning", "latest", "ask OLD 4 0", "gap OLD 4 6", "refill OLD 4 6 1 false", "ask NEW -2 0")
		cut(all...)
		time.Sleep(time.Minute)
		see("nothing has been traded, and NEW is not in the list", "latest", "ask NEW -2 0")
		set(func() { ids["A"], ids["B"], ids["C"] = 12, 20, 1 })
		trade("B", 20)
		cut(all[:3]...)
		time.Sleep(5 * time.Second)
		trade("B", 21)
		set(func() { own["C"] = series(0, 1) })
		cut("C")
		time.Sleep(time.Minute)
		see("A has two, and C its first ones", "B 20", "B 21", "latest", "latest",
			"ask A 10 13", "gap A 10 13", "refill A 10 13 2 false", "ask C -2 0", "gap C -1 2", "refill C -1 2 2 false")
		set(func() { ids["B"] = 23 })
		cut("B")
		time.Sleep(settle + 250*time.Millisecond)
		trade("B", 22) // they were on their way, and requests may know nothing of them
		trade("B", 23)
		time.Sleep(time.Minute)
		see("nothing is missing", "latest", "ask B 21 24", "B 22", "B 23")
		set(func() { ids["B"], own["B"] = 26, series(30, 40) })
		x.Look("B")
		time.Sleep(time.Minute)
		see("requests have nothing any more, but it is told", "latest", "ask B 23 27", "gap B 23 27", "refill B 23 27 0 true lost")
		set(func() { delete(own, "B"); fail = errors.New("no reply") })
		cut("A")
		time.Sleep(settle + 3500*time.Millisecond)
		see("again", "latest", "latest", "latest")
		set(func() { fail = &wire.Error{Status: 400} })
		time.Sleep(time.Minute)
		see("then by itself", "latest", "ask A 12 0", "gap A 12 14", "refill A 12 14 1 false")
		x.Add("Q", Now, 0)
		set(func() { fail = nil; ids["Q"] = 0 })
		cut("Q")
		time.Sleep(time.Minute)
		see("a single trade, long ago", "latest")
		set(func() { ids["Q"] = 2 })
		cut("Q")
		time.Sleep(time.Minute)
		see("two while nobody listened, and it has been quiet since the beginning", "latest", "ask Q 0 3", "gap Q 0 3", "refill Q 0 3 2 false")
		x.Add("R", Now, 0)
		set(func() { ids["R"] = 7 })
		cut("R")
		time.Sleep(time.Minute)
		trade("R", 10)
		time.Sleep(time.Minute)
		see("a hole before the first trade", "latest", "gap R 7 10", "R 10", "ask R 7 10", "refill R 7 10 2 false")
		x.Add("S", Now, 0)
		cut("S")
		time.Sleep(5 * time.Second)
		set(func() { ids["S"], own["S"] = 9, series(5, 9) })
		cut("S") // before the first Latest
		time.Sleep(time.Minute)
		mu.Lock()
		if !slices.ContainsFunc(got, func(s string) bool { return strings.HasPrefix(s, "refill S ") }) {
			t.Errorf("broken at once: %q", got)
		}
		mu.Unlock()
	})
}

// TestOrder: holes before checks, and the busiest symbols first.
func TestOrder(t *testing.T) {
	run(t, "", func(t *testing.T, r *rig) {
		r.has(1, 3)
		for i, s := range []string{"quiet", "busy", "x", "y", "slow", "medium", "fast"} {
			r.Add(s, 2, int64(i))
		}
		r.Gap(market.Gap{Symbol: "quiet"})
		time.Sleep(time.Millisecond)
		r.Gap(market.Gap{Symbol: "busy"})
		time.Sleep(settle - 50*time.Millisecond)
		for _, s := range []string{"x", "y"} { // these two are being asked for when the others come
			r.Trade(&market.Trade{Symbol: s, ID: 3})
		}
		synctest.Wait()
		for _, s := range []string{"slow", "medium", "fast"} {
			r.Trade(&market.Trade{Symbol: s, ID: 3})
		}
		time.Sleep(time.Second)
		r.mu.Lock()
		defer r.mu.Unlock()
		var order []string
		for _, s := range r.got {
			if s, ok := strings.CutPrefix(s, "ask "); ok {
				order = append(order, s)
			}
		}
		if len(order) != 7 {
			t.Fatalf("%q", order)
		}
		for _, l := range [][]string{order[:2], order[2:4], order[4:6]} {
			slices.Sort(l) // two go at a time
		}
		if want := []string{"x 1 3", "y 1 3", "fast 1 3", "medium 1 3", "busy 1 0", "slow 1 3", "quiet 1 0"}; !slices.Equal(order, want) {
			t.Errorf("%q, want %q", order, want)
		}
	})
}

// exchange has the trades of one symbol, and some of the numbers for nothing.
type exchange struct {
	trades []market.Trade
	aggs   []market.AggTrade
	oldest int64 // the first AggTrade that it still has
	recent int
	asked  int
	fail   int // this request fails
}

func newExchange(r *rand.Rand, first int64, n int, holes bool) *exchange {
	x := &exchange{recent: page}
	one, _ := dnum.Parse("1")
	agg := int64(1000 + r.IntN(100))
	for id := first; id < first+int64(n); {
		a := market.AggTrade{ID: agg, First: id}
		dense := 1 + r.IntN(8)
		if int(id-first) > n/2 {
			dense = 1 + r.IntN(2) // so that a guess from one place is wrong at another
		}
		for range dense {
			if id >= first+int64(n) {
				break
			}
			x.trades = append(x.trades, market.Trade{ID: id, Size: one, Time: stamp.Time(id)})
			a.Last = id
			id++
		}
		x.aggs = append(x.aggs, a)
		agg++
		if holes && r.IntN(50) == 0 {
			id += int64(1 + r.IntN(3))
		}
	}
	x.oldest = x.aggs[0].ID
	return x
}

func (x *exchange) count() error {
	x.asked++
	if x.asked == x.fail {
		return errors.New("no reply")
	}
	return nil
}

func (x *exchange) last(_ context.Context, _ string, limit int) ([]market.Trade, error) {
	return slices.Clone(x.trades[max(0, len(x.trades)-min(limit, x.recent)):]), x.count()
}

func (x *exchange) history(_ context.Context, _ string, from int64, limit int) ([]market.Trade, error) {
	i, _ := slices.BinarySearchFunc(x.trades, from, func(t market.Trade, id int64) int { return int(t.ID - id) })
	return slices.Clone(x.trades[i:min(len(x.trades), i+limit)]), x.count()
}

func (x *exchange) agg(_ context.Context, _ string, from int64, limit int) ([]market.AggTrade, error) {
	if err := x.count(); err != nil {
		return nil, err
	}
	if from == 0 {
		return slices.Clone(x.aggs[max(int(x.oldest-x.aggs[0].ID), len(x.aggs)-limit):]), nil
	}
	if from < x.oldest {
		return nil, &wire.Error{Status: 400, Code: tooOld}
	}
	i := min(int(from-x.aggs[0].ID), len(x.aggs))
	return slices.Clone(x.aggs[i:min(len(x.aggs), i+limit)]), nil
}

func TestSources(t *testing.T) {
	ids := func(from, to int64) (l []int64) {
		for ; from <= to; from++ {
			l = append(l, from)
		}
		return l
	}
	r := rand.New(rand.NewPCG(1, 2))
	x := newExchange(r, 100, 5000, false) // 100 to 5099
	late := newExchange(r, 0, 3, false)
	recent, history := FromRecent(x.last, 100), FromHistory(x.history, x.last)
	none := func(context.Context, string, int) ([]market.Trade, error) { return nil, nil }
	for _, c := range []struct {
		name        string
		s           Source
		after, next int64
		want        []int64
		f           Found
	}{
		{"recent", recent, 5050, 5055, ids(5051, 5054), Found{}},
		{"recent, the last", recent, 5090, 0, ids(5091, 5099), Found{}},
		{"recent, all", recent, 4999, 0, ids(5000, 5099), Found{}},
		{"recent, one too old", recent, 4998, 5002, ids(5000, 5001), Found{Lost: true}},
		{"recent, too old", recent, 10, 20, nil, Found{Lost: true}},
		{"recent, unknown", recent, unknown, 0, ids(5000, 5099), Found{}},
		{"recent, nothing new", recent, 5099, 0, nil, Found{}},
		{"recent, behind", recent, 5097, 5102, ids(5098, 5099), Found{Behind: true}},
		{"recent, up to the last", recent, 5097, 5100, ids(5098, 5099), Found{}},
		{"no trades", FromRecent(none, 100), 1, 3, nil, Found{Lost: true, Behind: true}},
		{"no trades, quiet", FromRecent(none, 100), 1, 0, nil, Found{}},
		{"history", history, 200, 210, ids(201, 209), Found{}},
		{"history, pages", history, 200, 3000, ids(201, 2999), Found{}},
		{"history, a whole page", history, 200, 1201, ids(201, 1200), Found{}},
		{"history, to the end", history, 200, 0, ids(201, 5099), Found{}},
		{"history, to the end of a page", history, 4099, 0, ids(4100, 5099), Found{}},
		{"history, too old", history, 50, 105, ids(100, 104), Found{Lost: true}},
		{"history, behind", history, 5000, 5105, ids(5001, 5099), Found{Behind: true}},
		{"history, unknown", history, unknown, 0, ids(4100, 5099), Found{}},
		{"history, from the first", FromHistory(late.history, nil), unknown, 0, ids(0, 2), Found{}},
		{"history, from 0", FromHistory(late.history, nil), -1, 2, ids(0, 1), Found{}},
	} {
		f, err := c.s(t.Context(), "A", c.after, c.next)
		var got []int64
		for i := range f.Trades {
			got = append(got, f.Trades[i].ID)
		}
		f.Trades = nil
		if err != nil || !slices.Equal(got, c.want) || !reflect.DeepEqual(f, c.f) {
			t.Errorf("%s: %v %+v %v, want %v %+v", c.name, got, f, err, c.want, c.f)
		}
	}
	if f, err := FromBoth(none, x.agg)(t.Context(), "A", 200, 300); err != nil || f.Lost || !f.Behind || f.Agg[0].First > 201 || f.Agg[len(f.Agg)-1].Last < 299 {
		t.Errorf("no trades by themselves: %+v, %v", f, err)
	}
	long := newExchange(r, 0, 2*pages*page, false)
	f, err := FromHistory(long.history, nil)(t.Context(), "A", -1, 0)
	if last, _ := f.last(); err != nil || !f.More || len(f.Trades) != pages*page || last != pages*page-1 {
		t.Errorf("a long history: %d trades up to %d, more %v, %v", len(f.Trades), last, f.More, err)
	}

	blocks := []market.Trade{{Symbol: "A", ID: 5052}, {Symbol: "B", ID: 5053}}
	f, err = Marked(recent, func(context.Context) ([]market.Trade, error) { return blocks, nil })(t.Context(), "A", 5050, 5055)
	if err != nil || len(f.Trades) != 4 || f.Trades[1].Kind != market.Block || f.Trades[2].Kind != market.Regular {
		t.Errorf("block trades: %+v, %v", f, err)
	}
	if _, err = Marked(recent, func(context.Context) ([]market.Trade, error) { return nil, errors.New("no") })(t.Context(), "A", 5050, 5055); err == nil {
		t.Error("no block trades, and no error")
	}
	if f, err = Marked(recent, nil)(t.Context(), "A", 5099, 0); err != nil || len(f.Trades) != 0 {
		t.Errorf("nothing to mark: %+v, %v", f, err)
	}
}

// TestBoth: whatever is asked for, the AggTrades and the trades after them have
// every trade between the two numbers that there is, and none twice.
func TestBoth(t *testing.T) {
	for seed := range uint64(150) {
		r := rand.New(rand.NewPCG(seed, 3))
		n := []int{500, 3000, 3000, 20000, 20000, 150000}[seed%50%6]
		x := newExchange(r, int64(r.IntN(1000)), n, seed%3 != 0)
		first, last := x.trades[0].ID, x.trades[len(x.trades)-1].ID
		if r.IntN(3) == 0 {
			x.oldest = x.aggs[r.IntN(len(x.aggs))].ID
		}
		after := first + r.Int64N(last-first)
		next := after + 2 + r.Int64N(last-after+1)
		if next > last+1 || r.IntN(5) == 0 {
			next = 0
		}
		s := FromBoth(x.last, x.agg)
		at := after
		var got []market.Trade
		lost := false
		for round := 0; ; round++ {
			before := x.asked
			f, err := s(t.Context(), "A", at, next)
			if err != nil || f.Behind {
				t.Fatalf("seed %d: %v, %+v", seed, err, f)
			}
			if asked := x.asked - before; asked > 25+pages {
				t.Errorf("seed %d: %d requests", seed, asked)
			}
			for i := range f.Agg {
				a := &f.Agg[i]
				if a.Last <= at || next != 0 && a.First >= next || i > 0 && a.ID != f.Agg[i-1].ID+1 {
					t.Fatalf("seed %d: %+v between %d and %d", seed, a, at, next)
				}
				for id := max(a.First, at+1); id <= a.Last && (next == 0 || id < next); id++ {
					got = append(got, market.Trade{ID: id})
				}
			}
			got = append(got, f.Trades...)
			lost = lost || f.Lost
			if !f.More {
				break
			}
			if len(f.Trades) > 0 || round > 10 {
				t.Fatalf("seed %d: more after the last trades", seed)
			}
			at, _ = f.last()
		}
		var want []int64
		start := after + 1
		if i := int(x.oldest - x.aggs[0].ID); lost {
			start = max(start, min(x.aggs[i].First, x.trades[max(0, len(x.trades)-page)].ID))
		}
		for i := range x.trades {
			if id := x.trades[i].ID; id >= start && (next == 0 || id < next) {
				want = append(want, id)
			}
		}
		var ids []int64
		for i := range got {
			ids = append(ids, got[i].ID)
		}
		if !slices.Equal(ids, want) {
			t.Errorf("seed %d: %d trades between %d and %d of %d to %d, want %d, lost %v", seed, len(ids), after, next, first, last, len(want), lost)
		}
		tooEarly := x.aggs[x.oldest-x.aggs[0].ID].First > after+1 && x.trades[max(0, len(x.trades)-page)].ID > after+1
		if lost != tooEarly {
			t.Errorf("seed %d: lost %v, want %v", seed, lost, tooEarly)
		}
	}
	x := newExchange(rand.New(rand.NewPCG(1, 1)), 0, 20000, false)
	if f, err := FromBoth(x.last, x.agg)(t.Context(), "A", 12000, 12100); err != nil || f.Lost || x.asked > 6 {
		t.Errorf("a small hole takes %d requests, %v", x.asked, err)
	}
	for x.fail = 1; ; x.fail++ {
		x.asked = 0
		if f, err := FromBoth(x.last, x.agg)(t.Context(), "A", 5000, 9000); err == nil {
			if x.asked >= x.fail {
				t.Errorf("request %d has failed, and there is no error: %+v", x.fail, f)
			}
			break
		}
	}
}

// TestModel: trades come, some are missing, the stream breaks, requests fail, the
// exchange has only the last ones. Every trade is given out once or lost with a
// word.
func TestModel(t *testing.T) {
	for seed := range uint64(200) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) { model(t, seed) })
		})
	}
}

func model(t *testing.T, seed uint64) {
	r := rand.New(rand.NewPCG(seed, 9))
	var mu sync.Mutex
	var all []market.Trade // of the exchange
	keeps := 1000
	if seed%2 == 0 {
		keeps = 30
	}
	count := map[int64]int{}
	gaps := map[int64]int64{} // open, by After
	lost := map[int64]bool{}
	x := Open(Config{
		Parallel: 2, Clock: newClock(t), Log: slog.New(slog.DiscardHandler),
		Source: FromRecent(func(context.Context, string, int) ([]market.Trade, error) {
			mu.Lock()
			took, fails := time.Duration(r.IntN(500))*time.Millisecond, r.IntN(5) == 0
			mu.Unlock()
			time.Sleep(took / 2)
			mu.Lock()
			l := slices.Clone(all[max(0, len(all)-keeps):])
			for n := r.IntN(4); n > 0 && len(l) > 0 && now()-l[len(l)-1].Time < stamp.Time(5*time.Second); n-- {
				l = l[:len(l)-1] // a server that is behind
			}
			mu.Unlock()
			time.Sleep(took / 2)
			if fails {
				return nil, errors.New("no reply")
			}
			return l, nil
		}, keeps),
		Trade: func(e *market.Trade) { mu.Lock(); defer mu.Unlock(); count[e.ID]++ },
		Gap:   func(g market.Gap) { mu.Lock(); defer mu.Unlock(); gaps[g.After] = g.Next },
		Refill: func(f *market.Refill) {
			mu.Lock()
			defer mu.Unlock()
			if gaps[f.After] != f.Next {
				t.Errorf("a Refill of %d to %d without a Gap", f.After, f.Next)
			}
			delete(gaps, f.After)
			for i := range f.Trades {
				count[f.Trades[i].ID]++
			}
			for id := f.After + 1; id < f.Next; id++ {
				if count[id] == 0 {
					lost[id] = true
					if !f.Lost {
						t.Errorf("%d is missing, and it is not Lost", id)
					}
				}
			}
		},
	})
	defer x.Close()
	x.Add("A", 0, 0)
	x.Gap(market.Gap{Symbol: "A"})
	broken := 0
	for id := range int64(2000) {
		mu.Lock()
		pause := time.Duration(r.IntN(200)) * time.Millisecond
		if r.IntN(100) == 0 {
			pause = time.Duration(r.IntN(40)) * time.Second
		}
		mu.Unlock()
		time.Sleep(pause)
		e := market.Trade{Symbol: "A", ID: id, Time: now()}
		mu.Lock()
		all = append(all, e)
		cut, miss := r.IntN(200) == 0, r.IntN(50) == 0
		n := r.IntN(60)
		mu.Unlock()
		switch {
		case broken > 0:
			if broken--; broken == 0 {
				x.Gap(market.Gap{Symbol: "A"})
			}
		case cut:
			broken = n + 1
		case !miss:
			x.Trade(&e)
		}
	}
	x.Gap(market.Gap{Symbol: "A"})
	time.Sleep(5 * time.Minute)
	mu.Lock()
	defer mu.Unlock()
	for id := range int64(2000) {
		if n := count[id]; n > 1 || n == 0 && !lost[id] {
			t.Errorf("trade %d has come %d times", id, n)
		}
	}
	if len(gaps) > 0 || len(lost) > 600 || keeps == 1000 && len(lost) > 0 {
		t.Errorf("open gaps %v, %d lost", gaps, len(lost))
	}
}
