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

package options

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pequin/exmd/internal/binance/internal/derivatives/internal/limiter"
	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/market"
	"github.com/pequin/exmd/internal/stamp"
)

// venue has options; its clock is an hour ahead of ours.
type venue struct {
	set *pool.Set
	log text

	mu        sync.Mutex
	used      map[int64]int
	asked     map[string][]stamp.Time
	symbols   []Symbol
	exercises []market.Exercise // from their Time and 20 seconds on
	late      map[string]bool   // never there
	fail      error
}

func (v *venue) now() stamp.Time { return stamp.Time(time.Now().Add(time.Hour).UnixNano()) }

// text is a log that may be read while it is written.
type text struct {
	mu  sync.Mutex
	all strings.Builder
}

func (x *text) Write(p []byte) (int, error) {
	x.mu.Lock()
	defer x.mu.Unlock()
	return x.all.Write(p)
}

func (x *text) String() string {
	x.mu.Lock()
	defer x.mu.Unlock()
	return x.all.String()
}

func newVenue(t *testing.T) *venue {
	t.Helper()
	set, err := limiter.Open(pool.Config{Log: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	return &venue{set: set, used: map[int64]int{}, asked: map[string][]stamp.Time{}, late: map[string]bool{}}
}

func (v *venue) ask(ctx context.Context, name string, size, weight int) error {
	ticket, err := v.set.Acquire(ctx, pool.Call{Host: limiter.Options, Name: name, Size: size})
	if err != nil {
		return err
	}
	defer ticket.Lost()
	v.mu.Lock()
	now := v.now()
	v.asked[name] = append(v.asked[name], now)
	minute := int64(now) / int64(time.Minute)
	v.used[minute] += weight
	r := pool.Reply{Status: 200, Server: now / 1e6 * 1e6, Unit: time.Millisecond, Used: []pool.Usage{{Every: time.Minute, Count: v.used[minute]}}}
	err = v.fail
	v.mu.Unlock()
	time.Sleep(200 * time.Millisecond)
	ticket.Done(r)
	return err
}

// with changes the venue while it works.
func (v *venue) with(f func()) {
	v.mu.Lock()
	defer v.mu.Unlock()
	f()
}

func (v *venue) did(name string) []stamp.Time {
	v.mu.Lock()
	defer v.mu.Unlock()
	all := v.asked[name]
	delete(v.asked, name)
	return all
}

func (v *venue) Symbols(ctx context.Context) ([]Symbol, error) {
	if err := v.ask(ctx, "exchangeInfo", 0, 1); err != nil {
		return nil, err
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	var all []Symbol
	for _, s := range v.symbols {
		if s.Expiry > v.now() {
			all = append(all, s)
		}
	}
	return all, v.set.SetLimits(limiter.Options, []pool.Window{{Kind: pool.Weight, Every: time.Minute, Limit: 400}})
}

func (v *venue) Exercises(ctx context.Context, limit int) (all []market.Exercise, err error) {
	if err := v.ask(ctx, "exerciseHistory", 0, 3); err != nil {
		return nil, err
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	for _, e := range v.exercises {
		if e.Time+stamp.Time(20*time.Second) <= v.now() && !v.late[e.Symbol] {
			all = append(all, e)
		}
	}
	return all[max(0, len(all)-limit):], nil
}

func (v *venue) Tickers(ctx context.Context) ([]market.Ticker, error) {
	return []market.Ticker{{}}, v.ask(ctx, "ticker", pool.All, 40)
}

func seconds(all []stamp.Time, from stamp.Time) (s []int) {
	for _, at := range all {
		s = append(s, int(time.Duration(at-from).Round(time.Second)/time.Second))
	}
	return s
}

func (v *venue) open(h Handler) *Poll {
	return Open(Config{Set: v.set, Client: v, Log: slog.New(slog.NewTextHandler(&v.log, nil))}, h)
}

func TestSymbols(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := newVenue(t)
		v.symbols = []Symbol{{Symbol: "A", Expiry: v.now() + stamp.Time(1000*time.Hour)}}
		var n atomic.Int32
		p := v.open(Handler{Symbols: func([]Symbol) { n.Add(1) }})
		defer p.Close()
		p.Contract(nil) // too early to matter
		p.Gap(market.Gap{Symbol: "BTCUSDT", After: -1})
		time.Sleep(10*time.Minute + 5*time.Second)
		if asked := v.did("exchangeInfo"); len(asked) != 11 || n.Load() != 1 {
			t.Errorf("%d requests in 10 minutes, %d given out", len(asked), n.Load())
		}
		at := v.now()
		p.Contract(&market.Contract{Symbol: "B"})
		time.Sleep(12 * time.Second)
		v.with(func() { v.symbols = append(v.symbols, Symbol{Symbol: "B", Pending: true, Expiry: v.symbols[0].Expiry}) })
		time.Sleep(20 * time.Second)
		if s := seconds(v.did("exchangeInfo"), at); !slices.Equal(s, []int{0, 10, 20}) || n.Load() != 2 {
			t.Errorf("after %v s, %d given out", s, n.Load())
		}
		v.with(func() {
			if len(v.asked) != 0 {
				t.Error(v.asked)
			}
		})
	})
}

// TestExercises: after every expiry, until all of them are there.
func TestExercises(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := newVenue(t)
		first, second := v.now()+stamp.Time(3*time.Hour), v.now()+stamp.Time(5*time.Hour)
		v.symbols = []Symbol{{Symbol: "A", Expiry: first}, {Symbol: "B", Expiry: first}, {Symbol: "C", Expiry: second}, {Symbol: "D", Expiry: second}, {Symbol: "P", Expiry: second, Pending: true}}
		v.exercises = []market.Exercise{{Symbol: "OLD", Time: v.now() - stamp.Time(time.Hour)}, {Symbol: "A", Time: first}, {Symbol: "B", Time: first}, {Symbol: "C", Time: second}, {Symbol: "D", Time: second}}
		v.late["D"] = true
		var mu sync.Mutex
		var all []string
		given := func() []string { mu.Lock(); defer mu.Unlock(); return slices.Clone(all) }
		p := v.open(Handler{Exercises: func(list []market.Exercise) {
			mu.Lock()
			defer mu.Unlock()
			for _, e := range list {
				all = append(all, e.Symbol)
			}
		}})
		defer p.Close()
		time.Sleep(time.Minute)
		if got := given(); len(v.did("exerciseHistory")) != 1 || !slices.Equal(got, []string{"OLD"}) {
			t.Error("at the beginning", got)
		}
		time.Sleep(4 * time.Hour)
		if s, got := seconds(v.did("exerciseHistory"), first), given(); !slices.Equal(s, []int{5, 15, 30}) || !slices.Equal(got, []string{"OLD", "A", "B"}) {
			t.Error(s, got)
		}
		time.Sleep(4 * time.Hour)
		if s, got := seconds(v.did("exerciseHistory"), second), given(); !slices.Equal(s, []int{5, 15, 30, 60, 120, 300, 900}) || !slices.Equal(got, []string{"OLD", "A", "B", "C"}) {
			t.Error(s, got)
		}
		if s := v.log.String(); strings.Count(s, "data missing") != 1 || !strings.Contains(s, "what=exercises") || !strings.Contains(s, "count=1") {
			t.Error(s)
		}
	})
}

// TestTickers: once after the gaps of all assets, and once more for one that
// came too late.
func TestTickers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := newVenue(t)
		var n atomic.Int32
		p := v.open(Handler{Tickers: func([]market.Ticker) { n.Add(1) }})
		defer p.Close()
		time.Sleep(time.Minute)
		if len(v.did("ticker")) != 1 || n.Load() != 1 {
			t.Error("at the beginning", n.Load())
		}
		p.Gap(market.Gap{Symbol: "BTC-261225-50000-C", After: 5, Next: 9})
		time.Sleep(time.Minute)
		if len(v.did("ticker")) != 0 {
			t.Error("asked because of one option")
		}
		at := v.now()
		for range 8 {
			p.Gap(market.Gap{Symbol: "BTCUSDT", After: -1})
			time.Sleep(100 * time.Millisecond)
		}
		time.Sleep(time.Minute)
		if s := seconds(v.did("ticker"), at); !slices.Equal(s, []int{2}) { // 1.7
			t.Errorf("asked after %v s", s)
		}
		at = v.now()
		p.Gap(market.Gap{Symbol: "BTCUSDT", After: -1})
		time.Sleep(1100 * time.Millisecond) // the request is on its way
		p.Gap(market.Gap{Symbol: "ETHUSDT", After: -1})
		time.Sleep(time.Minute)
		if s := seconds(v.did("ticker"), at); !slices.Equal(s, []int{1, 2}) {
			t.Errorf("asked after %v s", s)
		}
		v.with(func() { v.fail = errors.New("x") })
		p.Gap(market.Gap{Symbol: "BTCUSDT", After: -1})
		time.Sleep(3 * time.Second)
		v.with(func() { v.fail = nil })
		n.Store(0)
		time.Sleep(time.Minute)
		if n.Load() != 1 {
			t.Errorf("after a failure %d", n.Load())
		}
	})
}
