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

// Package futures asks REST again and again for what the streams of futures do
package futures

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pequin/dnum"

	"github.com/pequin/exmd/internal/binance/internal/derivatives/internal/limiter"
	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/binance/internal/wire"
	"github.com/pequin/exmd/internal/market"
	"github.com/pequin/exmd/internal/stamp"
)

// venue is both markets: it keeps the limits as the real one does, and its clock
// is three hours behind ours.
type venue struct {
	t    *testing.T
	set  *pool.Set
	log  text
	took time.Duration

	mu       sync.Mutex
	weight   map[int64]int // by minute
	asked    []asked
	contract [2][]Symbol
	trades   map[string][]stamp.Time // that open interest is of
	silent   map[string]bool         // never counts a trade
	off      stamp.Time              // of the time of open interest
	delay    func(name string, kind market.RatioKind, at stamp.Time) time.Duration
	always   bool             // there are points without trades on USDⓈ-M, too
	paid     []market.Funding // from when on they are there, is their Time and a bit
	paidLate map[string]time.Duration
	most     int // of fundings in a reply
	risks    []market.Risk
	fund     stamp.Time
	sessions []market.Session
	prices   []market.Delivery
	parts    []market.Part
	fail     map[string]error // by the name of the request
}

type asked struct {
	at   stamp.Time
	name string // "openInterest BTCUSDT"
}

const behind = 3 * time.Hour

func (v *venue) now() stamp.Time { return stamp.Time(time.Now().Add(-behind).UnixNano()) }

func newVenue(t *testing.T) *venue {
	t.Helper()
	v := &venue{
		t: t, took: 50 * time.Millisecond, weight: map[int64]int{}, trades: map[string][]stamp.Time{}, silent: map[string]bool{},
		paidLate: map[string]time.Duration{}, most: 1000, fail: map[string]error{},
		delay: func(string, market.RatioKind, stamp.Time) time.Duration { return 50 * time.Second },
	}
	var err error
	if v.set, err = limiter.Open(pool.Config{Log: slog.New(slog.DiscardHandler)}); err != nil {
		t.Fatal(err)
	}
	return v
}

func (v *venue) open(h Handler) *Poll {
	return Open(Config{Set: v.set, Linear: side{v, 0}, Inverse: side{v, 1}, Log: slog.New(slog.NewTextHandler(&v.log, nil))}, h)
}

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

// ask is a request: it takes its time, and the limits must hold.
func (v *venue) ask(ctx context.Context, of int, name string, about string) error {
	host := []string{limiter.Linear, limiter.Inverse}[of]
	ticket, err := v.set.Acquire(ctx, pool.Call{Host: host, Name: name})
	if err != nil {
		return err
	}
	defer ticket.Lost()
	select {
	case <-time.After(v.took / 2):
	case <-ctx.Done():
		return ctx.Err()
	}
	v.mu.Lock()
	now := v.now()
	v.asked = append(v.asked, asked{now, strings.TrimSpace(strings.TrimPrefix(name, "futures/data/") + " " + about)})
	r := pool.Reply{Status: 200, Server: now / 1e6 * 1e6, Unit: time.Millisecond}
	failed := v.fail[name]
	if weight, ok := map[string]int{"exchangeInfo": 1, "openInterest": 1, "constituents": 1, "insuranceBalance": 40, "symbolAdlRisk": 1, "tradingSchedule": 5}[name]; ok || of == 1 && name == "fundingRate" {
		minute := int64(now) / int64(time.Minute)
		v.weight[minute] += max(weight, 1)
		r.Used = []pool.Usage{{Every: time.Minute, Count: v.weight[minute]}}
		if v.weight[minute] > 2400 {
			v.t.Errorf("%d used in a minute", v.weight[minute])
		}
	}
	v.mu.Unlock()
	time.Sleep(v.took / 2)
	ticket.Done(r)
	return failed
}

// did returns the requests whose names begin so, and forgets all.
func (v *venue) did(prefix string) (found []asked) {
	v.mu.Lock()
	defer v.mu.Unlock()
	for _, a := range v.asked {
		if strings.HasPrefix(a.name, prefix) {
			found = append(found, a)
		}
	}
	v.asked = nil
	return found
}

// with changes the venue while it works.
func (v *venue) with(f func()) {
	v.mu.Lock()
	defer v.mu.Unlock()
	f()
}

type side struct {
	*venue
	of int
}

func (s side) Symbols(ctx context.Context) ([]Symbol, error) {
	if err := s.ask(ctx, s.of, "exchangeInfo", ""); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.contract[s.of]), s.set.SetLimits([]string{limiter.Linear, limiter.Inverse}[s.of], []pool.Window{{Kind: pool.Weight, Every: time.Minute, Limit: 2400}})
}

// counts is how long a trade takes to be in the open interest.
const counts = 6 * time.Second

func (s side) OpenInterest(ctx context.Context, symbol string) (o market.OpenInterest, err error) {
	if err := s.ask(ctx, s.of, "openInterest", symbol); err != nil {
		return o, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	o = market.OpenInterest{Symbol: symbol, Time: 1}
	for i, at := range s.trades[symbol] {
		if at+stamp.Time(counts) <= s.now() && !(s.silent[symbol] && i > 0) {
			o.Time = max(o.Time, at+s.off)
		}
	}
	return o, nil
}

func (s side) Ratios(ctx context.Context, kind market.RatioKind, name string, from stamp.Time, limit int) (all []market.Ratio, err error) {
	names := []string{"globalLongShortAccountRatio", "topLongShortAccountRatio", "topLongShortPositionRatio"}
	if err := s.ask(ctx, s.of, "futures/data/"+names[kind], fmt.Sprint(name, " ", limit)); err != nil {
		return nil, err
	}
	if from != 0 {
		s.t.Error("from", from)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	for at := now - now%step - 500*step; at <= now; at += step {
		traded := s.of == 1 || s.always
		if !traded {
			i, _ := slices.BinarySearch(s.trades[name], at-step)
			traded = i < len(s.trades[name]) && s.trades[name][i] < at
		}
		if traded && at+stamp.Time(s.delay(name, kind, at)) <= now {
			all = append(all, market.Ratio{Symbol: name, Kind: kind, Time: at})
		}
	}
	return all[max(0, len(all)-limit):], nil
}

func (s side) Fundings(ctx context.Context, symbol string, from stamp.Time, limit int) (all []market.Funding, err error) {
	if err := s.ask(ctx, s.of, "fundingRate", symbol); err != nil {
		return nil, err
	}
	if s.of == 1 && symbol == "" {
		s.t.Error("COIN-M wants a symbol")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, f := range s.paid {
		if late, ok := s.paidLate[f.Symbol]; ok && s.now() < f.Time+stamp.Time(late) || f.Time > s.now() {
			continue
		}
		if (f.Symbol == symbol || symbol == "" && !strings.HasSuffix(f.Symbol, "_PERP")) && f.Time >= from {
			all = append(all, f)
		}
	}
	limit = min(limit, s.most)
	if from == 0 {
		return all[max(0, len(all)-limit):], nil
	}
	return all[:min(len(all), limit)], nil
}

func (s side) Index(ctx context.Context, pair string) (*market.Index, error) {
	if err := s.ask(ctx, s.of, "constituents", pair); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return &market.Index{Symbol: pair, Parts: slices.Clone(s.parts), Event: s.now()}, nil
}

func (s side) Deliveries(ctx context.Context, pair string) (all []market.Delivery, err error) {
	if err := s.ask(ctx, s.of, "futures/data/delivery-price", pair); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, d := range s.prices {
		if d.Pair == pair {
			all = append(all, d)
		}
	}
	return all, nil
}

func (s side) FundingTerms(ctx context.Context) ([]market.FundingTerms, error) {
	return []market.FundingTerms{{Symbol: "BTCUSDT"}}, s.ask(ctx, 0, "fundingInfo", "")
}

func (s side) Risks(ctx context.Context) ([]market.Risk, error) {
	err := s.ask(ctx, 0, "symbolAdlRisk", "")
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.risks), err
}

func (s side) Insurance(ctx context.Context) ([]market.InsuranceFund, error) {
	err := s.ask(ctx, 0, "insuranceBalance", "")
	s.mu.Lock()
	defer s.mu.Unlock()
	return []market.InsuranceFund{{Symbols: []string{"BTCUSDT"}, Time: s.fund}}, err
}

func (s side) Sessions(ctx context.Context) ([]market.Session, error) {
	err := s.ask(ctx, 0, "tradingSchedule", "")
	s.mu.Lock()
	defer s.mu.Unlock()
	all := slices.Clone(s.sessions)
	for i := range all {
		all[i].Event = s.now()
	}
	return all, err
}

func perpetual(symbol, pair string) Symbol {
	return Symbol{Symbol: symbol, Pair: pair, Contract: "PERPETUAL", Delivery: stamp.Time(time.Date(2100, 12, 25, 8, 0, 0, 0, time.UTC).UnixNano())}
}

// many is n contracts of USDⓈ-M.
func many(n int) (all []Symbol) {
	for i := range n {
		all = append(all, perpetual(fmt.Sprintf("C%dUSDT", i), fmt.Sprintf("C%dUSDT", i)))
	}
	return all
}

// trade makes a trade and tells the Poll of it.
func (v *venue) trade(p *Poll, symbol string) stamp.Time {
	v.mu.Lock()
	at := v.now() / 1e6 * 1e6
	v.trades[symbol] = append(v.trades[symbol], at)
	v.mu.Unlock()
	p.Trade(&market.Trade{Symbol: symbol, Time: at, Price: dnum.Decimal{}})
	return at
}

// box keeps what a Handler gets.
type box[T any] struct {
	mu  sync.Mutex
	all []T
	at  []time.Time
}

func (b *box[T]) put(v T) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.all, b.at = append(b.all, v), append(b.at, time.Now())
}

func (b *box[T]) take() ([]T, []time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	all, at := b.all, b.at
	b.all, b.at = nil, nil
	return all, at
}

// until sleeps until so long after the next round moment of the exchange.
func (v *venue) until(every, after time.Duration) stamp.Time {
	now := v.now()
	next := now - now%stamp.Time(every) + stamp.Time(every)
	time.Sleep(time.Duration(next-now) + after)
	return next
}

func seconds(all []asked, from stamp.Time) (s []int) {
	for _, a := range all {
		if a.at < from {
			continue
		}
		s = append(s, int(time.Duration(a.at-from).Round(time.Second)/time.Second))
	}
	return s
}

// TestInterest: 3 seconds after the first trade, again 2 seconds later until it
// is counted, and hardly ever without trades.
func TestInterest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := newVenue(t)
		v.contract[0] = many(2)
		var got box[market.OpenInterest]
		p := v.open(Handler{Interest: got.put})
		defer p.Close()
		p.Follow(v.contract[0], nil) // before anything is known
		time.Sleep(time.Second)
		if n := len(v.did("openInterest")); n != 2 {
			t.Fatalf("%d at the beginning", n)
		}
		got.take()

		// One trade, and others right after it that do not put it off.
		first := v.trade(p, "C0USDT")
		var last stamp.Time
		for range 20 {
			time.Sleep(100 * time.Millisecond)
			last = v.trade(p, "C0USDT")
		}
		p.Trade(&market.Trade{Symbol: "C1USDT", Time: last, Kind: market.None}) // is no trade
		p.Trade(&market.Trade{Symbol: "XUSDT", Time: last})                     // is not followed
		time.Sleep(20 * time.Second)
		if s := seconds(v.did("openInterest"), first); !slices.Equal(s, []int{3, 5, 7, 9}) {
			t.Errorf("asked after %v s", s)
		}
		all, _ := got.take()
		if n := len(all); n != 2 || all[n-1].Time != last { // what was counted after 7 s, and all
			t.Errorf("%v, the last trade was at %v", all, last)
		}

		// How urgent it is, depends on the first trade that is not counted, and
		// not on when there were trades before.
		time.Sleep(time.Hour)
		c := (*p.contracts.Load())["C0USDT"]
		first = v.trade(p, "C0USDT")
		time.Sleep(4 * time.Second) // asked for once, for nothing
		v.trade(p, "C0USDT")
		if x := c.plan(); x.Since != first {
			t.Errorf("out of date since %v, want %v", x.Since.Time(), first.Time())
		}
		time.Sleep(time.Minute)
		v.did("")
		got.take()

		// The exchange tells a millisecond less than the stream.
		v.with(func() { v.off = -stamp.Time(time.Millisecond) })
		first = v.trade(p, "C0USDT")
		time.Sleep(time.Minute)
		if s := seconds(v.did("openInterest C0USDT"), first); !slices.Equal(s, []int{3, 5, 7}) {
			t.Errorf("asked after %v s", s)
		}
		v.with(func() { v.off = 0 })
		time.Sleep(5 * time.Minute)
		v.did("")
		got.take()

		// No trades: once in 5 minutes. The same is not given out.
		time.Sleep(10 * time.Minute)
		if n := len(v.did("openInterest")); n != 4 {
			t.Errorf("%d requests without trades", n)
		}
		if all, _ := got.take(); len(all) != 0 {
			t.Error("given out again", all)
		}

		// The exchange never counts it.
		v.with(func() { v.silent["C1USDT"] = true })
		v.trade(p, "C1USDT")
		time.Sleep(10 * time.Second)
		v.did("")
		v.trade(p, "C1USDT")
		time.Sleep(time.Minute)
		if n := len(v.did("openInterest")); n < 9 || n > 10 {
			t.Errorf("%d requests for a trade that does not come", n)
		}
		v.with(func() { v.silent["C1USDT"] = false })
		next := v.trade(p, "C1USDT") // is not taken for one that is known
		time.Sleep(time.Minute)
		if all, _ := got.take(); len(all) == 0 || all[len(all)-1].Time != next {
			t.Errorf("%v, the last trade was at %v", all, next)
		}
	})
}

// TestInterestBusy: a contract that trades all the time is asked for every 2
// seconds; with 100 the limit does it.
func TestInterestBusy(t *testing.T) {
	for _, c := range []struct{ contracts, least, most int }{{1, 55, 61}, {40, 40 * 27, 40 * 31}, {300, 2000, 2050}} {
		t.Run(fmt.Sprint(c.contracts), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				v := newVenue(t)
				v.contract[0] = many(c.contracts)
				p := v.open(Handler{Interest: func(market.OpenInterest) {}})
				defer p.Close()
				time.Sleep(time.Second)
				p.Follow(v.contract[0], nil)
				trades := time.NewTicker(500 * time.Millisecond)
				defer trades.Stop()
				begin := v.now()
				for v.now() < begin+stamp.Time(4*time.Minute) {
					<-trades.C
					for _, s := range v.contract[0] {
						v.trade(p, s.Symbol)
						v.with(func() { v.trades[s.Symbol] = v.trades[s.Symbol][max(0, len(v.trades[s.Symbol])-30):] })
					}
				}
				from := begin - begin%stamp.Time(time.Minute) + stamp.Time(time.Minute)
				perMinute, each := 0, map[string]int{}
				minutes := 2
				for _, a := range v.did("openInterest") {
					if a.at >= from && a.at < from+stamp.Time(2*time.Minute) {
						perMinute++
						each[a.name]++
					}
				}
				if c.contracts == 1 {
					minutes = 1 // 30 a minute
				}
				if n := perMinute / minutes; n < c.least || n > c.most {
					t.Errorf("%d a minute, want %d to %d", n, c.least, c.most)
				}
				least, most := 1<<30, 0
				for _, n := range each {
					least, most = min(least, n), max(most, n)
				}
				if len(each) != c.contracts || most-least > 3 {
					t.Errorf("of %d contracts, %d to %d times", len(each), least, most)
				}
			})
		})
	}
}

// TestRatios: every point comes once and in order, whenever it appears; where
// there are no trades nobody asks.
func TestRatios(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := newVenue(t)
		v.contract[0], v.contract[1] = many(2), []Symbol{perpetual("BTCUSD_PERP", "BTCUSD"), perpetual("BTCUSD_270326", "BTCUSD")}
		var got box[[]market.Ratio]
		p := v.open(Handler{Ratios: got.put})
		defer p.Close()
		v.with(func() { v.trades["C0USDT"] = []stamp.Time{v.now() - 3*step} }) // before we begin
		time.Sleep(time.Second)
		p.Follow(v.contract[0], v.contract[1])
		time.Sleep(20 * time.Second)
		if n := len(v.did("")); n != 9+2 {
			t.Errorf("%d requests at the beginning, want 3 for each contract and pair, and exchangeInfo", n)
		}
		all, _ := got.take()
		if len(all) != 6 { // the quiet contract has none
			t.Errorf("%d lists at the beginning", len(all))
		}
		// The first two steps may have had trades; in one we know that.
		at := v.until(5*time.Minute, -time.Minute)
		v.trade(p, "C0USDT")
		time.Sleep(14 * time.Minute)
		by := map[string][]int{}
		for _, a := range v.did("global") {
			name := strings.Fields(a.name)[1]
			by[name] = append(by[name], seconds([]asked{a}, at)...)
		}
		if !slices.Equal(by["C1USDT"], []int{360, 660}) || !slices.Equal(by["C0USDT"], []int{60, 660}) || !slices.Equal(by["BTCUSD"], []int{60, 360, 660}) {
			t.Error("asked after", by)
		}
		all, _ = got.take()
		coins := 0
		for _, list := range all {
			if list[0].Symbol == "BTCUSD" { // has points without trades
				coins += len(list)
			}
		}
		if coins != 12 { // that of the beginning came a bit later
			t.Errorf("%d points of a pair, want 12", coins)
		}

		// Nothing in this step, a trade in the next one.
		v.with(func() {
			v.delay = func(_ string, kind market.RatioKind, _ stamp.Time) time.Duration {
				return []time.Duration{50 * time.Second, 100 * time.Second, 200 * time.Second}[kind]
			}
		})
		v.until(5*time.Minute, time.Second)
		v.trade(p, "C0USDT")
		at = v.until(5*time.Minute, 4*time.Minute+50*time.Second)
		for kind, name := range map[market.RatioKind]string{market.Accounts: "global", market.TopAccounts: "topLongShortA", market.TopPositions: "topLongShortP"} {
			v.mu.Lock()
			old := slices.Clone(v.asked)
			v.mu.Unlock()
			var mine []asked
			for _, a := range v.did(name) {
				if strings.Contains(a.name, "C0USDT") && a.at > at {
					mine = append(mine, a)
				}
				if strings.Contains(a.name, "C1USDT") {
					t.Error("asked for", a.name)
				}
			}
			v.with(func() { v.asked = old })
			want := [][]int{{60}, {60, 90, 135}, {60, 90, 135, 185, 245}}[kind]
			if s := seconds(mine, at); !slices.Equal(s, want) {
				t.Errorf("%v: asked after %v s, want %v", kind, s, want)
			}
			if !strings.HasSuffix(mine[0].name, " 5") { // since the point that we have
				t.Error(mine[0].name)
			}
		}
		all, _ = got.take()
		mine := 0
		for _, list := range all {
			if list[0].Symbol == "C0USDT" {
				if mine++; len(list) != 1 || list[0].Time != at {
					t.Error(list, at)
				}
			}
		}
		if mine != 3 {
			t.Errorf("%d points of 3", mine)
		}
	})
}

// TestRatiosMissing: a point that never comes is not asked for for ever, and a
// quiet contract is asked for once a day.
func TestRatiosMissing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := newVenue(t)
		v.contract[0] = many(1)
		p := v.open(Handler{Ratios: func([]market.Ratio) {}})
		defer p.Close()
		v.with(func() { v.trades["C0USDT"] = []stamp.Time{v.now() - 3*step} })
		time.Sleep(time.Second)
		p.Follow(v.contract[0], nil)
		time.Sleep(time.Hour)
		v.did("")
		v.with(func() { v.delay = func(string, market.RatioKind, stamp.Time) time.Duration { return 48 * time.Hour } })
		v.trade(p, "C0USDT")
		at := v.until(5*time.Minute, time.Hour)
		if s := seconds(v.did("global"), at); !slices.Equal(s, []int{60, 90, 135, 185, 245, 305, 365}) {
			t.Errorf("asked after %v s", s)
		}
		time.Sleep(48 * time.Hour)
		if n := len(v.did("global")); n != 2 {
			t.Errorf("%d requests in two days", n)
		}

		// The stream has missed something: maybe trades.
		p.Gap(market.Gap{Symbol: "C0USDT"})
		p.Gap(market.Gap{Symbol: "XUSDT"})
		time.Sleep(6 * time.Minute)
		if n := len(v.did("global")); n == 0 {
			t.Error("not asked after a gap")
		}
	})
}

// TestRatiosFull is the reckoning of exmd_poll.md: how late the points come if
// the limit is just enough and if it is not. None is lost.
func TestRatiosFull(t *testing.T) {
	for _, c := range []struct {
		contracts, requests, median, most int
	}{{110, 530, 146, 330}, {400, 850, 258, 500}} {
		t.Run(fmt.Sprint(c.contracts), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				v := newVenue(t)
				v.took, v.always = 255*time.Millisecond, true
				v.contract[0] = many(c.contracts)
				delays := map[string]time.Duration{}
				v.delay = func(name string, kind market.RatioKind, at stamp.Time) time.Duration {
					k := fmt.Sprint(name, kind, at)
					d, ok := delays[k]
					if !ok {
						u := rand.Float64()
						for _, x := range [][4]float64{{0, .29, 0, 60}, {.29, .56, 60, 90}, {.56, .73, 90, 135}, {.73, .98, 135, 180}, {.98, 1, 180, 300}} {
							if u >= x[0] && u < x[1] {
								d = time.Duration((x[2] + (u-x[0])/(x[1]-x[0])*(x[3]-x[2])) * float64(time.Second))
							}
						}
						delays[k] = d
					}
					return d
				}
				var mu sync.Mutex
				var late []int
				newest := map[string]stamp.Time{}
				begin := v.now()
				p := v.open(Handler{Ratios: func(list []market.Ratio) {
					mu.Lock()
					defer mu.Unlock()
					for _, x := range list {
						k := fmt.Sprint(x.Symbol, x.Kind)
						if old := newest[k]; old != 0 && x.Time != old+step {
							// The exchange may have the newer one first.
							if x.Time <= old {
								t.Errorf("%s: %v after %v", k, x.Time.Time(), old.Time())
							}
						}
						newest[k] = x.Time
						if x.Time > begin+stamp.Time(25*time.Minute) {
							late = append(late, int(time.Duration(v.now()-x.Time)/time.Second))
						}
					}
				}})
				defer p.Close()
				time.Sleep(time.Second)
				p.Follow(v.contract[0], nil)
				// Trades in every step, a bit after its beginning.
				for range 14 {
					v.until(5*time.Minute, time.Second)
					for _, s := range v.contract[0] {
						p.Trade(&market.Trade{Symbol: s.Symbol, Time: v.now()})
					}
				}
				mu.Lock()
				defer mu.Unlock()
				slices.Sort(late)
				n := 0
				for _, a := range v.did("") {
					if a.at > begin+stamp.Time(25*time.Minute) && !strings.HasPrefix(a.name, "exchangeInfo") {
						n++
					}
				}
				n = n * 5 / 45
				t.Logf("%d requests in 5 minutes, points after %d s, 90 %% %d, at most %d", n, late[len(late)/2], late[len(late)*9/10], late[len(late)-1])
				if n > 860 || abs(n-c.requests) > 60 || abs(late[len(late)/2]-c.median) > 60 || late[len(late)-1] > c.most+60 {
					t.Error("want", c)
				}
			})
		})
	}
}

func abs(n int) int { return max(n, -n) }

// TestSymbols: every 5 minutes and after a change, given out only if different.
func TestSymbols(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := newVenue(t)
		v.contract[0] = many(1)
		var got, coins box[[]Symbol]
		p := v.open(Handler{Linear: got.put, Inverse: coins.put, Terms: func([]market.FundingTerms) {}})
		defer p.Close()
		p.Contract(nil) // too early to matter
		time.Sleep(time.Second)
		if n := len(v.did("exchangeInfo")); n != 2 {
			t.Errorf("%d at the beginning", n)
		}
		time.Sleep(20 * time.Minute)
		if n := len(v.did("exchangeInfo")); n != 8 {
			t.Errorf("%d in 20 minutes", n)
		}
		at := v.now()
		p.Contract(&market.Contract{Symbol: "C1USDT"})
		time.Sleep(15 * time.Second)
		v.with(func() { v.contract[0] = many(2) })
		time.Sleep(time.Minute)
		if s := seconds(v.did("exchangeInfo"), at); !slices.Equal(s, []int{0, 0, 10, 10, 20, 20, 40, 40}) {
			t.Errorf("asked after %v s", s)
		}
		if all, _ := got.take(); len(all) != 2 || len(all[1]) != 2 {
			t.Error(all)
		}
		if all, _ := coins.take(); len(all) != 1 {
			t.Error(all)
		}
		p.Contract(nil)
		time.Sleep(time.Minute)
		if s := len(v.did("fundingInfo")); s != 2 {
			t.Errorf("the terms after a change: %d", s)
		}
	})
}

// TestReckoned: what the exchange counts at round times.
func TestReckoned(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := newVenue(t)
		v.risks = []market.Risk{{Symbol: "A", Time: 1}}
		v.sessions = []market.Session{{Market: "EQUITY", Begin: 1, End: 2}}
		var risks box[[]market.Risk]
		var funds box[[]market.InsuranceFund]
		var sessions box[[]market.Session]
		p := v.open(Handler{Risks: risks.put, Insurance: funds.put, Sessions: sessions.put})
		defer p.Close()
		time.Sleep(time.Second)
		if n := len(v.did("symbolAdlRisk")); n != 1 {
			t.Errorf("%d at the beginning", n)
		}
		at := v.until(30*time.Minute, 4*time.Minute) // not there after a minute
		v.with(func() { v.risks = []market.Risk{{Symbol: "A", Time: 1}, {Symbol: "B", Time: at + 1}} })
		time.Sleep(25 * time.Minute)
		if s := seconds(v.did("symbolAdlRisk"), at); !slices.Equal(s, []int{60, 300}) {
			t.Errorf("risks asked after %v s", s)
		}
		at = v.until(30*time.Minute, 29*time.Minute)
		if s := seconds(v.did("symbolAdlRisk"), at); !slices.Equal(s, []int{60, 300, 900}) {
			t.Errorf("risks that do not come asked after %v s", s)
		}
		if all, _ := risks.take(); len(all) != 2 {
			t.Errorf("%d risks", len(all))
		}

		at = v.until(24*time.Hour, 0)
		v.did("")
		v.with(func() { v.fund = at + 1 })
		v.with(func() { v.sessions[0].End = 3 })
		time.Sleep(23 * time.Hour)
		n := map[string]int{}
		for _, a := range v.did("") {
			n[a.name]++
		}
		if n["insuranceBalance"] != 1 || n["tradingSchedule"] != 23 {
			t.Errorf("in a day %v", n)
		}
		if all, _ := funds.take(); len(all) != 2 {
			t.Errorf("%d funds", len(all))
		}
		if all, _ := sessions.take(); len(all) != 2 {
			t.Errorf("%d sessions", len(all))
		}
	})
}

// TestIndex: every pair at once when it is new, and then once a day.
func TestIndex(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := newVenue(t)
		v.contract[0] = append(many(48), Symbol{Symbol: "C0USDT_270326", Pair: "C0USDT", Contract: "CURRENT_QUARTER", Delivery: v.now() + 1000*hour})
		v.parts = []market.Part{{Exchange: "binance"}}
		var got box[*market.Index]
		p := v.open(Handler{Index: got.put})
		defer p.Close()
		time.Sleep(time.Second)
		p.Follow(v.contract[0], nil)
		time.Sleep(5 * time.Second)
		if n := len(v.did("constituents")); n != 48 {
			t.Errorf("%d for 48 pairs", n)
		}
		if all, _ := got.take(); len(all) != 48 {
			t.Errorf("%d given out", len(all))
		}
		time.Sleep(24 * time.Hour)
		asked := v.did("constituents")
		hours := map[int]int{}
		for _, a := range asked {
			hours[a.at.Time().Hour()]++
		}
		if len(asked) != 48 || len(hours) < 12 {
			t.Errorf("%d in a day, by hour %v", len(asked), hours)
		}
		if all, _ := got.take(); len(all) != 0 {
			t.Error("given out again")
		}
		v.with(func() { v.parts = append(v.parts, market.Part{Exchange: "okex"}) })
		v.with(func() { v.fail["constituents"] = &wire.Error{Status: 400, Code: -1121} })
		p.Follow(many(49)[48:], nil)
		time.Sleep(12 * time.Hour)
		if n := len(v.did("constituents")); n > 2 {
			t.Errorf("%d for a pair without an index", n)
		}
		v.with(func() { delete(v.fail, "constituents") })
		time.Sleep(24 * time.Hour)
		if all, _ := got.take(); len(all) != 1 || len(all[0].Parts) != 2 {
			t.Error(all)
		}
	})
}
