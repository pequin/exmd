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
// not bring: open interest, how accounts are positioned, the funding that has
// been paid, and more. It takes USDⓈ-M and COIN-M together, because they share
// their limits.
//
// What to ask for next depends on what happens on the market, so a Poll has to
// be told of trades, marks and changes of contracts by the streams.
package futures

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pequin/exmd/internal/binance/internal/derivatives/internal/fetch/inverse"
	"github.com/pequin/exmd/internal/binance/internal/derivatives/internal/fetch/linear"
	"github.com/pequin/exmd/internal/binance/internal/derivatives/internal/limiter"
	"github.com/pequin/exmd/internal/binance/internal/poll"
	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/journal"
	"github.com/pequin/exmd/internal/market"
	"github.com/pequin/exmd/internal/stamp"
)

// Symbol is a contract that is traded.
type Symbol = linear.Symbol

// Common is the requests that both markets have in the same form.
type Common interface {
	Symbols(ctx context.Context) ([]Symbol, error)
	OpenInterest(ctx context.Context, symbol string) (market.OpenInterest, error)
	Ratios(ctx context.Context, kind market.RatioKind, name string, from stamp.Time, limit int) ([]market.Ratio, error)
	Fundings(ctx context.Context, symbol string, from stamp.Time, limit int) ([]market.Funding, error)
	Index(ctx context.Context, pair string) (*market.Index, error)
	Deliveries(ctx context.Context, pair string) ([]market.Delivery, error)
}

// Linear is a *linear.Client.
type Linear interface {
	Common
	FundingTerms(ctx context.Context) ([]market.FundingTerms, error)
	Risks(ctx context.Context) ([]market.Risk, error)
	Insurance(ctx context.Context) ([]market.InsuranceFund, error)
	Sessions(ctx context.Context) ([]market.Session, error)
}

var (
	_ Linear = (*linear.Client)(nil)
	_ Common = (*inverse.Client)(nil)
)

// Config is what a Poll is made of.
type Config struct {
	Set     *pool.Set    // of package limiter, the one that the clients have
	Linear  Linear       // a *linear.Client
	Inverse Common       // an *inverse.Client
	Log     *slog.Logger // nil: slog.Default
}

// Handler takes what comes. What has no function is not asked for, except
// Symbols, which the limits depend on. Only what is new is given out.
//
// Of one contract and kind, one call comes after another; others come at the
// same time, and the first ones maybe before Open returns. Do not change what is
// given. A function may call Follow, but not Close.
type Handler struct {
	Linear, Inverse func([]Symbol) // all contracts that are traded, when something about them has changed

	// Of the contracts that Follow names.
	Interest   func(market.OpenInterest)
	Ratios     func([]market.Ratio) // the new points of one kind of a contract, on COIN-M of a pair; the oldest first
	Index      func(*market.Index)  // what the index of a pair is made of
	Deliveries func([]market.Delivery)

	// Fundings is the payments, each of them once: of all contracts of USDⓈ-M
	// and of those of COIN-M that Follow names. Those of one hour may come in
	// parts. The first ones are some of the past.
	Fundings func([]market.Funding)

	// Of all contracts.
	Terms     func([]market.FundingTerms) // of both markets
	Risks     func([]market.Risk)
	Insurance func([]market.InsuranceFund)
	Sessions  func([]market.Session)
}

const (
	symbolsEvery  = 5 * time.Minute
	termsEvery    = time.Hour
	sessionsEvery = time.Hour
	risksEvery    = 30 * time.Minute // so the exchange does
	day           = 24 * time.Hour   // and the insurance funds
)

var (
	// changed is when to ask for the contracts after the stream has told that
	// something about them has changed: REST may be behind it.
	changed = []time.Duration{0, 10 * time.Second, 20 * time.Second, 40 * time.Second}

	// reckoned is when to ask for what the exchange reckons anew at round times.
	reckoned = []time.Duration{time.Minute, 5 * time.Minute, 15 * time.Minute}
)

// Poll asks. It is safe for concurrent use.
type Poll struct {
	cfg   Config
	h     Handler
	log   *slog.Logger
	clock poll.Clock

	request, data, funding *poll.Queue // by pool

	contracts atomic.Pointer[map[string]*contract] // those that are followed, by symbol
	event     atomic.Int64                         // the last time that a contract changed, a stamp.Time
	started   atomic.Bool                          // the time of the exchange is known
	symbols   []*poll.Row
	terms     *poll.Row
	payments  [2]*payments // of USDⓈ-M and of COIN-M; nil if not asked for
	due       schedule
	delivered *deliveries

	follow sync.Mutex // one Follow at a time
	points map[key]*points
	parts  map[string]*parts
	rows   []*poll.Row // those that Open has made and that wait for the time of the exchange
}

// key is a pair or a contract of one market.
type key struct {
	inverse bool
	name    string
}

// Open starts to ask for the contracts, which opens the limits, and then for all
// that does not depend on Follow.
func Open(cfg Config, h Handler) *Poll {
	log := journal.New(cfg.Log).With(journal.Venue, "derivatives")
	queue := func(name string, even bool) *poll.Queue {
		return poll.Open(poll.Config{Set: cfg.Set, Call: pool.Call{Host: limiter.Linear, Name: name}, Even: even, Log: log})
	}
	p := &Poll{
		cfg: cfg, h: h, log: log, clock: poll.Clock{Set: cfg.Set, Call: pool.Call{Host: limiter.Linear, Name: "exchangeInfo"}},
		request: queue("openInterest", true), data: queue(statistics, false), funding: queue("fundingRate", false),
		points: map[key]*points{}, parts: map[string]*parts{},
	}
	p.contracts.Store(&map[string]*contract{})

	add := func(q *poll.Queue, name string, plan func() poll.Plan, ask poll.Ask) *poll.Row {
		r := q.Add(name, func() poll.Plan {
			if !p.started.Load() {
				return poll.Plan{}
			}
			return plan()
		}, ask)
		p.rows = append(p.rows, r)
		return r
	}
	if h.Fundings != nil {
		p.payments[0] = newPayments(p, false)
		p.payments[1] = newPayments(p, true)
		p.payments[0].row = add(p.funding, "fundings linear", p.payments[0].plan, p.payments[0].ask)
		p.payments[1].row = add(p.request, "fundings inverse", p.payments[1].plan, p.payments[1].ask)
	}
	if h.Terms != nil {
		l := &poll.List[[]market.FundingTerms]{Ask: cfg.Linear.FundingTerms, Give: h.Terms, Turns: p.turns()}
		l.Next = func([]market.FundingTerms) stamp.Time {
			return poll.First(l.Asked()+stamp.Time(termsEvery), l.After(stamp.Time(p.event.Load()), changed[0], changed[3]))
		}
		p.terms = add(p.funding, "terms", l.Plan, l.Request)
	}
	if h.Risks != nil {
		l := &poll.List[[]market.Risk]{Ask: cfg.Linear.Risks, Give: h.Risks, Turns: p.turns()}
		l.Next = func(last []market.Risk) stamp.Time {
			var newest stamp.Time
			for _, r := range last {
				newest = max(newest, r.Time)
			}
			return p.reckoned(&l.Turns, risksEvery, newest)
		}
		add(p.request, "risks", l.Plan, l.Request)
	}
	if h.Insurance != nil {
		l := &poll.List[[]market.InsuranceFund]{Ask: cfg.Linear.Insurance, Give: h.Insurance, Turns: p.turns()}
		l.Next = func(last []market.InsuranceFund) stamp.Time {
			var newest stamp.Time
			for _, f := range last {
				newest = max(newest, f.Time)
			}
			return p.reckoned(&l.Turns, day, newest)
		}
		add(p.request, "insurance", l.Plan, l.Request)
	}
	if h.Sessions != nil {
		l := &poll.List[[]market.Session]{Ask: cfg.Linear.Sessions, Give: h.Sessions, Same: sameSessions, Turns: p.turns()}
		l.Next = func([]market.Session) stamp.Time { return l.Asked() + stamp.Time(sessionsEvery) }
		add(p.request, "sessions", l.Plan, l.Request)
	}
	if h.Deliveries != nil {
		p.delivered = &deliveries{poll: p, turns: p.turns(), waiting: map[delivery]bool{}}
		p.delivered.row = add(p.data, "deliveries", p.delivered.plan, p.delivered.ask)
	}

	p.symbols = []*poll.Row{p.listed("symbols linear", cfg.Linear, h.Linear, 0), p.listed("symbols inverse", cfg.Inverse, h.Inverse, 1)}
	return p
}

// statistics is one of the requests of the pool data.
const statistics = "futures/data/globalLongShortAccountRatio"

func (p *Poll) turns() poll.Turns { return poll.Turns{Clock: p.clock} }

// listed is the row for the contracts of a market.
func (p *Poll) listed(name string, c Common, give func([]Symbol), of int) *poll.Row {
	l := &poll.List[[]Symbol]{Give: give, Turns: p.turns()}
	l.Ask = func(ctx context.Context) ([]Symbol, error) {
		all, err := c.Symbols(ctx)
		if err != nil {
			return nil, err
		}
		if f := p.payments[of]; f != nil {
			f.listed.Store(&all)
		}
		return all, nil
	}
	l.Next = func([]Symbol) stamp.Time {
		return poll.First(l.Asked()+stamp.Time(symbolsEvery), l.After(stamp.Time(p.event.Load()), changed...))
	}
	return p.request.Add(name, l.Plan, func(ctx context.Context) (func(), error) {
		give, err := l.Request(ctx)
		if err == nil && p.started.CompareAndSwap(false, true) {
			p.start()
		}
		return give, err
	})
}

// start wakes the rows that have waited for the time of the exchange.
func (p *Poll) start() {
	p.follow.Lock()
	defer p.follow.Unlock()
	for _, r := range p.rows {
		r.Wake()
	}
	for _, c := range *p.contracts.Load() {
		if c.row != nil {
			c.row.Wake()
		}
	}
	for _, x := range p.points {
		for _, r := range x.rows {
			r.Wake()
		}
	}
	for _, x := range p.parts {
		x.row.Wake()
	}
}

// reckoned returns when to ask for what the exchange reckons anew every so
// often: soon after that, until it is there.
func (p *Poll) reckoned(t *poll.Turns, every time.Duration, newest stamp.Time) stamp.Time {
	now, _ := p.clock.Now()
	begin := poll.Round(now, every)
	if newest < begin {
		if at := t.After(begin, reckoned...); at != 0 {
			return at
		}
	}
	return begin + stamp.Time(every+reckoned[0])
}

// sameSessions: when the exchange has looked at them last does not matter.
func sameSessions(a, b []market.Session) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		x, y := a[i], b[i]
		x.Event, y.Event = 0, 0
		if x != y {
			return false
		}
	}
	return true
}

// Close ends it. After it returns, nothing is given out any more. Close the
// clients after it.
func (p *Poll) Close() {
	for _, q := range []*poll.Queue{p.request, p.data, p.funding} {
		q.Close()
	}
}

// Follow tells for which contracts to ask, instead of those of the last call.
// What is known of those that stay is kept. A contract that is delivered within
// an hour, or has been, is remembered until its price has come, because by then
// it is not in Symbols any more.
func (p *Poll) Follow(linear, inverse []Symbol) {
	p.follow.Lock()
	defer p.follow.Unlock()
	old := *p.contracts.Load()
	now := make(map[string]*contract, len(linear)+len(inverse))
	names, pairs := map[key]bool{}, map[string]bool{}
	var quarterly []delivery
	for i, all := range [][]Symbol{linear, inverse} {
		of := i == 1
		for _, s := range all {
			k := key{of, s.Symbol}
			if of {
				k.name = s.Pair // the exchange has no ratios of a single contract
			}
			names[k], pairs[s.Pair] = true, true
			if p.points[k] == nil {
				p.points[k] = newPoints(p, k)
			}
			if p.parts[s.Pair] == nil && p.h.Index != nil {
				p.parts[s.Pair] = newParts(p, k.inverse, s.Pair)
			}
			c := old[s.Symbol]
			if c == nil {
				c = newContract(p, of, s, p.points[k].active)
			}
			now[s.Symbol] = c
			if quarter(s) {
				quarterly = append(quarterly, delivery{key{of, s.Pair}, s.Delivery})
			}
		}
	}
	p.contracts.Store(&now)
	for name, c := range old {
		if now[name] == nil && c.row != nil {
			c.row.Remove()
		}
	}
	for k, x := range p.points {
		if !names[k] {
			for _, r := range x.rows {
				r.Remove()
			}
			delete(p.points, k)
		}
	}
	for pair, x := range p.parts {
		if !pairs[pair] {
			x.row.Remove()
			delete(p.parts, pair)
		}
	}
	if p.delivered != nil {
		p.delivered.expect(quarterly)
	}
	if f := p.payments[1]; f != nil {
		f.row.Wake()
	}
}

// quarter reports whether a contract is delivered one day.
func quarter(s Symbol) bool { return strings.Contains(s.Contract, "QUARTER") }

// Trade tells of a trade of either market. It has to be called with all of the
// followed contracts: one that seems to have none is hardly asked for. It is
// quick, and calls for different contracts do not wait for each other.
func (p *Poll) Trade(t *market.Trade) {
	if t.Kind == market.None {
		return
	}
	if c := (*p.contracts.Load())[t.Symbol]; c != nil {
		c.trade(t.Time)
	}
}

// Gap tells that trades of a contract are missing.
func (p *Poll) Gap(g market.Gap) {
	if c := (*p.contracts.Load())[g.Symbol]; c != nil {
		now, _ := p.clock.Now()
		c.active.gap(now)
	}
}

// Marks tells when funding will be paid, on USDⓈ-M.
func (p *Poll) Marks(m *market.Marks) {
	for i := range m.List {
		p.due.mark(&m.List[i])
	}
}

// Mark is Marks for COIN-M, whose stream has one contract at a time.
func (p *Poll) Mark(m *market.Mark) { p.due.mark(m) }

// Contract tells that something about a contract has changed.
func (p *Poll) Contract(*market.Contract) {
	now, ok := p.clock.Now()
	if !ok {
		return // it has not been asked for the first time yet
	}
	p.event.Store(int64(now))
	for _, r := range p.symbols {
		r.Wake()
	}
	if p.terms != nil {
		p.terms.Wake()
	}
}
