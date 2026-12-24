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

	fetchinverse "github.com/pequin/exmd/internal/binance/internal/derivatives/internal/fetch/inverse"
	fetchlinear "github.com/pequin/exmd/internal/binance/internal/derivatives/internal/fetch/linear"
	"github.com/pequin/exmd/internal/binance/internal/derivatives/internal/limiter"
	pollfutures "github.com/pequin/exmd/internal/binance/internal/derivatives/internal/poll/futures"
	"github.com/pequin/exmd/internal/binance/internal/derivatives/internal/query"
	streaminverse "github.com/pequin/exmd/internal/binance/internal/derivatives/internal/stream/inverse"
	streamlinear "github.com/pequin/exmd/internal/binance/internal/derivatives/internal/stream/linear"
	"github.com/pequin/exmd/internal/binance/internal/feed"
	"github.com/pequin/exmd/internal/binance/internal/poll"
	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/binance/internal/refill"
	"github.com/pequin/exmd/internal/binance/internal/roster"
	"github.com/pequin/exmd/internal/binance/internal/snapshot"
	"github.com/pequin/exmd/internal/journal"
	"github.com/pequin/exmd/internal/market"
)

// polled is what package poll/futures asks for, contract by contract.
const polled = Index | Interest | Payments

// futureLevels is how deep the snapshots are. The first costs a quarter of the
// second, so that all books are there soon.
var futureLevels = []int{100, 1000}

// futures is linear and inverse. One Poll asks for both.
type futures struct {
	set     *pool.Set
	poll    *pollfutures.Poll
	ranks   *ranks
	linear  *side // nil: not opened
	inverse *side

	fetchLinear  *fetchlinear.Client
	fetchInverse *fetchinverse.Client
	query        *query.Client

	books  *poll.Queue // the snapshots that come by WS-API
	retail *poll.Queue // and those that only REST has

	refused struct { // WS-API does not know the contracts of inverse
		sync.Mutex
		until time.Time
	}
	follow sync.Mutex // of side.wanted
	stops  []func()
	cancel context.CancelFunc
	group  sync.WaitGroup
}

// side is one of the two markets.
type side struct {
	of      *futures
	inverse bool
	h       events
	data    Data // that there is somebody for
	trades  *refill.Trades
	books   *snapshot.Books
	retail  *snapshot.Books // nil on inverse
	roster  *roster.Roster[Contract, Want]
	parts   []part
	spares  []*spare
	busiest [2]atomic.Pointer[string] // the contract to ask about if a stream is silent: of Trades and of Depth
	pairs   map[string]Data           // of chosen; of the roster
	wanted  []Contract                // that the Poll has to ask for; under futures.follow
	// chosen is what is wanted, by contract and by pair.
	chosen sync.Map
}

// part is a stream that brings a kind of data by contract.
type part struct {
	data    Data
	on, off func(c *Contract)
}

// events is what the two markets have in common.
type events struct {
	contracts    func([]Contract)
	trades       func(*market.Trade)
	agg          func(*market.AggTrade)
	refill       func(*market.Refill)
	diffs        func(*market.Diff)
	book         func(*market.Book, []market.Diff)
	quotes       func(*market.Quote)
	liquidations func(*market.Liquidation)
	index        func(*market.Index)
	interest     func(market.OpenInterest)
	ratios       func([]market.Ratio)
	fundings     func([]market.Funding)
	deliveries   func([]market.Delivery)
	gap          func(Data, market.Gap)
}

// complete puts in functions that do nothing for those that are missing. It
// returns for which data there is somebody.
func (e *events) complete() (d Data) {
	for data, is := range map[Data]bool{
		Trades:       oneOf(or(&e.trades, nothing[market.Trade]), or(&e.agg, nothing[market.AggTrade]), or(&e.refill, nothing[market.Refill])),
		Depth:        oneOf(or(&e.diffs, nothing[market.Diff]), or(&e.book, noBook)),
		Quotes:       or(&e.quotes, nothing[market.Quote]),
		Liquidations: or(&e.liquidations, nothing[market.Liquidation]),
		Index:        or(&e.index, nothing[market.Index]),
		Interest:     oneOf(or(&e.interest, func(market.OpenInterest) {}), or(&e.ratios, noList[market.Ratio])),
		Payments:     oneOf(or(&e.fundings, noList[market.Funding]), or(&e.deliveries, noList[market.Delivery])),
	} {
		if is {
			d |= data
		}
	}
	or(&e.contracts, noList[Contract])
	or(&e.gap, noGap)
	return d
}

// oneOf reports whether any is true; all of them are worked out.
func oneOf(all ...bool) bool {
	for _, x := range all {
		if x {
			return true
		}
	}
	return false
}

func openFutures(h Handler, c clients, logger *slog.Logger) *futures {
	f := &futures{
		set: c.set, ranks: newRanks(),
		fetchLinear: fetchlinear.Open(c.linear), fetchInverse: fetchinverse.Open(c.inverse), query: query.Open(c.query),
	}
	f.books = poll.Open(poll.Config{Set: c.set, Call: pool.Call{Host: limiter.LinearQuery, Name: "depth", Size: 1000}, Log: logger})
	f.retail = poll.Open(poll.Config{Set: c.set, Call: pool.Call{Host: limiter.Linear, Name: "rpiDepth"}, Share: snapshotShare, Log: logger})

	ctx, cancel := context.WithCancel(context.Background())
	f.cancel = cancel
	f.group.Go(func() { f.unlock(ctx) })

	l, i := h.Linear, h.Inverse
	if some(l) {
		f.linear = f.side(false, logger, events{
			l.Contracts, l.Trades, l.Agg, l.Refill, l.Diffs, l.Book, l.Quotes, l.Liquidations,
			l.Index, l.Interest, l.Ratios, l.Fundings, l.Deliveries, l.Gap,
		})
		if l.RetailDiffs != nil || l.RetailBook != nil {
			f.linear.data |= RetailDepth
		}
		if l.Fundings != nil && l.Deliveries == nil {
			f.linear.data &^= Payments // those of linear come by themselves
		}
	}
	if some(i) {
		f.inverse = f.side(true, logger, events{
			i.Contracts, i.Trades, i.Agg, i.Refill, i.Diffs, i.Book, i.Quotes, i.Liquidations,
			i.Index, i.Interest, i.Ratios, i.Fundings, i.Deliveries, i.Gap,
		})
		if i.IndexPrice != nil {
			f.inverse.data |= Index
		}
		if i.Marks != nil {
			f.inverse.data |= Mark
		}
		if i.Tickers != nil {
			f.inverse.data |= Ticker
		}
	}

	// What has to be asked for. It gives the contracts to the rosters.
	p := pollfutures.Handler{Terms: l.Terms, Risks: l.Risks, Insurance: l.Insurance, Sessions: l.Sessions}
	if f.linear != nil {
		p.Linear = f.linear.roster.Update
	}
	if f.inverse != nil {
		p.Inverse = f.inverse.roster.Update
	}
	if l.Interest != nil || i.Interest != nil {
		p.Interest = f.interest
	}
	if l.Ratios != nil || i.Ratios != nil {
		p.Ratios = f.ratios
	}
	if l.Index != nil || i.Index != nil {
		p.Index = f.index
	}
	if l.Fundings != nil || i.Fundings != nil {
		p.Fundings = f.fundings
	}
	if l.Deliveries != nil || i.Deliveries != nil {
		p.Deliveries = f.deliveries
	}
	f.poll = pollfutures.Open(pollfutures.Config{Set: c.set, Linear: f.fetchLinear, Inverse: f.fetchInverse, Log: logger}, p)

	if f.linear != nil {
		f.openLinear(l, c.streamLinear, logger)
	}
	if f.inverse != nil {
		f.openInverse(i, c.streamInverse, logger)
	}
	f.stop(streamlinear.Tickers(c.streamLinear, func(t *market.Tickers) {
		f.ranks.take(t)
		if l.Tickers != nil {
			l.Tickers(t)
		}
	}))
	f.stop(streamlinear.Contracts(c.streamLinear, f.poll.Contract, func(market.Gap) { f.poll.Contract(nil) }))
	return f
}

// unlock opens the pool that the snapshots draw from. Its limit only WS-API itself
// tells. If that does not work, the last one that is known has to do: then every
// snapshot is tried there and comes from REST.
func (f *futures) unlock(ctx context.Context) {
	if err := f.query.Connect(ctx); err != nil && ctx.Err() == nil {
		_ = f.set.SetLimits(limiter.LinearQuery, nil) // there is such a host
	}
}

func (f *futures) stop(x interface{ Close() }) { f.stops = append(f.stops, x.Close) }

func (f *futures) close() {
	f.cancel()
	f.group.Wait()
	f.ranks.stop()
	for _, s := range []*side{f.linear, f.inverse} {
		if s != nil {
			s.roster.Close()
		}
	}
	f.poll.Close()
	for _, s := range []*side{f.linear, f.inverse} {
		if s != nil {
			for _, x := range s.spares {
				x.close()
			}
		}
	}
	for _, stop := range f.stops {
		stop()
	}
	f.books.Close()
	f.retail.Close()
	for _, s := range []*side{f.linear, f.inverse} {
		if s != nil {
			s.trades.Close()
		}
	}
	f.query.Close()
	f.fetchLinear.Close()
	f.fetchInverse.Close()
}

// side makes what both markets have, but for the streams.
func (f *futures) side(inverse bool, logger *slog.Logger, h events) *side {
	s := &side{of: f, inverse: inverse, h: h, pairs: map[string]Data{}}
	s.data = s.h.complete()
	name, host, recent, aggs, latest := "linear", limiter.Linear, f.fetchLinear.Trades, f.fetchLinear.AggTrades, f.fetchLinear.Tickers
	if inverse {
		name, host, recent, aggs, latest = "inverse", limiter.Inverse, f.fetchInverse.Trades, f.fetchInverse.AggTrades, f.fetchInverse.Tickers
	}
	logger = logger.With("market", name)
	s.trades = refill.Open(refill.Config{
		Source: refill.FromBoth(recent, aggs), Latest: latest, Parallel: 10, Log: logger,
		Clock: poll.Clock{Set: f.set, Call: pool.Call{Host: host, Name: "exchangeInfo"}},
		Trade: s.h.trades, Agg: s.h.agg, Refill: s.h.refill,
		Gap: func(g market.Gap) { f.poll.Gap(g); s.h.gap(Trades, g) },
	})
	s.books = snapshot.Open(snapshot.Config{
		Queue: f.books, Ask: s.book, Levels: futureLevels, Log: logger,
		Diff: s.h.diffs, Book: s.h.book, Gap: func(g market.Gap) { s.h.gap(Depth, g) },
	})
	s.roster = roster.Open(roster.Config[Contract, Want]{
		Name: func(c *Contract) string { return c.Symbol }, Data: s.need, List: s.h.contracts, Set: s.set, Done: s.done,
		Gone: func(c *Contract) { s.trades.Look(c.Symbol) }, // the last ones may have not come
		Back: func(c *Contract) { // nobody knows what has happened to its books
			s.books.Gap(market.Gap{Symbol: c.Symbol})
			if s.retail != nil {
				s.retail.Gap(market.Gap{Symbol: c.Symbol})
			}
			s.trades.Look(c.Symbol)
		},
		Linger: linger, Ready: f.ranks.ready,
	})
	return s
}

// stream makes a part of a Feed that has a stream for every contract.
func stream[E any](s *side, data Data, f *feed.Feed[E]) *feed.Feed[E] {
	s.of.stop(f)
	s.parts = append(s.parts, part{data,
		func(c *Contract) { f.Add(feed.Stream{Symbol: c.Symbol}) },
		func(c *Contract) { f.Remove(c.Symbol) },
	})
	return f
}

// busy is the contract to ask about; "" as long as none is wanted.
func (s *side) busy(i int) string {
	if p := s.busiest[i].Load(); p != nil {
		return *p
	}
	return ""
}

// watch has a Feed watched by one of the spares: 0 for Trades, 1 for Depth.
func watch(s *side, i int, l listener) {
	s.spares[i].over(l, func() string { return s.busy(i) })
}

func (s *side) trade(t *market.Trade) {
	s.spares[0].events.Add(1)
	s.of.poll.Trade(t)
	s.books.Trade(t)
	if s.retail != nil {
		s.retail.Trade(t)
	}
	s.trades.Trade(t)
}

func (s *side) diff(d *market.Diff) {
	s.spares[1].events.Add(1)
	s.books.Diff(d)
}

func (s *side) liquidationGap(g market.Gap) { s.h.gap(Liquidations, g) }

func (f *futures) openLinear(h Linear, c streamlinear.Config, logger *slog.Logger) {
	s := f.linear
	s.guard(logger.With("market", "linear"),
		func() streams { return streamlinear.AggTrades(c, s.trades.AggTrade, s.aggGap) },
		func() streams { return streamlinear.SlowDiffs(c, s.books.Diff, s.books.Gap) })
	or(&h.RetailDiffs, nothing[market.Diff])
	or(&h.RetailBook, noBook)
	s.retail = snapshot.Open(snapshot.Config{
		Queue: f.retail, Levels: []int{1000}, Log: logger.With("market", "linear retail"),
		Ask: func(ctx context.Context, symbol string, _ int) (*market.Book, error) {
			return f.fetchLinear.RetailBook(ctx, symbol)
		},
		Diff: h.RetailDiffs, Book: h.RetailBook, Gap: func(g market.Gap) { s.h.gap(RetailDepth, g) },
	})
	watch(s, 0, stream(s, Trades, streamlinear.Trades(c, s.trade, s.trades.Gap)))
	watch(s, 1, stream(s, Depth, streamlinear.Diffs(c, s.diff, s.books.Gap)))
	stream(s, RetailDepth, streamlinear.RetailDiffs(c, s.retail.Diff, s.retail.Gap))
	stream(s, Quotes, streamlinear.Quotes(c, s.h.quotes))
	stream(s, Liquidations, streamlinear.Liquidations(c, s.h.liquidations, s.liquidationGap))
	index := streamlinear.Indexes(c, s.h.index)
	f.stop(index)
	s.parts = append(s.parts, part{Index,
		func(c *Contract) {
			if c.Underlying == "INDEX" { // the others are silent
				index.Add(feed.Stream{Symbol: c.Symbol})
			}
		},
		func(c *Contract) { index.Remove(c.Symbol) },
	})

	or(&h.Marks, nothing[market.Marks])
	f.stop(streamlinear.Marks(c, func(m *market.Marks) { f.poll.Marks(m); h.Marks(m) }))
	if h.IndexPrices != nil {
		f.stop(streamlinear.IndexPrices(c, h.IndexPrices))
	}
	if h.Assets != nil {
		f.stop(streamlinear.Assets(c, h.Assets))
	}
	if h.Session != nil {
		f.stop(streamlinear.Sessions(c, h.Session))
	}
}

func (f *futures) openInverse(h Inverse, c streaminverse.Config, logger *slog.Logger) {
	s := f.inverse
	s.guard(logger.With("market", "inverse"),
		func() streams { return streaminverse.AggTrades(c, s.trades.AggTrade, s.aggGap) },
		func() streams { return streaminverse.SlowDiffs(c, s.books.Diff, s.books.Gap) })
	or(&h.Marks, nothing[market.Mark])
	or(&h.Tickers, nothing[market.Ticker])
	or(&h.IndexPrice, nothing[market.Index])
	watch(s, 0, stream(s, Trades, streaminverse.Trades(c, s.trade, s.trades.Gap)))
	watch(s, 1, stream(s, Depth, streaminverse.Diffs(c, s.diff, s.books.Gap)))
	stream(s, Quotes, streaminverse.Quotes(c, s.h.quotes))
	stream(s, Liquidations, streaminverse.Liquidations(c, s.h.liquidations, s.liquidationGap))
	stream(s, Ticker, streaminverse.Tickers(c, h.Tickers))
	// The Poll has to know when payments are due.
	stream(s, Mark, streaminverse.Marks(c, func(m *market.Mark) {
		f.poll.Mark(m)
		if s.has(m.Symbol, Mark) {
			h.Marks(m)
		}
	}))
	prices := streaminverse.IndexPrices(c, h.IndexPrice)
	f.stop(prices)
	pairs := map[string]int{}
	s.parts = append(s.parts, part{Index,
		func(c *Contract) { share(pairs, prices, c.Pair, true) },
		func(c *Contract) { share(pairs, prices, c.Pair, false) },
	})
}

// need returns which streams a Want takes.
func (s *side) need(w Want) uint32 {
	d := w.Data & s.data
	if d&Payments != 0 && s.inverse {
		d |= Mark
	}
	if d != 0 {
		d |= Trades // they tell when to ask for what
	}
	return uint32(d)
}

// has reports whether a kind of data of a contract or a pair is wanted.
func (s *side) has(name string, d Data) bool {
	if s == nil {
		return false
	}
	x, ok := s.chosen.Load(name)
	return ok && x.(Data)&d != 0
}

func (s *side) set(c *Contract, w Want, on, off uint32) {
	weight := s.of.ranks.of(c.Symbol, s.inverse)
	s.chosen.Store(c.Symbol, w.Data&s.data)
	if Data(on)&Trades != 0 {
		s.trades.Add(c.Symbol, first(w.From), weight)
	}
	if Data(on)&Depth != 0 {
		s.books.Add(c.Symbol, weight, false)
	}
	if Data(on)&RetailDepth != 0 {
		s.retail.Add(c.Symbol, weight, false)
	}
	for i, d := range []Data{Trades, Depth} {
		if Data(on|off)&d != 0 {
			s.spares[i].set(c.Symbol, Data(on)&d != 0)
		}
	}
	for _, p := range s.parts {
		switch {
		case Data(on)&p.data != 0:
			p.on(c)
		case Data(off)&p.data != 0:
			p.off(c)
		}
	}
	if Data(off)&Trades != 0 {
		s.trades.Remove(c.Symbol)
	}
	if Data(off)&Depth != 0 {
		s.books.Remove(c.Symbol)
	}
	if Data(off)&RetailDepth != 0 {
		s.retail.Remove(c.Symbol)
	}
}

// done tells the Poll what to ask for.
func (s *side) done(wanted []Contract) {
	var l []Contract
	busiest, most := [2]string{}, [2]int64{-1, -1}
	pairs := map[string]Data{}
	for i := range wanted {
		c := &wanted[i]
		n := s.of.ranks.of(c.Symbol, s.inverse)
		for k, d := range []Data{Trades, Depth} {
			if n > most[k] && (d == Trades || s.has(c.Symbol, d)) {
				busiest[k], most[k] = c.Symbol, n
			}
		}
		if x, ok := s.chosen.Load(c.Symbol); ok && c.Pair != c.Symbol {
			pairs[c.Pair] |= x.(Data)
		}
		if s.has(wanted[i].Symbol, polled) {
			l = append(l, wanted[i])
		}
	}
	for k := range busiest {
		s.busiest[k].Store(&busiest[k])
	}
	// The price of a delivery comes when the contract has gone.
	for pair, old := range s.pairs {
		pairs[pair] |= old & Payments
	}
	for pair, d := range pairs {
		s.chosen.Store(pair, d)
	}
	s.pairs = pairs
	s.of.follow.Lock()
	defer s.of.follow.Unlock()
	s.wanted = l
	var linear, inverse []Contract
	if s.of.linear != nil {
		linear = s.of.linear.wanted
	}
	if s.of.inverse != nil {
		inverse = s.of.inverse.wanted
	}
	s.of.poll.Follow(linear, inverse)
}

// guard has other streams ready for those that the documentation of the exchange
// does not know: AggTrades for Trades and SlowDiffs for Diffs.
func (s *side) guard(logger *slog.Logger, aggs, slow func() streams) {
	recent, ask := s.of.fetchLinear.Trades, s.of.fetchLinear.Book
	if s.inverse {
		recent, ask = s.of.fetchInverse.Trades, s.of.fetchInverse.Book
	}
	s.spares = []*spare{
		newSpare(logger.With(journal.Stream, "@trade"), aggs, func(ctx context.Context) (func() bool, error) {
			l, err := recent(ctx, s.busy(0), 1)
			return func() bool { return len(l) > 0 && s.trades.Missing(&l[len(l)-1]) }, err
		}),
		newSpare(logger.With(journal.Stream, "@depth@0ms"), slow, func(ctx context.Context) (func() bool, error) {
			b, err := ask(ctx, s.busy(1), 5)
			return func() bool { return s.books.Missing(b.Symbol, b.Last) }, err
		}),
	}
}

// aggGap takes a Gap of AggTrades. It has numbers of its own, so only that the
// stream works now matters.
func (s *side) aggGap(g market.Gap) {
	if g.Next == 0 {
		s.trades.Look(g.Symbol)
	}
}

// book asks for a snapshot. WS-API has a limit of its own and is there for both
// markets, though its documentation tells only of linear. If it does not work or
// refuses, REST has the same.
func (s *side) book(ctx context.Context, symbol string, levels int) (*market.Book, error) {
	f := s.of
	refused := false
	f.refused.Lock()
	closed := s.inverse && time.Now().Before(f.refused.until)
	f.refused.Unlock()
	if !closed {
		b, err := f.query.Book(ctx, symbol, levels)
		if err == nil {
			return b, nil
		}
		refused = poll.Refused(err)
		if ctx.Err() != nil || refused && !s.inverse {
			return nil, err
		}
	}
	host, ask := limiter.Linear, f.fetchLinear.Book
	if s.inverse {
		host, ask = limiter.Inverse, f.fetchInverse.Book
	}
	b, err := rest(ctx, f.set, pool.Call{Host: host, Name: "depth", Size: levels}, func() (*market.Book, error) { return ask(ctx, symbol, levels) })
	if err == nil && refused {
		f.refused.Lock()
		f.refused.until = time.Now().Add(time.Hour)
		f.refused.Unlock()
	}
	return b, err
}

// at returns the market that a contract or a pair is of. Their names differ:
// those of inverse are in USD, and those of linear in USDT and the like.
func (f *futures) at(name string) *side {
	if f.inverse != nil {
		if _, ok := f.inverse.chosen.Load(name); ok {
			return f.inverse
		}
	}
	return f.linear
}

func (f *futures) interest(o market.OpenInterest) {
	if s := f.at(o.Symbol); s.has(o.Symbol, Interest) {
		s.h.interest(o)
	}
}

func (f *futures) ratios(l []market.Ratio) {
	if s := f.at(l[0].Symbol); s.has(l[0].Symbol, Interest) {
		s.h.ratios(l)
	}
}

func (f *futures) index(x *market.Index) {
	if s := f.at(x.Symbol); s.has(x.Symbol, Index) {
		s.h.index(x)
	}
}

func (f *futures) deliveries(l []market.Delivery) {
	if s := f.at(l[0].Pair); s.has(l[0].Pair, Payments) {
		s.h.deliveries(l)
	}
}

// fundings takes payments, those of one market at a time. Those of linear come
// of all contracts.
func (f *futures) fundings(l []market.Funding) {
	s := f.at(l[0].Symbol)
	if s == nil {
		return
	}
	if s.inverse {
		var chosen []market.Funding
		for i := range l {
			if s.has(l[i].Symbol, Payments) {
				chosen = append(chosen, l[i])
			}
		}
		if l = chosen; len(l) == 0 {
			return
		}
	}
	s.h.fundings(l)
}

// ranks is how much every contract is traded. It decides only who goes first at
// the beginning.
type ranks struct {
	ready chan struct{} // closed when enough is known, or it has taken too long

	mu     sync.Mutex
	timer  *time.Timer
	came   int
	volume map[string]float64
	quote  map[string]float64 // the same in the currency of the price, or in coins on inverse
}

func newRanks() *ranks {
	r := &ranks{ready: make(chan struct{}), volume: map[string]float64{}, quote: map[string]float64{}}
	r.timer = time.AfterFunc(patience, func() { close(r.ready) })
	return r
}

func (r *ranks) stop() { r.timer.Stop() }

func (r *ranks) take(t *market.Tickers) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := range t.List {
		x := &t.List[i]
		r.volume[x.Symbol], r.quote[x.Symbol] = x.Volume.Float64(), x.QuoteVolume.Float64()
	}
	if r.came++; r.came == ready && r.timer.Stop() {
		close(r.ready)
	}
}

// of returns the turnover of a contract in dollars, more or less.
func (r *ranks) of(symbol string, inverse bool) int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	if inverse {
		return int64(10 * r.volume[symbol]) // a contract is worth 10 dollars, of BTC 100
	}
	return int64(r.quote[symbol])
}
