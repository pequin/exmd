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

	"github.com/pequin/exmd/internal/binance/internal/wire"
	"github.com/pequin/exmd/internal/market"
	"github.com/pequin/exmd/internal/stamp"
)

// Source asks the exchange for the trades after one number and before another,
// the oldest first. next 0: up to the last one. A negative after other than -1:
// it is not known where to begin, and the last trades will do.
type Source func(ctx context.Context, symbol string, after, next int64) (Found, error)

// Found is what a Source has found.
type Found struct {
	Trades []market.Trade
	Agg    []market.AggTrade
	Lost   bool // as in market.Refill
	More   bool // there are more after these: ask again
	Behind bool // the server does not know of all of them yet
}

// last returns the last trade and its time.
func (f *Found) last() (id int64, at stamp.Time) {
	id = unknown
	if n := len(f.Agg); n > 0 {
		id, at = f.Agg[n-1].Last, f.Agg[n-1].Time
	}
	if n := len(f.Trades); n > 0 {
		id, at = max(id, f.Trades[n-1].ID), f.Trades[n-1].Time
	}
	return id, at
}

const (
	page  = 1000 // the most that the exchange returns in one reply
	pages = 50   // in one Found
)

// Recent is a request for the last trades of a symbol, the oldest first.
type Recent func(ctx context.Context, symbol string, limit int) ([]market.Trade, error)

// History is a request for trades from a number on.
type History func(ctx context.Context, symbol string, from int64, limit int) ([]market.Trade, error)

// Aggs is a request for trades from the AggTrade with a number on; 0: the last.
type Aggs func(ctx context.Context, symbol string, from int64, limit int) ([]market.AggTrade, error)

// FromRecent is a Source that has only the last trades, most of them.
func FromRecent(ask Recent, most int) Source {
	return func(ctx context.Context, symbol string, after, next int64) (Found, error) {
		l, err := ask(ctx, symbol, most)
		if err != nil {
			return Found{}, err
		}
		return among(l, after, next), nil
	}
}

// among takes from the last trades those between two numbers.
func among(l []market.Trade, after, next int64) Found {
	if len(l) == 0 {
		return Found{Lost: next != 0, Behind: next != 0}
	}
	f := Found{Lost: after != unknown && l[0].ID > after+1, Behind: l[len(l)-1].ID < next-1}
	for len(l) > 0 && l[0].ID <= after {
		l = l[1:]
	}
	for next != 0 && len(l) > 0 && l[len(l)-1].ID >= next {
		l = l[:len(l)-1]
	}
	f.Trades = l
	return f
}

// FromHistory is a Source that has all trades. recent is for when it is not known
// where to begin; nil: from the first trade.
func FromHistory(ask History, recent Recent) Source {
	return func(ctx context.Context, symbol string, after, next int64) (f Found, err error) {
		if after == unknown {
			if recent != nil {
				return FromRecent(recent, page)(ctx, symbol, after, next)
			}
			after = -1
		}
		from := after + 1
		for range pages {
			l, err := ask(ctx, symbol, from, page)
			if err != nil {
				return Found{}, err
			}
			part := among(l, from-1, next)
			if from == after+1 {
				f.Lost = part.Lost
			}
			f.Trades = append(f.Trades, part.Trades...)
			switch {
			case len(l) > 0 && next != 0 && l[len(l)-1].ID >= next-1:
				return f, nil
			case len(l) < page:
				f.Behind = next != 0
				return f, nil
			}
			from = l[len(l)-1].ID + 1
		}
		f.More = true
		return f, nil
	}
}

// FromBoth is a Source that has the last trades by themselves and those of two
// days as AggTrades.
func FromBoth(recent Recent, aggs Aggs) Source {
	return func(ctx context.Context, symbol string, after, next int64) (Found, error) {
		l, err := recent(ctx, symbol, page)
		if err != nil {
			return Found{}, err
		}
		f := among(l, after, next)
		if !f.Lost {
			return f, nil
		}
		until := next
		if len(l) > 0 && (next == 0 || l[0].ID < next) {
			until = l[0].ID
		}
		o := older{ctx: ctx, symbol: symbol, ask: aggs, first: after + 1, until: until}
		if err := o.find(); err != nil {
			return Found{}, err
		}
		if err := o.read(); err != nil {
			return Found{}, err
		}
		f.Agg, f.Lost, f.More = o.found, o.lost, o.more
		if o.more {
			f.Trades = nil
			return f, nil
		}
		if n := len(o.found); n > 0 {
			f.Trades = among(f.Trades, o.found[n-1].Last, 0).Trades
		}
		return f, nil
	}
}

// older looks for the AggTrades that have the trades from first to until-1.
type older struct {
	ctx          context.Context
	symbol       string
	ask          Aggs
	first, until int64

	page  []market.AggTrade // where to begin
	found []market.AggTrade
	lost  bool
	more  bool
}

// tooOld is what the exchange says about what it does not have any more.
const tooOld = -4166

// find finds the page that has the trade first. An AggTrade has a number of its
// own and tells which trades are in it, but the exchange can be asked only by the
// former. So every page tells better where to look.
func (o *older) find() (err error) {
	if o.page, err = o.ask(o.ctx, o.symbol, 0, page); err != nil {
		return err
	}
	low, high := int64(1), int64(0) // the page to find begins at low or above, and below high
	for {
		if len(o.page) == 0 {
			o.lost = true
			return nil
		}
		a, b := &o.page[0], &o.page[len(o.page)-1]
		many := max(1, float64(b.Last-a.First+1)/float64(len(o.page))) // trades in one
		guess := int64(0)
		switch {
		case a.First > o.first: // too late
			high = a.ID
			guess = high - int64(float64(a.First-o.first)/many) - page/2
		case b.Last < o.first && high != 0: // too early
			low = b.ID + 1
			guess = low + int64(float64(o.first-b.Last)/many) - page/2
		default:
			return nil
		}
		for {
			if low >= high { // there is none that begins before it
				o.lost = a.First > o.first
				return nil
			}
			guess = min(max(guess, low), high-1)
			l, err := o.ask(o.ctx, o.symbol, guess, page)
			if e, ok := errors.AsType[*wire.Error](err); ok && e.Code == tooOld {
				low = guess + 1
				guess = low + (high-low)/2
				continue
			}
			if err != nil {
				return err
			}
			o.page = l
			break
		}
	}
}

// read reads from the page that has been found on.
func (o *older) read() (err error) {
	for n := 0; len(o.page) > 0; n++ {
		for i := range o.page {
			if a := &o.page[i]; a.Last >= o.first && a.First < o.until {
				o.found = append(o.found, *a)
			}
		}
		last := o.page[len(o.page)-1]
		if last.Last >= o.until-1 || len(o.page) < page {
			return nil
		}
		if n == pages && len(o.found) > 0 {
			o.more = true
			return nil
		}
		if o.page, err = o.ask(o.ctx, o.symbol, last.ID+1, page); err != nil {
			return err
		}
	}
	return nil
}

// Marked is a Source whose trades do not tell which of them are block trades;
// blocks is the last of those, of all symbols.
func Marked(s Source, blocks func(ctx context.Context) ([]market.Trade, error)) Source {
	return func(ctx context.Context, symbol string, after, next int64) (Found, error) {
		f, err := s(ctx, symbol, after, next)
		if err != nil || len(f.Trades) == 0 {
			return f, err
		}
		l, err := blocks(ctx)
		if err != nil {
			return Found{}, err
		}
		is := map[int64]bool{}
		for i := range l {
			if l[i].Symbol == symbol {
				is[l[i].ID] = true
			}
		}
		for i := range f.Trades {
			if is[f.Trades[i].ID] {
				f.Trades[i].Kind = market.Block
			}
		}
		return f, nil
	}
}
