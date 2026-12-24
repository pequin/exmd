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

// Package futures is what the requests of USDⓈ-M and COIN-M futures have in
// common. Which of them a market has, tell packages linear and inverse.
//
// Every method makes one request and returns what the exchange has replied, in
// the types of package market. When to ask for what is up to the caller.
//
// The errors are those of Client.Read of package rest. rest.ErrArgument is one
// that the exchange would refuse: it has not been asked.
package futures

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/pequin/dnum"
	"github.com/pequin/rscl"

	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/binance/internal/rest"
	"github.com/pequin/exmd/internal/binance/internal/wire"
	"github.com/pequin/exmd/internal/market"
	"github.com/pequin/exmd/internal/stamp"
)

// Market is one of the two.
type Market struct {
	Host    string // of package limiter
	URL     string
	Path    string // "/fapi/v1/"
	Inverse bool   // COIN-M: sizes are in contracts, and there are no orders for retail users
}

// Client makes the requests of one market. It is safe for concurrent use.
type Client struct {
	market Market
	set    *pool.Set
	rest   *rest.Client
}

// Open makes a client. It connects with the first request.
func Open(m Market, set *pool.Set, log *slog.Logger, options []rscl.Option) *Client {
	return &Client{m, set, rest.New(rest.Config{Host: m.Host, URL: m.URL, Set: set, Log: log, Options: options})}
}

// Close closes the connections. Requests on their way fail.
func (c *Client) Close() { c.rest.Close() }

// statistics is how the names of those requests begin that have a path of their
// own, the same on both markets.
const statistics = "futures/data/"

// request is a request by its name in the weights file. size is what its weight
// depends on, 0 if on nothing.
func (c *Client) request(name string, size int, q *rscl.Query) rest.Request {
	path := c.market.Path + name
	if strings.HasPrefix(name, statistics) {
		path = "/" + name
	}
	return rest.Request{Name: name, Size: size, Path: path, Query: q}
}

// Get makes a request that has no parameters.
func (c *Client) Get[T any](ctx context.Context, name string, read func(r *wire.Reader) T) (T, error) {
	return c.rest.Read(ctx, c.request(name, 0, nil), read)
}

// List is Get for a reply that is an array; read reads an element of it.
func (c *Client) List[T any](ctx context.Context, name string, read func(r *wire.Reader) T) ([]T, error) {
	return c.rest.List(ctx, c.request(name, 0, nil), read)
}

func number(n int64) string { return strconv.FormatInt(n, 10) }

// milli is a time as the exchange takes it.
func milli(t stamp.Time) int64 { return int64(t) / int64(time.Millisecond) }

// Symbol is a contract that is traded.
type Symbol struct {
	Symbol, Pair        string   // "BTCUSDT_270326", "BTCUSDT"
	Contract            string   // "PERPETUAL", "TRADIFI_PERPETUAL", "CURRENT_QUARTER", "NEXT_QUARTER"
	Underlying          string   // "COIN", "INDEX", "EQUITY", "KR_EQUITY"
	Tags                []string // more about it: "PoW", "Crypto"
	Base, Quote, Margin string

	// How many decimal places there may be. The steps are something else.
	BasePrecision, QuotePrecision, PricePrecision, SizePrecision int

	PriceStep, SizeStep dnum.Decimal // prices and sizes are multiples of these
	Worth               dnum.Decimal // of one contract in Quote, on COIN-M; 0 on USDⓈ-M, where sizes are in Base

	Onboard  stamp.Time // when trading began
	Delivery stamp.Time // of a perpetual contract: in the year 2100
	Orders   []string   // the types of orders: "LIMIT", "MARKET"
}

type info struct {
	windows []pool.Window
	symbols []Symbol
}

// Symbols is all contracts that are traded now. It tells the limiter what the
// limits are, too, and that opens the pool request: before the first Symbols of
// either market the others from that pool return pool.ErrClosed.
func (c *Client) Symbols(ctx context.Context) ([]Symbol, error) {
	i, err := c.Get(ctx, "exchangeInfo", c.readInfo)
	if err != nil {
		return nil, err
	}
	if err := c.set.SetLimits(c.market.Host, i.windows); err != nil {
		return nil, err
	}
	return i.symbols, nil
}

var (
	infoFields = wire.Need("rateLimits", "symbols")

	symbolNames = []string{
		"symbol", "pair", "contractType", "deliveryDate", "onboardDate", "baseAsset", "quoteAsset", "marginAsset", "pricePrecision", "quantityPrecision",
		"baseAssetPrecision", "quotePrecision", "underlyingType", "underlyingSubType", "filters", "orderTypes",
	}
	linearSymbol  = wire.Need(append(slices.Clone(symbolNames), "status")...)
	inverseSymbol = wire.Need(append(slices.Clone(symbolNames), "contractStatus", "contractSize")...)
)

func (c *Client) readInfo(r *wire.Reader) info {
	var i info
	fields := linearSymbol
	if c.market.Inverse {
		fields = inverseSymbol
	}
	for name := range r.Object(infoFields) {
		switch name {
		case "rateLimits":
			i.windows, _ = r.RateLimits()
		case "symbols":
			for range r.Array() {
				if s, traded := readSymbol(r, fields); traded {
					i.symbols = append(i.symbols, s)
				}
			}
		}
	}
	return i
}

func readSymbol(r *wire.Reader, fields *wire.Fields) (s Symbol, traded bool) {
	for name := range r.Object(fields) {
		switch name {
		case "symbol":
			s.Symbol = string(r.Text())
		case "pair":
			s.Pair = string(r.Text())
		case "contractType":
			s.Contract = string(r.Text())
		case "deliveryDate":
			s.Delivery = r.Milli()
		case "onboardDate":
			s.Onboard = r.Milli()
		case "status", "contractStatus":
			traded = string(r.Text()) == "TRADING"
		case "baseAsset":
			s.Base = string(r.Text())
		case "quoteAsset":
			s.Quote = string(r.Text())
		case "marginAsset":
			s.Margin = string(r.Text())
		case "pricePrecision":
			s.PricePrecision = int(r.Int())
		case "quantityPrecision":
			s.SizePrecision = int(r.Int())
		case "baseAssetPrecision":
			s.BasePrecision = int(r.Int())
		case "quotePrecision":
			s.QuotePrecision = int(r.Int())
		case "underlyingType":
			s.Underlying = string(r.Text())
		case "underlyingSubType":
			s.Tags = r.Texts()
		case "contractSize":
			s.Worth = r.Decimal()
		case "filters":
			s.PriceStep, s.SizeStep = r.Steps()
		case "orderTypes":
			s.Orders = r.Texts()
		}
	}
	return s, traded
}

// depths is how many levels of an order book the exchange gives.
var depths = []int{5, 10, 20, 50, 100, 500, 1000}

// Book is the order book now, levels of either side: 5, 10, 20, 50, 100, 500 or
// 1000. Diffs of package stream go on from it: the first to apply is the one
// with First <= Last of the Book <= Last. Orders for retail users are not in it.
func (c *Client) Book(ctx context.Context, symbol string, levels int) (*market.Book, error) {
	if !slices.Contains(depths, levels) {
		return nil, fmt.Errorf("%w: %d levels, may be %v", rest.ErrArgument, levels, depths)
	}
	return c.Levels(ctx, "depth", symbol, levels)
}

var bookFields = wire.Need("lastUpdateId", "E", "T", "bids", "asks")

// Levels makes a request for an order book.
func (c *Client) Levels(ctx context.Context, name, symbol string, levels int) (*market.Book, error) {
	q, err := rest.Named("symbol", symbol)
	if err != nil {
		return nil, err
	}
	q.Set("limit", strconv.Itoa(levels))
	return c.rest.Read(ctx, c.request(name, levels, q), func(r *wire.Reader) *market.Book {
		b := &market.Book{Symbol: symbol}
		for name := range r.Object(bookFields) {
			switch name {
			case "lastUpdateId":
				b.Last = r.Int()
			case "E":
				b.Event = r.Milli()
			case "T":
				b.Time = r.Milli()
			case "bids":
				b.Bids = r.Levels(make([]market.Level, 0, levels))
			case "asks":
				b.Asks = r.Levels(make([]market.Level, 0, levels))
			}
		}
		return b
	})
}

// taker tells who took liquidity from whether the buyer was in the book before.
func taker(buyerMaker bool) market.Side {
	if buyerMaker {
		return market.Sell
	}
	return market.Buy
}

var (
	inverseTrade = wire.Need("id", "price", "qty", "time", "isBuyerMaker")
	linearTrade  = wire.Need("id", "price", "qty", "time", "isBuyerMaker", "isRPITrade")
)

// Trades is the last trades, up to 1000, the oldest first. The numbers of
// trades of the insurance fund and of forced ones, and those used up for
// nothing, are left out: only the stream has them.
func (c *Client) Trades(ctx context.Context, symbol string, limit int) ([]market.Trade, error) {
	q, err := rest.Named("symbol", symbol)
	if err != nil {
		return nil, err
	}
	if err := rest.Limit(q, limit, 1000); err != nil {
		return nil, err
	}
	fields := linearTrade
	if c.market.Inverse {
		fields = inverseTrade
	}
	return c.rest.List(ctx, c.request("trades", limit, q), func(r *wire.Reader) market.Trade {
		t := market.Trade{Symbol: symbol}
		for name := range r.Object(fields) {
			switch name {
			case "id":
				t.ID = r.Int()
			case "price":
				t.Price = r.Decimal()
			case "qty":
				t.Size = r.Decimal()
			case "time":
				t.Time = r.Milli()
			case "isBuyerMaker":
				t.Taker = taker(r.Bool())
			case "isRPITrade":
				if r.Bool() {
					t.Kind = market.Retail
				}
			}
		}
		return t
	})
}

var (
	inverseAggTrade = wire.Need("a", "p", "q", "f", "l", "T", "m")
	linearAggTrade  = wire.Need("a", "p", "q", "nq", "f", "l", "T", "m")
)

// AggTrades is the trades from the AggTrade with the number from on, up to 1000,
// the oldest first; 0: the last ones. They go back two days.
func (c *Client) AggTrades(ctx context.Context, symbol string, from int64, limit int) ([]market.AggTrade, error) {
	q, err := rest.Named("symbol", symbol)
	if err != nil {
		return nil, err
	}
	if from < 0 {
		return nil, fmt.Errorf("%w: from %d", rest.ErrArgument, from)
	}
	if from > 0 {
		q.Set("fromId", number(from))
	}
	if err := rest.Limit(q, limit, 1000); err != nil {
		return nil, err
	}
	fields := linearAggTrade
	if c.market.Inverse {
		fields = inverseAggTrade
	}
	return c.rest.List(ctx, c.request("aggTrades", 0, q), func(r *wire.Reader) market.AggTrade {
		t := market.AggTrade{Symbol: symbol}
		for name := range r.Object(fields) {
			switch name {
			case "a":
				t.ID = r.Int()
			case "p":
				t.Price = r.Decimal()
			case "q":
				t.Size = r.Decimal()
			case "nq":
				t.Shown = r.Decimal()
			case "f":
				t.First = r.Int()
			case "l":
				t.Last = r.Int()
			case "T":
				t.Time = r.Milli()
			case "m":
				t.Taker = taker(r.Bool())
			}
		}
		if c.market.Inverse {
			t.Shown = t.Size
		}
		return t
	})
}

var (
	linearTicker  = wire.Need("symbol", "lastPrice", "openPrice", "highPrice", "lowPrice", "volume", "quoteVolume", "closeTime")
	inverseTicker = wire.Need("symbol", "lastPrice", "openPrice", "highPrice", "lowPrice", "volume", "baseVolume", "closeTime")
)

// Tickers is what has happened in the last 24 hours, of all contracts. Event is
// the time of the last trade.
func (c *Client) Tickers(ctx context.Context) ([]market.Ticker, error) {
	fields := linearTicker
	if c.market.Inverse {
		fields = inverseTicker
	}
	return c.rest.List(ctx, c.request("ticker/24hr", pool.All, nil), func(r *wire.Reader) (t market.Ticker) {
		for name := range r.Object(fields) {
			switch name {
			case "symbol":
				t.Symbol = string(r.Text())
			case "lastPrice":
				t.Last = r.Decimal()
			case "openPrice":
				t.Open = r.Decimal()
			case "highPrice":
				t.High = r.Decimal()
			case "lowPrice":
				t.Low = r.Decimal()
			case "volume":
				t.Volume = r.Decimal()
			case "quoteVolume", "baseVolume":
				t.QuoteVolume = r.Decimal()
			case "closeTime":
				t.Event = r.Milli()
			}
		}
		return t
	})
}

var interestFields = wire.Need("symbol", "openInterest", "time")

// OpenInterest is that of one contract. The exchange takes a trade into account
// some 3 to 10 seconds after it.
func (c *Client) OpenInterest(ctx context.Context, symbol string) (market.OpenInterest, error) {
	q, err := rest.Named("symbol", symbol)
	if err != nil {
		return market.OpenInterest{}, err
	}
	return c.rest.Read(ctx, c.request("openInterest", 0, q), func(r *wire.Reader) (o market.OpenInterest) {
		for name := range r.Object(interestFields) {
			switch name {
			case "symbol":
				o.Symbol = string(r.Text())
			case "openInterest":
				o.Size = r.Decimal()
			case "time":
				o.Time = r.Milli()
			}
		}
		return o
	})
}

// step is how far apart the points of statistics are: the least there is.
const step = 5 * time.Minute

// Series adds to a request for statistics which points to return: limit of
// them, up to 500, from a time on, or the last ones if it is 0. They are kept
// for 30 days.
//
// There is no point for 5 minutes without a trade, so quiet contracts have many
// holes. One that is missing does not come any more once there is a newer one.
//
// Without an end the exchange ignores the beginning. The end belongs to the
// range, and if there are too many points the first ones are cut off, so it is
// just before the point that is too much.
func Series(q *rscl.Query, from stamp.Time, limit int) error {
	if from < 0 {
		return fmt.Errorf("%w: from %v", rest.ErrArgument, from.Time())
	}
	q.Set("period", "5m")
	if from > 0 {
		begin := milli(from)
		q.Set("startTime", number(begin)).Set("endTime", number(begin+int64(limit)*step.Milliseconds()-1))
	}
	return rest.Limit(q, limit, 500)
}

var (
	linearPoint  = wire.Need("symbol", "sumOpenInterest", "timestamp")
	inversePoint = wire.Need("pair", "sumOpenInterest", "timestamp")
)

// OpenInterests makes a request for the history of open interest, the oldest
// first.
func (c *Client) OpenInterests(ctx context.Context, q *rscl.Query, from stamp.Time, limit int) ([]market.OpenInterest, error) {
	if err := Series(q, from, limit); err != nil {
		return nil, err
	}
	fields := linearPoint
	if c.market.Inverse {
		fields = inversePoint
	}
	return c.rest.List(ctx, c.request(statistics+"openInterestHist", 0, q), func(r *wire.Reader) (o market.OpenInterest) {
		for name := range r.Object(fields) {
			switch name {
			case "symbol", "pair":
				o.Symbol = string(r.Text())
			case "sumOpenInterest":
				o.Size = r.Decimal()
			case "timestamp":
				o.Time = r.Milli()
			}
		}
		return o
	})
}

var (
	linearRatio     = wire.Need("symbol", "longAccount", "shortAccount", "timestamp")
	inverseRatio    = wire.Need("pair", "longAccount", "shortAccount", "timestamp")
	inversePosition = wire.Need("pair", "longPosition", "shortPosition", "timestamp")
)

// Ratios makes a request for the history of a kind of ratios, the oldest first.
func (c *Client) Ratios(ctx context.Context, kind market.RatioKind, q *rscl.Query, from stamp.Time, limit int) ([]market.Ratio, error) {
	names := map[market.RatioKind]string{
		market.Accounts: "globalLongShortAccountRatio", market.TopAccounts: "topLongShortAccountRatio", market.TopPositions: "topLongShortPositionRatio",
	}
	if names[kind] == "" {
		return nil, fmt.Errorf("%w: kind %d", rest.ErrArgument, kind)
	}
	if err := Series(q, from, limit); err != nil {
		return nil, err
	}
	fields := linearRatio
	switch {
	case c.market.Inverse && kind == market.TopPositions:
		fields = inversePosition
	case c.market.Inverse:
		fields = inverseRatio
	}
	return c.rest.List(ctx, c.request(statistics+names[kind], 0, q), func(r *wire.Reader) market.Ratio {
		x := market.Ratio{Kind: kind}
		for name := range r.Object(fields) {
			switch name {
			case "symbol", "pair":
				x.Symbol = string(r.Text())
			case "longAccount", "longPosition":
				x.Long = r.Decimal()
			case "shortAccount", "shortPosition":
				x.Short = r.Decimal()
			case "timestamp":
				x.Time = r.Milli()
			}
		}
		return x
	})
}

var fundingFields = wire.Need("symbol", "fundingTime", "fundingRate", "markPrice", "rateType")

// Fundings makes a request for payments of funding, from a time on, up to 1000,
// or the last ones if it is 0; the oldest first. Many contracts have the same
// time, so to go on after 1000 ask from the time of the last one again, not from
// the one after it.
func (c *Client) Fundings(ctx context.Context, q *rscl.Query, from stamp.Time, limit int) ([]market.Funding, error) {
	if from < 0 {
		return nil, fmt.Errorf("%w: from %v", rest.ErrArgument, from.Time())
	}
	if from > 0 {
		q.Set("startTime", number(milli(from)))
	}
	if err := rest.Limit(q, limit, 1000); err != nil {
		return nil, err
	}
	return c.rest.List(ctx, c.request("fundingRate", 0, q), func(r *wire.Reader) (f market.Funding) {
		for name := range r.Object(fundingFields) {
			switch name {
			case "symbol":
				f.Symbol = string(r.Text())
			case "fundingTime":
				f.Time = r.Milli()
			case "fundingRate":
				f.Rate = r.Decimal()
			case "markPrice":
				f.Mark = r.MayDecimal()
			case "rateType":
				f.Type = string(r.Text())
			}
		}
		return f
	})
}

var (
	indexFields = wire.Need("symbol", "time", "constituents")
	partFields  = wire.Need("exchange", "symbol", "weight")
)

// Index is what an index is made of: the exchanges and what part each has. The
// prices there are not given.
func (c *Client) Index(ctx context.Context, symbol string) (*market.Index, error) {
	q, err := rest.Named("symbol", symbol)
	if err != nil {
		return nil, err
	}
	return c.rest.Read(ctx, c.request("constituents", 0, q), func(r *wire.Reader) *market.Index {
		x := &market.Index{}
		for name := range r.Object(indexFields) {
			switch name {
			case "symbol":
				x.Symbol = string(r.Text())
			case "time":
				x.Event = r.Milli()
			case "constituents":
				for range r.Array() {
					var p market.Part
					for name := range r.Object(partFields) {
						switch name {
						case "exchange":
							p.Exchange = string(r.Text())
						case "symbol":
							p.Symbol = string(r.Text())
						case "weight":
							p.Weight = r.Decimal()
						}
					}
					x.Parts = append(x.Parts, p)
				}
			}
		}
		return x
	})
}

var deliveryFields = wire.Need("deliveryTime", "deliveryPrice")

// Deliveries is the prices at which the quarterly contracts of a pair were
// settled, all of them, the newest first.
func (c *Client) Deliveries(ctx context.Context, pair string) ([]market.Delivery, error) {
	q, err := rest.Named("pair", pair)
	if err != nil {
		return nil, err
	}
	return c.rest.List(ctx, c.request(statistics+"delivery-price", 0, q), func(r *wire.Reader) market.Delivery {
		d := market.Delivery{Pair: pair}
		for name := range r.Object(deliveryFields) {
			switch name {
			case "deliveryTime":
				d.Time = r.Milli()
			case "deliveryPrice":
				d.Price = r.Decimal()
			}
		}
		return d
	})
}
