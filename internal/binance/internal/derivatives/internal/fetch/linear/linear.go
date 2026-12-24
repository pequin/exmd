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

// Package linear is the requests of USDⓈ-M futures to REST. Each makes one and
// waits for the reply; how to read it, what goes wrong, and those requests that
// COIN-M futures have too are in package futures.
//
// What can be computed from the streams or from other replies is not here.
package linear

import (
	"context"
	"log/slog"
	"time"

	"github.com/pequin/rscl"

	"github.com/pequin/exmd/internal/binance/internal/derivatives/internal/fetch/internal/futures"
	"github.com/pequin/exmd/internal/binance/internal/derivatives/internal/limiter"
	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/binance/internal/rest"
	"github.com/pequin/exmd/internal/binance/internal/wire"
	"github.com/pequin/exmd/internal/market"
	"github.com/pequin/exmd/internal/stamp"
)

const address = "https://fapi.binance.com"

// Config is what a Client is made of.
type Config struct {
	Set     *pool.Set     // of package limiter
	Log     *slog.Logger  // nil: slog.Default
	Options []rscl.Option // a proxy, TLS

	url string // of a test
}

// Client makes the requests. It is safe for concurrent use. The first request
// to make is Symbols.
type Client struct{ *futures.Client }

// Symbol is a contract that is traded.
type Symbol = futures.Symbol

// Open makes a client. It connects with the first request.
func Open(cfg Config) *Client {
	if cfg.url == "" {
		cfg.url = address
	}
	m := futures.Market{Host: limiter.Linear, URL: cfg.url, Path: "/fapi/v1/"}
	return &Client{futures.Open(m, cfg.Set, cfg.Log, cfg.Options)}
}

// RetailBook is the order book together with the orders that only retail users
// see and meet, always 1000 levels. RetailDiffs of package stream go on from it.
func (c *Client) RetailBook(ctx context.Context, symbol string) (*market.Book, error) {
	return c.Levels(ctx, "rpiDepth", symbol, 1000)
}

// OpenInterests is the open interest of a contract every 5 minutes, up to 500
// points from a time on, or the last ones if it is 0; the oldest first. The
// exchange keeps them for 30 days.
func (c *Client) OpenInterests(ctx context.Context, symbol string, from stamp.Time, limit int) ([]market.OpenInterest, error) {
	q, err := rest.Named("symbol", symbol)
	if err != nil {
		return nil, err
	}
	return c.Client.OpenInterests(ctx, q, from, limit)
}

// Ratios is what part of the accounts or of the positions is long and short, in
// the same way. A point appears one to five minutes after its time.
func (c *Client) Ratios(ctx context.Context, kind market.RatioKind, symbol string, from stamp.Time, limit int) ([]market.Ratio, error) {
	q, err := rest.Named("symbol", symbol)
	if err != nil {
		return nil, err
	}
	return c.Client.Ratios(ctx, kind, q, from, limit)
}

// Fundings is the payments of funding from a time on, up to 1000, or the last
// ones if it is 0; the oldest first. An empty symbol is all contracts.
//
// All contracts are paid within the same milliseconds. To go on after 1000 ask
// from the time of the last one again and leave out those that you have.
func (c *Client) Fundings(ctx context.Context, symbol string, from stamp.Time, limit int) ([]market.Funding, error) {
	q := new(rscl.Query)
	if symbol != "" {
		q.Set("symbol", symbol)
	}
	return c.Client.Fundings(ctx, q, from, limit)
}

var termsFields = wire.Need("symbol", "adjustedFundingRateCap", "adjustedFundingRateFloor", "fundingIntervalHours", "updateTime")

// FundingTerms is the limits and the interval of funding of all perpetual
// contracts, those of COIN-M too, and some that are not traded any more.
func (c *Client) FundingTerms(ctx context.Context) ([]market.FundingTerms, error) {
	return c.List(ctx, "fundingInfo", func(r *wire.Reader) (t market.FundingTerms) {
		for name := range r.Object(termsFields) {
			switch name {
			case "symbol":
				t.Symbol = string(r.Text())
			case "adjustedFundingRateCap":
				t.Cap = r.Decimal()
			case "adjustedFundingRateFloor":
				t.Floor = r.Decimal()
			case "fundingIntervalHours":
				t.Every = time.Duration(r.Int()) * time.Hour
			case "updateTime":
				if !r.Null() {
					t.Time = r.Milli()
				}
			}
		}
		return t
	})
}

var riskFields = wire.Need("symbol", "adlRisk", "updateTime")

// Risks is how likely positions are to be reduced by force, of all contracts.
// The exchange counts it anew every 30 minutes.
func (c *Client) Risks(ctx context.Context) ([]market.Risk, error) {
	return c.List(ctx, "symbolAdlRisk", func(r *wire.Reader) (x market.Risk) {
		for name := range r.Object(riskFields) {
			switch name {
			case "symbol":
				x.Symbol = string(r.Text())
			case "adlRisk":
				x.Level = string(r.Text())
			case "updateTime":
				x.Time = r.Milli()
			}
		}
		return x
	})
}

var (
	insuranceFields = wire.Need("symbols", "assets")
	balanceFields   = wire.Need("asset", "marginBalance", "updateTime")
)

// Insurance is what the insurance funds have, once for every asset of every
// fund. The exchange counts it at 00:00 UTC.
func (c *Client) Insurance(ctx context.Context) ([]market.InsuranceFund, error) {
	return c.Get(ctx, "insuranceBalance", func(r *wire.Reader) (all []market.InsuranceFund) {
		for range r.Array() {
			var symbols []string
			first := len(all)
			for name := range r.Object(insuranceFields) {
				switch name {
				case "symbols":
					for range r.Array() {
						symbols = append(symbols, string(r.Text()))
					}
				case "assets":
					for range r.Array() {
						all = append(all, readBalance(r))
					}
				}
			}
			for i := range all[first:] {
				all[first+i].Symbols = symbols
			}
		}
		return all
	})
}

func readBalance(r *wire.Reader) (f market.InsuranceFund) {
	for name := range r.Object(balanceFields) {
		switch name {
		case "asset":
			f.Asset = string(r.Text())
		case "marginBalance":
			f.Balance = r.Decimal()
		case "updateTime":
			f.Time = r.Milli()
		}
	}
	return f
}

var (
	scheduleFields = wire.Need("updateTime", "marketSchedules")
	marketFields   = wire.Need("sessions")
	sessionFields  = wire.Need("startTime", "endTime", "type")
)

// Sessions is when the exchanges of shares, metals and currencies are open and
// closed, about a week back and a week ahead. The stream Sessions tells only of
// now.
func (c *Client) Sessions(ctx context.Context) ([]market.Session, error) {
	return c.Get(ctx, "tradingSchedule", func(r *wire.Reader) (all []market.Session) {
		var at stamp.Time
		for name := range r.Object(scheduleFields) {
			switch name {
			case "updateTime":
				at = r.Milli()
			case "marketSchedules":
				for of := range r.Names() {
					for range r.Object(marketFields) {
						for range r.Array() {
							all = append(all, readSession(r, of))
						}
					}
				}
			}
		}
		for i := range all {
			all[i].Event = at
		}
		return all
	})
}

func readSession(r *wire.Reader, of string) market.Session {
	s := market.Session{Market: of}
	for name := range r.Object(sessionFields) {
		switch name {
		case "startTime":
			s.Begin = r.Milli()
		case "endTime":
			s.End = r.Milli()
		case "type":
			s.State = string(r.Text())
		}
	}
	return s
}
