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

// Package reply reads the replies of Spot. Those of REST and of WS-API are the
// same, and so are the times in them, in microseconds, if asked for.
package reply

import (
	"github.com/pequin/dnum"

	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/binance/internal/wire"
	"github.com/pequin/exmd/internal/market"
)

// Symbol is a pair that is traded.
type Symbol struct {
	Symbol      string // "BTCUSDT"
	Status      string // "TRADING"
	Base, Quote string

	// How many decimal places there may be. The steps are something else.
	BasePrecision, QuotePrecision, QuoteAssetPrecision int
	BaseCommissionPrecision, QuoteCommissionPrecision  int

	PriceStep, SizeStep dnum.Decimal // prices and sizes are multiples of these
	Orders              []string     // the types of orders: "LIMIT", "MARKET"
}

// Exchange is the reply to exchangeInfo.
type Exchange struct {
	Limits  []pool.Window
	Symbols []Symbol
}

var (
	infoFields   = wire.Need("symbols").May("rateLimits")
	symbolFields = wire.Need("symbol", "status", "baseAsset", "baseAssetPrecision", "quoteAsset", "quotePrecision", "quoteAssetPrecision",
		"baseCommissionPrecision", "quoteCommissionPrecision", "orderTypes", "filters")
)

// Info reads exchangeInfo.
func Info(r *wire.Reader) (i Exchange) {
	for name := range r.Object(infoFields) {
		switch name {
		case "rateLimits":
			i.Limits, _ = r.RateLimits()
		case "symbols":
			for range r.Array() {
				i.Symbols = append(i.Symbols, readSymbol(r))
			}
		}
	}
	return i
}

func readSymbol(r *wire.Reader) (s Symbol) {
	for name := range r.Object(symbolFields) {
		switch name {
		case "symbol":
			s.Symbol = string(r.Text())
		case "status":
			s.Status = string(r.Text())
		case "baseAsset":
			s.Base = string(r.Text())
		case "baseAssetPrecision":
			s.BasePrecision = int(r.Int())
		case "quoteAsset":
			s.Quote = string(r.Text())
		case "quotePrecision":
			s.QuotePrecision = int(r.Int())
		case "quoteAssetPrecision":
			s.QuoteAssetPrecision = int(r.Int())
		case "baseCommissionPrecision":
			s.BaseCommissionPrecision = int(r.Int())
		case "quoteCommissionPrecision":
			s.QuoteCommissionPrecision = int(r.Int())
		case "orderTypes":
			s.Orders = r.Texts()
		case "filters":
			s.PriceStep, s.SizeStep = r.Steps()
		}
	}
	return s
}

// MaxLevels and MaxTrades are the most that one request returns. If more are
// asked for, the exchange returns so many and says nothing.
const (
	MaxLevels = 7500
	MaxTrades = 1000
)

var bookFields = wire.Need("lastUpdateId", "bids", "asks")

// Book reads an order book of so many levels.
func Book(symbol string, levels int) func(r *wire.Reader) *market.Book {
	return func(r *wire.Reader) *market.Book {
		b := &market.Book{Symbol: symbol}
		for name := range r.Object(bookFields) {
			switch name {
			case "lastUpdateId":
				b.Last = r.Int()
			case "bids":
				b.Bids = r.Levels(make([]market.Level, 0, levels))
			case "asks":
				b.Asks = r.Levels(make([]market.Level, 0, levels))
			}
		}
		return b
	}
}

var tradeFields = wire.Need("id", "price", "qty", "time", "isBuyerMaker")

// Trade reads one of a list of trades. A list does not tell what kind they are.
func Trade(symbol string, kind market.TradeKind) func(r *wire.Reader) market.Trade {
	return func(r *wire.Reader) market.Trade {
		t := market.Trade{Symbol: symbol, Kind: kind}
		for name := range r.Object(tradeFields) {
			switch name {
			case "id":
				t.ID = r.Int()
			case "price":
				t.Price = r.Decimal()
			case "qty":
				t.Size = r.Decimal()
			case "time":
				t.Time = r.Micro()
			case "isBuyerMaker": // the buyer was in the book before
				t.Taker = market.Buy
				if r.Bool() {
					t.Taker = market.Sell
				}
			}
		}
		return t
	}
}

var tickerFields = wire.Need("symbol", "openPrice", "highPrice", "lowPrice", "lastPrice", "volume", "quoteVolume", "closeTime", "lastId")

// Ticker reads one of a list of short tickers.
func Ticker(r *wire.Reader) (t market.Ticker) {
	for name := range r.Object(tickerFields) {
		switch name {
		case "symbol":
			t.Symbol = string(r.Text())
		case "openPrice":
			t.Open = r.Decimal()
		case "highPrice":
			t.High = r.Decimal()
		case "lowPrice":
			t.Low = r.Decimal()
		case "lastPrice":
			t.Last = r.Decimal()
		case "volume":
			t.Volume = r.Decimal()
		case "quoteVolume":
			t.QuoteVolume = r.Decimal()
		case "closeTime":
			t.Event = r.Micro()
		case "lastId":
			t.Trade = r.Int()
		}
	}
	return t
}
