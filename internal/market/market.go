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

// Package market is the events of a market as this module gives them to its
// user. Exchanges and even streams of one exchange write them in different
// ways; those who read them turn them all into these types.
//
// An event given to a callback, with the slices in it, is valid until the
// callback returns: the memory is used again. A time of 0 means that the
// exchange has not told it.
package market

import (
	"github.com/pequin/dnum"

	"github.com/pequin/exmd/internal/stamp"
)

// Side is the side of whoever took liquidity.
type Side int8

const (
	Buy  Side = 1
	Sell Side = -1
)

func (s Side) String() string {
	switch s {
	case Buy:
		return "buy"
	case Sell:
		return "sell"
	default:
		return "unknown"
	}
}

// Trade is one trade.
type Trade struct {
	Symbol      string
	ID          int64
	Price, Size dnum.Decimal
	Taker       Side
	OffBook     bool       // it has not gone through the order book: an insurance fund, a forced deal
	Time        stamp.Time // of the trade
	Event       stamp.Time // when the exchange sent it
}

// Level is one price of an order book.
type Level struct {
	Price, Size dnum.Decimal
}

// Quote is the best prices.
type Quote struct {
	Symbol string
	ID     int64 // grows with every change of the book
	Bid    Level
	Ask    Level
	Time   stamp.Time
	Event  stamp.Time
}

// Diff is a change of an order book. A level of size 0 is gone.
type Diff struct {
	Symbol      string
	First, Last int64 // the changes that it covers
	Bids, Asks  []Level
	Time        stamp.Time
	Event       stamp.Time
}

// Book is an order book or the top of it, the best prices first.
type Book struct {
	Symbol     string
	Last       int64 // the last change in it
	Bids, Asks []Level
}

// Ticker is what has happened to a symbol in the last 24 hours.
type Ticker struct {
	Symbol              string
	Last                dnum.Decimal // the price now
	Open, High, Low     dnum.Decimal
	Volume, QuoteVolume dnum.Decimal
	Event               stamp.Time
}

// Tickers is the tickers of a whole market: of those symbols where something
// has changed.
type Tickers struct {
	Event stamp.Time
	List  []Ticker
}

// Gap tells that events of a stream are missing: those between After and Next.
// Next is 0 if there may be some after After, but nobody knows yet: the stream
// was broken, and it is one that is silent for days.
type Gap struct {
	Symbol      string
	After, Next int64
}
