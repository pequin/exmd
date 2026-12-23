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

// TradeKind is how a trade has come about.
type TradeKind int8

const (
	Regular   TradeKind = iota // in the order book
	Retail                     // in the order book, with an order that only retail users see and meet
	Block                      // a large deal made past the order book
	Insurance                  // a deal of the insurance fund
	ADL                        // a position reduced by force
	Other                      // a kind that the exchange has and this module does not know yet
	None                       // no trade: the exchange has used up the number for nothing, Price and Size are 0
)

func (k TradeKind) String() string {
	switch k {
	case Regular:
		return "regular"
	case Retail:
		return "retail"
	case Block:
		return "block"
	case Insurance:
		return "insurance"
	case ADL:
		return "adl"
	case None:
		return "none"
	default:
		return "other"
	}
}

// Trade is one trade. The numbers of a symbol go on one by one, and for that
// some are given out that are no trades, of kind None: leave them out of prices
// and volumes, but not of a check that nothing is missing.
type Trade struct {
	Symbol      string
	ID          int64
	Price, Size dnum.Decimal
	Taker       Side
	Kind        TradeKind
	Time        stamp.Time // of the trade
	Event       stamp.Time // when the exchange sent it
}

// AggTrade is the trades that one order has made at one price, in one.
type AggTrade struct {
	Symbol      string
	ID          int64        // of the AggTrade; they have numbers of their own
	First, Last int64        // the trades in it
	Price, Size dnum.Decimal // Size is that of all
	Shown       dnum.Decimal // the part of Size that is not Retail
	Taker       Side
	Time        stamp.Time // of the first trade
	Event       stamp.Time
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
	Prev        int64 // Last of the Diff before it, where the exchange tells it, and then First does not follow it; else 0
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

// Ticker is what has happened to a symbol in the last 24 hours. Volume is in
// the units of the sizes of its trades and QuoteVolume in the other currency; on
// COIN-M futures those are contracts and coins.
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

// Mark is the prices that the exchange itself sets for a contract.
type Mark struct {
	Symbol      string
	Price       dnum.Decimal // it counts profit, and liquidates, by this one
	Index       dnum.Decimal // the price of what the contract is about, on several exchanges
	Settle      dnum.Decimal // what the price of delivery would be; matters in the last hour before it
	Funding     dnum.Decimal // the rate to be paid next; 0 for a contract with delivery
	NextFunding stamp.Time   // 0 for a contract with delivery
	Event       stamp.Time
}

// Marks is the marks of many contracts.
type Marks struct {
	Event stamp.Time
	List  []Mark
}

// Liquidation is an order that has closed a position by force.
type Liquidation struct {
	Symbol  string
	Side    Side         // Sell: a long position has been closed
	Price   dnum.Decimal // of the order
	Average dnum.Decimal // at which it was filled
	Size    dnum.Decimal // filled
	Time    stamp.Time
	Event   stamp.Time
}

// Asset is what an asset that serves as collateral is worth, in dollars.
type Asset struct {
	Symbol           string // "USDTUSD"
	Index            dnum.Decimal
	Bid, Ask         dnum.Decimal // by which the exchange values what an account has and owes
	AutoBid, AutoAsk dnum.Decimal // by which it exchanges one for another by itself
}

// Assets is all of them.
type Assets struct {
	Event stamp.Time
	List  []Asset
}

// Index is an index that a contract is about, and what it is made of if the
// stream tells that.
type Index struct {
	Symbol string
	Price  dnum.Decimal
	Parts  []Part
	Event  stamp.Time
}

// Indexes is the prices of many indexes at one moment.
type Indexes struct {
	Event stamp.Time
	List  []Index
}

// Part is a part of an Index: a price of Base in Quote.
type Part struct {
	Base, Quote      string
	Quantity, Weight dnum.Decimal // Weight: of 1
	Price            dnum.Decimal
}

// Session is whether an exchange of shares, metals or currencies is open, for
// the contracts about what is traded there.
type Session struct {
	Market     string // as the exchange calls it: "EquityUpdate", "KR_EquityUpdate"
	State      string // the same: "REGULAR", "NO_TRADING"
	Begin, End stamp.Time
	Event      stamp.Time
}

// Contract tells that a contract has been listed, delisted or changed.
type Contract struct {
	Symbol string
	Event  stamp.Time
}

// Gap tells that events of a stream are missing: those between After and Next.
// Next is 0 if there may be some after After, but nobody knows yet: the stream
// was broken, and it is one that is silent for days.
type Gap struct {
	Symbol      string
	After, Next int64
}
