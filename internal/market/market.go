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
// callback returns: the memory is used again. What a request returns belongs to
// the caller. A time of 0 means that the exchange has not told it.
package market

import (
	"time"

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

// Quote is the best prices. If there are no orders on a side, its Price and Size
// are 0, so compare the two only if both prices are above 0.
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
	Prev        int64 // Last of the Diff before it, where the exchange tells it, and then First does not follow it; else 0; -1: there was none, the book was empty
	Bids, Asks  []Level
	Time        stamp.Time
	Event       stamp.Time
}

// Book is an order book or the top of it, the best prices first.
type Book struct {
	Symbol     string
	Last       int64 // the last change in it
	Bids, Asks []Level
	Time       stamp.Time // of that change
	Event      stamp.Time // when the exchange sent it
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
	Trade               int64 // the number of the last trade, -1 if there was none in that time; 0 if the exchange does not tell it, as in streams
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
// exchange tells that. Price is 0 where it tells only the parts.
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

// Part is a part of an Index: a price of Base in Quote, or that of Symbol on an
// Exchange. What is not told is empty.
type Part struct {
	Base, Quote      string
	Exchange, Symbol string       // as the index calls them: "okex", "BTC-USDT"
	Quantity, Weight dnum.Decimal // Weight: of 1
	Price            dnum.Decimal
}

// Session is whether an exchange of shares, metals or currencies is open, for
// the contracts about what is traded there.
type Session struct {
	Market     string // "EQUITY", "KR_EQUITY", "COMMODITY"
	State      string // as the exchange calls it: "REGULAR", "PRE_MARKET", "NO_TRADING"
	Begin, End stamp.Time
	Event      stamp.Time
}

// OpenInterest is how much is held in open positions, counted on one side.
type OpenInterest struct {
	Symbol string

	// Size is in coins, on COIN-M futures in contracts. On options the sizes of
	// trades are in contracts, but this is not: divide it by Unit of the Symbol.
	Size dnum.Decimal

	Time stamp.Time // of the last trade that is counted; in a history or a list, the moment of the point
}

// OpenInterests is that of many contracts.
type OpenInterests struct {
	Event stamp.Time
	List  []OpenInterest
}

// OptionMark is what the exchange itself reckons about an option. Prices and
// Theta and Gamma are for one contract, which may be of 1000 coins.
//
// Delta and vega are not here: they follow from Volatility, Index and Rate by the
// formula of Black and Scholes. In the last 30 minutes Settle takes the place of
// Index there, and they are multiplied by the part of these minutes that is left.
type OptionMark struct {
	Symbol     string
	Price      dnum.Decimal
	Index      dnum.Decimal // the price of what the option is about, on several exchanges
	Settle     dnum.Decimal // the mean of Index so far in the last 30 minutes, at the end the price of the exercise; before them 0
	Volatility dnum.Decimal // that Price stands for, a year
	Rate       dnum.Decimal // of interest until the expiry, a year
	Theta      dnum.Decimal // a day; it and Gamma are reckoned from another volatility than Price
	Gamma      dnum.Decimal
	High, Low  dnum.Decimal // the exchange takes no orders above and below
	Event      stamp.Time
}

// OptionMarks is the marks of all options about one asset. Their times are some
// 50 ms apart, and Event is the last of them.
type OptionMarks struct {
	Event stamp.Time
	List  []OptionMark
}

// RatioKind is whose positions a Ratio is about.
type RatioKind int8

const (
	Accounts     RatioKind = iota // all accounts, each counts as one
	TopAccounts                   // the fifth of them with the most margin, each counts as one
	TopPositions                  // the same, by the size of their positions
)

func (k RatioKind) String() string {
	switch k {
	case Accounts:
		return "accounts"
	case TopAccounts:
		return "top accounts"
	case TopPositions:
		return "top positions"
	default:
		return "unknown"
	}
}

// Ratio is what part of accounts or positions is long and what part is short,
// of 1. Together they may be less than 1.
type Ratio struct {
	Symbol      string // on COIN-M futures a pair, "BTCUSD"
	Kind        RatioKind
	Long, Short dnum.Decimal
	Time        stamp.Time
}

// Funding is a payment that has been made between those who are long and those
// who are short.
type Funding struct {
	Symbol string
	Rate   dnum.Decimal
	Mark   dnum.Decimal // the mark price by which it was counted; 0: the exchange has not kept it, as before November 2023
	Type   string       // as the exchange calls it: "Regular"; "Special" is one more in the same hour, of contracts about shares
	Time   stamp.Time
}

// FundingTerms is within what limits the rate of funding of a contract is, and
// how often it is paid.
type FundingTerms struct {
	Symbol     string
	Cap, Floor dnum.Decimal
	Every      time.Duration
	Time       stamp.Time // when this last changed; 0 for many
}

// Risk is how likely positions of a contract are to be reduced by force.
type Risk struct {
	Symbol string
	Level  string // as the exchange calls it: "LOW", "MIDDLE", "HIGH", "EXTREMELY_HIGH"
	Time   stamp.Time
}

// InsuranceFund is what an insurance fund has of one asset. The contracts of a
// group share a fund.
type InsuranceFund struct {
	Symbols []string
	Asset   string
	Balance dnum.Decimal
	Time    stamp.Time
}

// Delivery is the price at which the contracts of a pair were settled.
type Delivery struct {
	Pair  string
	Price dnum.Decimal
	Time  stamp.Time
}

// Exercise is how an option has ended.
type Exercise struct {
	Symbol    string
	Strike    dnum.Decimal
	Settle    dnum.Decimal // the price that it was settled at
	Exercised bool         // else it was worth nothing
	Time      stamp.Time
}

// Contract tells that a contract has been listed, delisted or changed.
type Contract struct {
	Symbol string
	Event  stamp.Time
}

// Gap tells that events of a stream are missing: those between After and Next.
// Next is 0 if there may be some after After, but nobody knows yet: the stream
// was broken, and it is one that is silent for days. After is -1 if there was
// none before, or if the stream has several symbols and Symbol stands for all.
type Gap struct {
	Symbol      string
	After, Next int64
}

// Refill ends a Gap: these are all the trades between After and Next that the
// exchange still has. A trade comes once, either in a Refill or by itself. If
// there are very many, a Gap is ended in parts, by one Refill after another: the
// next one goes on from Next-1.
//
// Agg is what the exchange has only as AggTrades, all of it older than Trades. No
// trade is in both. But the first of Agg may begin at After or before it, and the
// last may reach Next, as First and Last of them tell: then one order has made
// trades on both sides of the edge, and how much of Size is new is not known.
type Refill struct {
	Symbol      string
	After, Next int64
	Trades      []Trade // the oldest first
	Agg         []AggTrade
	Lost        bool // some are so old that the exchange does not tell them any more

	// Unsent: nothing was wrong with the connections, so the exchange itself has
	// not sent these trades. False if in doubt.
	Unsent bool
}
