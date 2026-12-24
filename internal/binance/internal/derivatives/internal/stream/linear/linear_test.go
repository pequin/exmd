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

package linear

import (
	"bytes"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pequin/dnum"
	"github.com/pequin/wscl"

	"github.com/pequin/exmd/internal/binance/internal/derivatives/internal/limiter"
	"github.com/pequin/exmd/internal/binance/internal/derivatives/internal/stream/internal/futures"
	"github.com/pequin/exmd/internal/binance/internal/feed"
	"github.com/pequin/exmd/internal/binance/internal/feed/feedtest"
	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/binance/internal/wire"
	"github.com/pequin/exmd/internal/conductor"
	"github.com/pequin/exmd/internal/market"
	"github.com/pequin/exmd/internal/stamp"
)

func ms(n int64) stamp.Time { return stamp.Time(n * futures.Milli) }

// samples returns events of every type as the exchange sent them on 2026-12-23,
// save !contractInfo, which is the example of the documentation.
func samples(t testing.TB) map[string][]string {
	t.Helper()
	all := feedtest.Samples(t, "testdata/events.jsonl")
	all["!contractInfo"] = []string{`{"e":"contractInfo","E":1669356423908,"s":"IOTAUSDT","ps":"IOTAUSDT","ct":"PERPETUAL","dt":4133404800000,"ot":1569398400000,"cs":"TRADING","bks":[{"bs":1,"bnf":0,"bnc":5000,"mmr":0.01,"cf":0,"mi":21,"ma":50}],"st":1}`}
	return all
}

var plain = futures.Trades(slog.New(slog.DiscardHandler))

func TestRead(t *testing.T) {
	all := samples(t)
	num := func(s string) dnum.Decimal { return feedtest.Num(t, s) }
	levels := func(texts ...string) []market.Level { return feedtest.Levels(t, texts...) }
	feedtest.Check(t, plain, "adausdt@trade", "ADAUSDT", all["adausdt@trade"][0], market.Trade{
		Symbol: "ADAUSDT", ID: 1970150907, Price: num("0.12540"), Size: num("1839"), Taker: market.Sell,
		Time: ms(1798046452770), Event: ms(1798046452771),
	}, feed.Order{First: 1970150907, Last: 1970150907})
	feedtest.Check(t, plain, "mvllusdt@trade", "MVLLUSDT", all["mvllusdt@trade"][0], market.Trade{
		Symbol: "MVLLUSDT", ID: 31814454, Price: num("9.61800"), Size: num("6.78"), Taker: market.Sell, Kind: market.Retail,
		Time: ms(1798046455487), Event: ms(1798046455488),
	}, feed.Order{First: 31814454, Last: 31814454})
	feedtest.Check(t, plain, "strkusdt@trade", "STRKUSDT", all["strkusdt@trade"][0], market.Trade{
		Symbol: "STRKUSDT", ID: 362167025, Price: num("0"), Size: num("0"), Taker: market.Buy, Kind: market.None,
		Time: ms(1798046489808), Event: ms(1798046489808),
	}, feed.Order{First: 362167025, Last: 362167025})
	feedtest.Check(t, futures.AggTrades(true), "xauusdt@aggTrade", "XAUUSDT", all["xauusdt@aggTrade"][0], market.AggTrade{
		Symbol: "XAUUSDT", ID: 128260377, First: 298583117, Last: 298583126, Price: num("3607.14"), Size: num("0.729"), Shown: num("0.729"),
		Taker: market.Sell, Time: ms(1798046455306), Event: ms(1798046455307),
	}, feed.Order{First: 128260377, Last: 128260377})
	feedtest.Check(t, futures.Diffs("@depth@0ms"), "xauusdt@depth@0ms", "XAUUSDT", all["xauusdt@depth@0ms"][0], market.Diff{
		Symbol: "XAUUSDT", First: 12529078333598, Last: 12529078333990, Prev: 12529078327111,
		Bids: levels("3607.11", "0.014", "3607.13", "0.050"), Asks: nil,
		Time: ms(1798046452722), Event: ms(1798046452741),
	}, feed.Order{First: 12529078333598, Last: 12529078333990, Prev: 12529078327111})
	feedtest.Check(t, futures.Diffs("@depth@100ms"), "xauusdt@depth@100ms", "XAUUSDT", all["xauusdt@depth@100ms"][0], market.Diff{
		Symbol: "XAUUSDT", First: 12529078333598, Last: 12529078338471, Prev: 12529078327111,
		Bids: levels("3578.51", "0.000", "3606.62", "0.380"), Asks: levels("3607.42", "0.007", "3607.43", "0.111"),
		Time: ms(1798046452802), Event: ms(1798046452815),
	}, feed.Order{First: 12529078333598, Last: 12529078338471, Prev: 12529078327111})
	feedtest.Check(t, futures.Diffs("@rpiDepth@500ms"), "xauusdt@rpiDepth@500ms", "XAUUSDT", all["xauusdt@rpiDepth@500ms"][0], market.Diff{
		Symbol: "XAUUSDT", First: 12529078310466, Last: 12529078342301, Prev: 12529078301796,
		Bids: levels("3553.02", "0.000", "3556.79", "14.040"), Asks: levels("3607.32", "0.000", "3607.38", "81.803"),
		Time: ms(1798046452892), Event: ms(1798046452907),
	}, feed.Order{First: 12529078310466, Last: 12529078342301, Prev: 12529078301796})
	feedtest.Check(t, futures.Quotes, "xauusdt@bookTicker", "XAUUSDT", all["xauusdt@bookTicker"][0], market.Quote{
		Symbol: "XAUUSDT", ID: 12529078336278, Bid: levels("3607.37", "50.907")[0], Ask: levels("3607.38", "80.803")[0],
		Time: ms(1798046452767), Event: ms(1798046452767),
	}, feed.Order{First: 12529078336278, Last: 12529078336278})
	feedtest.Check(t, futures.Liquidations, "fraxusdt@forceOrder", "FRAXUSDT", all["fraxusdt@forceOrder"][0], market.Liquidation{
		Symbol: "FRAXUSDT", Side: market.Buy, Price: num("0.3358000"), Average: num("0.3308096"), Size: num("3825"),
		Time: ms(1798046460219), Event: ms(1798046461223),
	}, feed.Order{First: 1798046461223 * futures.Milli, Last: 1798046461223 * futures.Milli})
	feedtest.Check(t, indexes, "btcdomusdt@compositeIndex", "BTCDOMUSDT", all["btcdomusdt@compositeIndex"][0], market.Index{
		Symbol: "BTCDOMUSDT", Price: num("5233.30963198"), Event: ms(1798046456000),
		Parts: []market.Part{
			{Base: "BTC", Quote: "ADA", Quantity: num("0.00017142"), Weight: num("0.01175100"), Price: num("373531.65892851")},
			{Base: "BTC", Quote: "ARB", Quantity: num("0.00002209"), Weight: num("0.00186900"), Price: num("447140.64805231")},
		},
	}, feed.Order{First: 1798046456000 * futures.Milli, Last: 1798046456000 * futures.Milli})

	// Two lists a second, and what belongs to COIN-M is left out.
	feedtest.Check(t, marks, "!markPrice@arr@1s", "", all["!markPrice@arr@1s"][0], market.Marks{Event: ms(1798046455823), List: []market.Mark{{
		Symbol: "XAUUSDT", Price: num("3607.15000000"), Settle: num("3598.85962855"), Index: num("3604.84413754"),
		Funding: num("0.00008931"), NextFunding: ms(1798056000000), Event: ms(1798046455823),
	}, {
		Symbol: "XAGUSDT", Price: num("41.70000000"), Settle: num("41.58186597"), Index: num("41.68423100"),
		Funding: num("0.00005686"), NextFunding: ms(1798056000000), Event: ms(1798046455823),
	}}}, feed.Order{First: 1798046455823 * futures.Milli, Last: 1798046455823 * futures.Milli, Lane: "XAUUSDT"})
	feedtest.Check(t, marks, "!markPrice@arr@1s", "", all["!markPrice@arr@1s"][1], market.Marks{Event: ms(1798046456000), List: []market.Mark{{
		Symbol: "BTCUSDT", Price: num("46867.52123913"), Settle: num("46847.61568469"), Index: num("46883.76108696"),
		Funding: num("0.00010000"), NextFunding: ms(1798070400000), Event: ms(1798046456000),
	}, {
		Symbol: "BTCUSDT_261225", Price: num("46910.52105072"), Settle: num("46847.61568469"), Index: num("46883.76108696"),
		Funding: num("0.00000000"), Event: ms(1798046456000),
	}}}, feed.Order{First: 1798046456000 * futures.Milli, Last: 1798046456000 * futures.Milli, Lane: "BTCUSDT"})
	feedtest.Check(t, tickers, "!miniTicker@arr", "", all["!miniTicker@arr"][0], market.Tickers{Event: ms(1798027810934), List: []market.Ticker{{
		Symbol: "SPCXUSDT", Last: num("152.77000"), Open: num("152.10000"), High: num("153.44000"), Low: num("147.12000"),
		Volume: num("1775880.19"), QuoteVolume: num("267545961.57410"), Event: ms(1798027810516),
	}, {
		Symbol: "IOTXUSDT", Last: num("0.0025940"), Open: num("0.0026830"), High: num("0.0027340"), Low: num("0.0025450"),
		Volume: num("1832750393"), QuoteVolume: num("4828382.3151530"), Event: ms(1798027810934),
	}}}, feed.Order{First: 1798027810934 * futures.Milli, Last: 1798027810934 * futures.Milli})

	feedtest.Check(t, indexPrices, "!indexPrice@arr", "", all["!indexPrice@arr"][0], market.Indexes{Event: ms(1798049313000), List: []market.Index{
		{Symbol: "ACHUSDC", Price: num("0.00287726"), Event: ms(1798049313000)},
		{Symbol: "ZENUSDC", Price: num("3.23133477"), Event: ms(1798049313000)},
	}}, feed.Order{First: 1798049313000 * futures.Milli, Last: 1798049313000 * futures.Milli, Lane: "ACHUSDC"})
	feedtest.Check(t, assets, "!assetIndex@arr", "", all["!assetIndex@arr"][0], market.Assets{Event: ms(1798046456000), List: []market.Asset{{
		Symbol: "USDTUSD", Index: num("0.99879479"), Bid: num("0.99869491"), Ask: num("0.99889467"), AutoBid: num("0.99869491"), AutoAsk: num("0.99889467"),
	}, {
		Symbol: "XRPUSD", Index: num("0.76223708"), Bid: num("0.68601338"), Ask: num("0.83846079"), AutoBid: num("0.72412523"), AutoAsk: num("0.80034894"),
	}}}, feed.Order{First: 1798046456000 * futures.Milli, Last: 1798046456000 * futures.Milli})
	feedtest.Check(t, sessions, "tradingSession", "", all["tradingSession"][1], market.Session{
		Market: "TW_EQUITY", State: "NO_TRADING", Begin: ms(1798003500000), End: ms(1798074000000), Event: ms(1798046455290),
	}, feed.Order{First: 1798046455290 * futures.Milli, Last: 1798046455290 * futures.Milli, Lane: "TW_EQUITY"})
	feedtest.Check(t, futures.Contracts("!contractInfo"), "!contractInfo", "", all["!contractInfo"][0], market.Contract{
		Symbol: "IOTAUSDT", Event: ms(1669356423908),
	}, feed.Order{First: 1669356423908 * futures.Milli, Last: 1669356423908 * futures.Milli, Lane: "IOTAUSDT"})
}

// TestTradeKind: a kind that nobody has heard of is a trade all the same, and
// goes to the log.
func TestTradeKind(t *testing.T) {
	text := samples(t)["adausdt@trade"][0]
	var records bytes.Buffer
	kind := futures.Trades(slog.New(slog.NewTextHandler(&records, nil)))
	for x, want := range map[string]market.TradeKind{
		"MARKET": market.Regular, "RPI": market.Retail, "INSURANCE_FUND": market.Insurance, "ADL": market.ADL, "NA": market.Other, "NEW": market.Other,
	} {
		var r wire.Reader
		var e market.Trade
		r.Reset([]byte(strings.Replace(text, `"MARKET"`, `"`+x+`"`, 1)))
		kind.Read(&r, "ADAUSDT", &e)
		if err := r.End(); err != nil || e.Kind != want {
			t.Errorf("%s: %v %v, want %v", x, e.Kind, err, want)
		}
	}
	if s := records.String(); strings.Count(s, "\n") != 1 || !strings.Contains(s, `msg="unknown value" stream=@trade code=NEW symbol=ADAUSDT id=1970150907`) {
		t.Errorf("the log: %s", s)
	}
}

func TestSides(t *testing.T) {
	all := samples(t)
	var r wire.Reader
	var e market.Trade
	r.Reset([]byte(strings.Replace(all["adausdt@trade"][0], `"m":true`, `"m":false`, 1)))
	plain.Read(&r, "ADAUSDT", &e)
	if err := r.End(); err != nil || e.Taker != market.Buy {
		t.Errorf("%v, %v: the buyer was not in the book", e.Taker, err)
	}
	var l market.Liquidation
	r.Reset([]byte(strings.Replace(all["fraxusdt@forceOrder"][0], `"BUY"`, `"SELL"`, 1)))
	futures.Liquidations.Read(&r, "FRAXUSDT", &l)
	if err := r.End(); err != nil || l.Side != market.Sell {
		t.Errorf("%v, %v: a long position", l.Side, err)
	}
}

// TestNothingOurs: a list without a contract of this market is not given out.
func TestNothingOurs(t *testing.T) {
	all := samples(t)
	var r wire.Reader
	var m market.Marks
	r.Reset([]byte(strings.ReplaceAll(all["!markPrice@arr@1s"][0], `"st":1`, `"st":2`)))
	marks.Read(&r, "", &m)
	if o := marks.Order(&m); r.End() != nil || !o.Void {
		t.Errorf("%+v", o)
	}
	var x market.Indexes
	r.Reset([]byte("[]"))
	indexPrices.Read(&r, "", &x)
	if o := indexPrices.Order(&x); r.End() != nil || !o.Void {
		t.Errorf("%+v", o)
	}
	var k market.Tickers
	r.Reset([]byte(strings.ReplaceAll(all["!miniTicker@arr"][0], `"st":1`, `"st":2`)))
	tickers.Read(&r, "", &k)
	if o := tickers.Order(&k); r.End() != nil || !o.Void || o.Last != 1798027810934*futures.Milli {
		t.Errorf("%+v", o)
	}
}

func TestMissing(t *testing.T) {
	all := samples(t)
	feedtest.Missing(t, plain, all["adausdt@trade"][0], "E", "T", "t", "p", "q", "X", "m")
	feedtest.Missing(t, futures.AggTrades(true), all["xauusdt@aggTrade"][0], "E", "a", "p", "q", "nq", "f", "l", "T", "m")
	feedtest.Missing(t, futures.Diffs("@depth@0ms"), all["xauusdt@depth@0ms"][0], "E", "T", "U", "u", "pu", "b", "a")
	feedtest.Missing(t, futures.Quotes, all["xauusdt@bookTicker"][0], "u", "b", "B", "a", "A", "T", "E")
	feedtest.Missing(t, futures.Liquidations, all["fraxusdt@forceOrder"][0], "E", "o", "S", "p", "ap", "z", "T")
	feedtest.Missing(t, indexes, all["btcdomusdt@compositeIndex"][0], "E", "p", "c", "b", "q", "w", "W", "i")
	feedtest.Missing(t, marks, all["!markPrice@arr@1s"][0], "E", "s", "p", "P", "i", "r", "T", "st")
	feedtest.Missing(t, tickers, all["!miniTicker@arr"][0], "E", "s", "c", "o", "h", "l", "v", "q", "st")
	feedtest.Missing(t, indexPrices, all["!indexPrice@arr"][0], "E", "s", "p")
	feedtest.Missing(t, assets, all["!assetIndex@arr"][0], "E", "s", "i", "B", "A", "Q", "G")
	feedtest.Missing(t, sessions, all["tradingSession"][0], "e", "E", "t", "T", "S")
	feedtest.Missing(t, futures.Contracts("!contractInfo"), all["!contractInfo"][0], "E", "s")
}

func TestNoAllocations(t *testing.T) {
	all := samples(t)
	feedtest.Fast(t, plain, all["adausdt@trade"][0])
	feedtest.Fast(t, futures.AggTrades(true), all["xauusdt@aggTrade"][0])
	feedtest.Fast(t, futures.Diffs("@depth@0ms"), all["xauusdt@depth@0ms"][0])
	feedtest.Fast(t, futures.Quotes, all["xauusdt@bookTicker"][0])
	feedtest.Fast(t, futures.Liquidations, all["fraxusdt@forceOrder"][0])
}

// TestStreams: all types together, from the function that opens them to the
// callback, on a server that sends the events recorded. When it is asked for the
// second copy of a stream, it sends the last ones only, those of tradingSession
// in another order, as the exchange does.
func TestStreams(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		all := samples(t)
		// A number that is no trade, and then a trade.
		void := all["strkusdt@trade"][0]
		all["strkusdt@trade"] = []string{
			strings.NewReplacer(`"t":362167025`, `"t":362167024`, `"p":"0","q":"0","X":"NA"`, `"p":"1","q":"1","X":"MARKET"`).Replace(void), void,
			strings.NewReplacer(`"t":362167025`, `"t":362167026`, `"p":"0","q":"0","X":"NA"`, `"p":"1","q":"1","X":"ADL"`).Replace(void),
		}
		// One change after another, and one after a hole.
		first := all["xauusdt@depth@0ms"][0]
		all["xauusdt@depth@0ms"] = []string{
			first,
			strings.NewReplacer("12529078327111", "12529078333990", "12529078333598", "12529078333995", "12529078333990", "12529078334000").Replace(first),
			strings.NewReplacer("12529078327111", "12529078334010", "12529078333598", "12529078334015", "12529078333990", "12529078334020").Replace(first),
		}
		all["xauusdt@aggTrade"][0] = strings.Replace(all["xauusdt@aggTrade"][0], `"nq":"0.729"`, `"nq":"0.7"`, 1)
		// Two liquidations in a row, and three lists of which the second is the
		// first as another server would send it.
		force := all["fraxusdt@forceOrder"][0]
		all["fraxusdt@forceOrder"] = append(all["fraxusdt@forceOrder"], strings.NewReplacer("1798046461223", "1798046462230", `"BUY"`, `"SELL"`).Replace(force))
		list := all["!miniTicker@arr"][0]
		all["!miniTicker@arr"] = append(all["!miniTicker@arr"], strings.Replace(list, "1798027810934", "1798027811234", 1), strings.Replace(list, "1798027810934", "1798027811934", 1))
		server := feedtest.NewExchange(t, func(name string, n int) []string {
			list := all[name]
			switch {
			case n == 0:
				return list
			case name == "!indexPrice@arr": // the same, and from the middle of a second on
				return list[1:]
			case name == "tradingSession":
				list = slices.Clone(list[7:])
				slices.Reverse(list)
				return list
			case name[0] == '!' && len(list) > 1:
				return list[len(list)-1:]
			case len(list) == 0:
				return nil
			default:
				return list[len(list)-1:]
			}
		})
		var records bytes.Buffer // the handler has a lock
		log := slog.New(slog.NewTextHandler(&records, nil))
		set, err := limiter.Open(pool.Config{Log: log})
		if err != nil {
			t.Fatal(err)
		}
		c := conductor.New(log)
		defer c.Close()
		cfg := Config{Set: set, Member: c.Join("linear"), Log: log, Options: []wscl.Option{wscl.NetDialer(server.Dial)}, URL: "ws://exchange", Second: "ws://exchange/second"}

		var mu sync.Mutex
		got := map[string][]string{}
		add := func(what string, e ...any) {
			mu.Lock()
			defer mu.Unlock()
			got[what] = append(got[what], strings.TrimSpace(fmt.Sprintln(e...)))
		}
		lost := func(what string) func(g market.Gap) {
			return func(g market.Gap) { add(what, "gap", g.Symbol, g.After, g.Next) }
		}
		var stops []func()
		symbol := func(add func(...feed.Stream), stop func(), symbols ...string) {
			stops = append(stops, stop)
			for _, s := range symbols {
				add(feed.Stream{Symbol: s})
			}
		}
		a := Trades(cfg, func(e *market.Trade) { add("trade "+e.Symbol, e.ID, e.Kind) }, func(g market.Gap) { add("trade "+g.Symbol, "gap", g.After, g.Next) })
		symbol(a.Add, a.Close, "ADAUSDT", "MVLLUSDT", "STRKUSDT")
		b := AggTrades(cfg, func(e *market.AggTrade) { add("agg", e.ID, e.Shown) }, lost("agg"))
		symbol(b.Add, b.Close, "XAUUSDT")
		d := Diffs(cfg, func(e *market.Diff) { add("diff", e.Last) }, lost("diff"))
		symbol(d.Add, d.Close, "XAUUSDT")
		s := SlowDiffs(cfg, func(e *market.Diff) { add("slow", e.Last) }, lost("slow"))
		symbol(s.Add, s.Close, "XAUUSDT")
		r := RetailDiffs(cfg, func(e *market.Diff) { add("retail", e.Last) }, lost("retail"))
		symbol(r.Add, r.Close, "XAUUSDT")
		q := Quotes(cfg, func(e *market.Quote) { add("quote", e.ID) })
		symbol(q.Add, q.Close, "XAUUSDT")
		l := Liquidations(cfg, func(e *market.Liquidation) { add("liquidation", e.Side) }, lost("liquidation"))
		symbol(l.Add, l.Close, "FRAXUSDT")
		x := Indexes(cfg, func(e *market.Index) { add("index", len(e.Parts)) })
		symbol(x.Add, x.Close, "BTCDOMUSDT")
		stops = append(stops,
			Marks(cfg, func(e *market.Marks) { add("marks", e.List[0].Symbol, len(e.List)) }).Close,
			Tickers(cfg, func(e *market.Tickers) { add("tickers", e.Event, len(e.List)) }).Close,
			IndexPrices(cfg, func(e *market.Indexes) { add("prices", e.List[0].Symbol, e.Event, len(e.List)) }).Close,
			Assets(cfg, func(e *market.Assets) { add("assets", e.Event) }).Close,
			Sessions(cfg, func(e *market.Session) { add("sessions", e.Market, e.Event) }).Close,
			Contracts(cfg, func(e *market.Contract) { add("contracts", e.Symbol) }, lost("contracts")).Close,
		)
		time.Sleep(10 * time.Minute)
		for _, stop := range stops {
			stop()
		}

		session := func(ms int64) (all []string) {
			for _, m := range []string{"COMMODITY", "TW_EQUITY", "EQUITY", "FX", "KR_EQUITY", "CN_EQUITY", "HK_EQUITY"} {
				all = append(all, fmt.Sprint(m, " ", ms*futures.Milli))
			}
			return all
		}
		want := map[string][]string{
			"trade ADAUSDT":  {"gap -1 0", "1970150907 regular"},
			"trade MVLLUSDT": {"gap -1 0", "31814454 retail"},
			"trade STRKUSDT": {"gap -1 0", "362167024 regular", "362167025 none", "362167026 adl"},
			"agg":            {"gap XAUUSDT -1 0", "128260377 0.7"},
			"diff":           {"gap XAUUSDT -1 0", "12529078333990", "12529078334000", "gap XAUUSDT 12529078334000 12529078334015", "12529078334020"},
			"slow":           {"gap XAUUSDT -1 0", "12529078338471"},
			"retail":         {"gap XAUUSDT -1 0", "12529078342301"},
			"quote":          {"12529078336278"},
			"liquidation":    {"gap FRAXUSDT -1 0", "buy", "sell"},
			"index":          {"2"},
			"marks":          {"XAUUSDT 2", "BTCUSDT 2"},
			"tickers":        {"1798027810934000000 2", "1798027811934000000 2"},
			"prices":         {"ACHUSDC 1798049313000000000 2", "NOTTRY 1798049313000000000 2", "BSVUSDT 1798049314000000000 2"},
			"assets":         {"1798046456000000000", "1798046457000000000"},
			"sessions":       append(session(1798046455290), session(1798046456289)...),
			"contracts":      {"gap  -1 0", "IOTAUSDT"},
		}
		if !maps.EqualFunc(got, want, slices.Equal) {
			for name := range want {
				if !slices.Equal(got[name], want[name]) {
					t.Errorf("%s: %q, want %q", name, got[name], want[name])
				}
			}
			if len(got) > len(want) {
				t.Errorf("%q", got)
			}
		}
		if n := strings.Count(records.String(), `msg="data gap"`); n != 1 {
			t.Errorf("%d gaps in the log: %s", n, records.String())
		}
		asked := server.Asked()
		for name, n := range asked {
			if n != 2 {
				t.Errorf("%s in %d copies", name, n)
			}
			// As the documentation has it; @trade is where it has been found.
			want := common
			if strings.Contains(name, "@depth") || strings.Contains(name, "@rpiDepth") || strings.HasSuffix(name, "@bookTicker") || strings.HasSuffix(name, "@trade") {
				want = public
			}
			if urls := server.URLs(name); !slices.Equal(urls, []string{want, "/second"}) {
				t.Errorf("%s at %s", name, urls)
			}
		}
		if len(asked) != 16 || len(server.Conns()) != 28 {
			t.Errorf("asked for %v on %d connections", asked, len(server.Conns()))
		}
	})
}

func TestAddress(t *testing.T) {
	if address != "wss://fstream.binance.com" || public != "/public/stream" || common != "/market/stream" || second != "wss://dstream.binance.com/stream" {
		t.Error("a stream asked for elsewhere is silent")
	}
}
