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

package options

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
	"github.com/pequin/exmd/internal/conductor"
	"github.com/pequin/exmd/internal/market"
	"github.com/pequin/exmd/internal/stamp"
)

func ms(n int64) stamp.Time { return stamp.Time(n * futures.Milli) }

func at(n int64) feed.Order { return futures.One(n * futures.Milli) }

func in(lane string, n int64) feed.Order { return feed.Order{First: n, Last: n, Lane: lane} }

// samples returns events of every type as the exchange sent them on 2026-12-23,
// long lists cut to a few of their elements. Two are made up from the
// documentation, as neither has come: !optionSymbol and a block trade.
func samples(t testing.TB) map[string][]string {
	t.Helper()
	all := feedtest.Samples(t, "testdata/events.jsonl")
	all["!optionSymbol"] = []string{`{"e":"optionSymbol","E":1669647330128,"s":"BTC-261230-50000-C","ps":"BTCUSDT","qa":"USDT","d":1669647330128,"sp":"50000","dt":4133404800000,"u":1,"ot":1569398400000,"cs":"TRADING"}`}
	return all
}

var plain = trades(slog.New(slog.DiscardHandler))

func TestRead(t *testing.T) {
	all := samples(t)
	num := func(s string) dnum.Decimal { return feedtest.Num(t, s) }
	levels := func(texts ...string) []market.Level { return feedtest.Levels(t, texts...) }
	trade := all["btcusdt@optionTrade"][0]
	want := market.Trade{
		Symbol: "BTC-270108-48000-P", ID: 114, Price: num("2655"), Size: num("0.05"), Taker: market.Buy, Time: ms(1798054904636), Event: ms(1798054904637),
	}
	feedtest.Check(t, plain, "btcusdt@optionTrade", "BTCUSDT", trade, want, in("BTC-270108-48000-P", 114))
	want.Kind = market.Block
	feedtest.Check(t, plain, "btcusdt@optionTrade", "BTCUSDT", strings.Replace(trade, "MARKET", "BLOCK", 1), want, in("BTC-270108-48000-P", 114))
	feedtest.Check(t, plain, "btcusdt@optionTrade", "BTCUSDT", all["btcusdt@optionTrade"][2], market.Trade{
		Symbol: "BTC-261224-47500-C", ID: 750, Price: num("185"), Size: num("0.01"), Taker: market.Sell, Time: ms(1798054904868), Event: ms(1798054904868),
	}, in("BTC-261224-47500-C", 750))
	feedtest.Check(t, diffs, "eth-261224-1500-p@depth@100ms", "ETH-261224-1500-P", all["eth-261224-1500-p@depth@100ms"][0], market.Diff{
		Symbol: "ETH-261224-1500-P", First: 57930844651, Last: 57930845123, Prev: 57930842886,
		Bids: levels("5", "490.53"), Asks: levels("5.6", "1218.47", "5.8", "121.46"), Time: ms(1798054881343), Event: ms(1798054881347),
	}, feed.Order{First: 57930844651, Last: 57930845123, Prev: 57930842886})
	feedtest.Check(t, quotes, "!optionBookTicker", "", all["!optionBookTicker"][0], market.Quote{ // nobody buys
		Symbol: "XAU-261223-3570-P", ID: 57930845279, Ask: levels("25", "1")[0], Time: ms(1798054881833), Event: ms(1798054881834),
	}, in("XAU-261223-3570-P", 57930845279))
	feedtest.Check(t, symbolQuotes, "btc-261225-45000-p@bookTicker", "BTC-261225-45000-P", all["btc-261225-45000-p@bookTicker"][0], market.Quote{
		Symbol: "BTC-261225-45000-P", ID: 57930845904, Bid: levels("70", "20.71")[0], Ask: levels("75", "100.66")[0], Time: ms(1798054883331), Event: ms(1798054883331),
	}, futures.One(57930845904))
	feedtest.Check(t, marks, "btcusdt@optionMarkPrice", "BTCUSDT", all["btcusdt@optionMarkPrice"][0], market.OptionMarks{
		Event: ms(1798054882102), // the last one, which is not the last in the list
		List: []market.OptionMark{{
			Symbol: "BTC-261225-106000-P", Price: num("58837.168"), Index: num("47122.32913043"), Volatility: num("2"), Rate: num("0.0922"),
			Theta: num("-0.00000158"), High: num("101245"), Low: num("16990"), Event: ms(1798054882102),
		}, {
			Symbol: "BTC-261225-47000-C", Price: num("664.936"), Index: num("47122.32913043"), Volatility: num("0.49"), Rate: num("0.0922"),
			Theta: num("-195.65432926"), Gamma: num("0.00026558"), High: num("1195"), Low: num("135"), Event: ms(1798054882090),
		}},
	}, at(1798054882102))
	feedtest.Check(t, marks, "dogeusdt@optionMarkPrice", "DOGEUSDT", all["dogeusdt@optionMarkPrice"][0], market.OptionMarks{
		Event: ms(1798054882081),
		List: []market.OptionMark{{
			Symbol: "DOGE-261225-0.06-C", Price: num("0.0123"), Index: num("0.04933561"), Volatility: num("1.27072802"),
			Theta: num("-0.00003355"), Gamma: num("6.23114635"), High: num("1.5"), Low: num("0.01"), Event: ms(1798054882081),
		}},
	}, at(1798054882081))
	feedtest.Check(t, marks, "xauusdt@optionMarkPrice", "XAUUSDT", all["xauusdt@optionMarkPrice"][1], market.OptionMarks{ // a second before the expiry
		Event: ms(1798063199090),
		List: []market.OptionMark{{
			Symbol: "XAU-261223-3630-C", Price: num("0.01"), Index: num("3630.04554838"), Settle: num("3627.98"), Volatility: num("0.8"),
			Theta: num("-0.00109877"), Gamma: num("0.0000001"), High: num("1.5"), Low: num("0.01"), Event: ms(1798063199090),
		}},
	}, at(1798063199090))
	feedtest.Check(t, openInterest, "btcusdt@optionOpenInterest@261225", Series("BTCUSDT", ms(1798185600000)), all["btcusdt@optionOpenInterest@261225"][0], market.OpenInterests{
		Event: ms(1798054920023),
		List: []market.OpenInterest{
			{Symbol: "BTC-261225-50000-P", Size: num("391.08"), Time: ms(1798054920023)},
			{Symbol: "BTC-261225-62000-P", Size: num("97.46"), Time: ms(1798054920023)}, // sent as 97.46000000000001
			{Symbol: "BTC-261225-70000-C", Size: num("290.53"), Time: ms(1798054920023)},
		},
	}, at(1798054920023))
	feedtest.Check(t, openInterest, "dogeusdt@optionOpenInterest@261225", "DOGEUSDT@261225", all["dogeusdt@optionOpenInterest@261225"][0], market.OpenInterests{
		Event: ms(1798054920577),
		List: []market.OpenInterest{
			{Symbol: "DOGE-261225-0.038-P", Time: ms(1798054920577)},
			{Symbol: "DOGE-261225-0.055-C", Size: num("1364170"), Time: ms(1798054920577)},
		},
	}, at(1798054920577))
	feedtest.Check(t, indexPrices, "!index@arr", "", all["!index@arr"][0], market.Indexes{
		Event: ms(1798054883085),
		List: []market.Index{
			{Symbol: "BTCUSDT", Price: num("47121.96"), Event: ms(1798054883085)},
			{Symbol: "CLUSDT", Price: num("81.41670808"), Event: ms(1798054883085)},
			{Symbol: "XAUUSDT", Price: num("3610.8784698"), Event: ms(1798054883085)},
		},
	}, at(1798054883085))
	feedtest.Check(t, futures.Contracts("!optionSymbol"), "!optionSymbol", "", all["!optionSymbol"][0], market.Contract{
		Symbol: "BTC-261230-50000-C", Event: ms(1669647330128),
	}, in("BTC-261230-50000-C", 1669647330128*futures.Milli))
}

// TestEmpty: a list without anything, as of an asset whose options have all
// expired, is not given out.
func TestEmpty(t *testing.T) {
	void := feed.Order{Void: true}
	if o := marks.Order(&market.OptionMarks{}); o != void {
		t.Errorf("marks: %+v", o)
	}
	if o := openInterest.Order(&market.OpenInterests{}); o != void {
		t.Errorf("open interest: %+v", o)
	}
	if o := indexPrices.Order(&market.Indexes{}); o != void {
		t.Errorf("indexes: %+v", o)
	}
}

func TestSeries(t *testing.T) {
	// Metals expire at 22:00 UTC, when it is the next day in the east.
	for expiry, want := range map[int64]string{1798185600000: "XAUUSDT@261225", 1798063200000: "XAUUSDT@261223", 1798070399999: "XAUUSDT@261223", 1798070400000: "XAUUSDT@261224"} {
		if s := Series("XAUUSDT", ms(expiry)); s != want {
			t.Errorf("%d: %s, want %s", expiry, s, want)
		}
	}
}

func TestMissing(t *testing.T) {
	all := samples(t)
	feedtest.Missing(t, plain, all["btcusdt@optionTrade"][0], "E", "T", "s", "t", "p", "q", "X", "m")
	feedtest.Missing(t, quotes, all["!optionBookTicker"][0], "u", "s", "b", "B", "a", "A", "T", "E")
	feedtest.Missing(t, marks, all["btcusdt@optionMarkPrice"][0], "s", "mp", "E", "i", "P", "hl", "ll", "vo", "rf", "t", "g")
	feedtest.Missing(t, openInterest, all["dogeusdt@optionOpenInterest@261225"][0], "E", "s", "o")
	feedtest.Missing(t, indexPrices, all["!index@arr"][0], "E", "s", "p")
}

func TestFast(t *testing.T) {
	feedtest.Fast(t, diffs, samples(t)["eth-261224-1500-p@depth@100ms"][0])
	feedtest.Fast(t, symbolQuotes, samples(t)["btc-261225-45000-p@bookTicker"][0])
}

// TestStreams: all types together, from the function that opens them to the
// callback. The second copy brings the last event once more and one that is new.
func TestStreams(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		all := samples(t)
		later := map[string]*strings.Replacer{
			"btcusdt@optionTrade":               strings.NewReplacer(`"t":750`, `"t":753`),
			"eth-261224-1500-p@depth@100ms":     strings.NewReplacer("57930845127", "57930845200", "57930845123", "57930845199"),
			"!optionBookTicker":                 strings.NewReplacer("57930844604", "57930844700"),
			"btc-261225-45000-p@bookTicker":     strings.NewReplacer("57930845904", "57930845999"),
			"xauusdt@optionMarkPrice":           strings.NewReplacer("1798063199090", "1798063200090"),
			"btcusdt@optionOpenInterest@261225": strings.NewReplacer("1798054920023", "1798054980023"),
			"!index@arr":                        strings.NewReplacer("1798054883085", "1798054884085"),
			"!optionSymbol":                     strings.NewReplacer("50000-C", "50000-P"),
		}
		server := feedtest.NewExchange(t, func(name string, n int) []string {
			list := all[name]
			if n == 0 || len(list) == 0 {
				return list
			}
			last := list[len(list)-1]
			return []string{last, later[name].Replace(last)}
		})
		log := slog.New(slog.DiscardHandler)
		set, err := limiter.Open(pool.Config{Log: log})
		if err != nil {
			t.Fatal(err)
		}
		c := conductor.New(log)
		defer c.Close()
		cfg := Config{Set: set, Member: c.Join("options"), Log: log, Options: []wscl.Option{wscl.NetDialer(server.Dial)}, URL: "ws://exchange/first", Second: "ws://exchange/second"}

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
		symbol := func(add func(...feed.Stream), stop func(), symbol string) {
			stops = append(stops, stop)
			add(feed.Stream{Symbol: symbol})
		}
		a := Trades(cfg, func(e *market.Trade) { add("trade", e.Symbol, e.ID) }, lost("trade"))
		symbol(a.Add, a.Close, "BTCUSDT")
		d := Diffs(cfg, func(e *market.Diff) { add("diff", e.Last) }, lost("diff"))
		symbol(d.Add, d.Close, "ETH-261224-1500-P")
		s := SymbolQuotes(cfg, func(e *market.Quote) { add("symbol quote", e.ID) })
		symbol(s.Add, s.Close, "BTC-261225-45000-P")
		m := Marks(cfg, func(e *market.OptionMarks) { add("mark", e.List[0].Symbol, e.Event) })
		symbol(m.Add, m.Close, "XAUUSDT")
		o := OpenInterest(cfg, func(e *market.OpenInterests) { add("interest", len(e.List), e.Event) })
		symbol(o.Add, o.Close, "BTCUSDT@261225")
		stops = append(stops,
			Quotes(cfg, func(e *market.Quote) { add("quote", e.Symbol, e.ID) }).Close,
			IndexPrices(cfg, func(e *market.Indexes) { add("index", len(e.List), e.Event) }).Close,
			Contracts(cfg, func(e *market.Contract) { add("contract", e.Symbol) }, lost("contract")).Close)
		time.Sleep(10 * time.Minute)
		for _, stop := range stops {
			stop()
		}

		want := map[string][]string{
			"trade":        {"gap BTCUSDT -1 0", "BTC-270108-48000-P 114", "BTC-270108-48000-P 115", "BTC-261224-47500-C 750", "gap BTC-261224-47500-C 750 753", "BTC-261224-47500-C 753"},
			"diff":         {"gap ETH-261224-1500-P -1 0", "57930845123", "57930845127", "gap ETH-261224-1500-P 57930845127 57930845200", "57930845200"},
			"quote":        {"XAU-261223-3570-P 57930845279", "BTC-261225-45000-P 57930844604", "BTC-261225-45000-P 57930844700"},
			"symbol quote": {"57930845904", "57930845999"},
			"mark":         {"XAU-261225-3600-C 1798054882102000000", "XAU-261223-3630-C 1798063199090000000", "XAU-261223-3630-C 1798063200090000000"},
			"interest":     {"3 1798054920023000000", "3 1798054980023000000"},
			"index":        {"3 1798054883085000000", "3 1798054884085000000"},
			"contract":     {"gap  -1 0", "BTC-261230-50000-C", "BTC-261230-50000-P"},
		}
		if !maps.EqualFunc(got, want, slices.Equal) {
			t.Errorf("%q, want\n%q", got, want)
		}
		// Which path has a stream was checked on the exchange on 2026-12-23.
		asked := server.Asked()
		for name := range asked {
			path := common
			if strings.Contains(name, "@depth") || strings.Contains(name, "@bookTicker") || strings.Contains(name, "@optionTrade") || name == "!optionBookTicker" {
				path = public
			}
			if urls := server.URLs(name); !slices.Equal(urls, []string{"/first" + path, "/second" + path}) {
				t.Errorf("%s at %s", name, urls)
			}
		}
		if len(asked) != len(want) || len(server.Conns()) != 2*len(want) {
			t.Errorf("asked for %v on %d connections", asked, len(server.Conns()))
		}
	})
}

// TestLog: a kind of a trade that nobody has heard of is in the log with the
// host.
func TestLog(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		text := strings.Replace(samples(t)["btcusdt@optionTrade"][0], "MARKET", "NEW", 1)
		server := feedtest.NewExchange(t, func(string, int) []string { return []string{text} })
		var records bytes.Buffer // the handler has a lock
		log := slog.New(slog.NewTextHandler(&records, nil))
		set, err := limiter.Open(pool.Config{Log: log})
		if err != nil {
			t.Fatal(err)
		}
		c := conductor.New(log)
		defer c.Close()
		var kinds []market.TradeKind
		f := Trades(Config{Set: set, Member: c.Join("options"), Log: log, Options: []wscl.Option{wscl.NetDialer(server.Dial)}, URL: "ws://exchange", Second: "ws://exchange"},
			func(e *market.Trade) { kinds = append(kinds, e.Kind) }, func(market.Gap) {})
		f.Add(feed.Stream{Symbol: "BTCUSDT"})
		time.Sleep(time.Minute)
		f.Close()
		if s := records.String(); !strings.Contains(s, `msg="unknown value" host=fstream stream=@optionTrade code=NEW symbol=BTC-270108-48000-P id=114`) {
			t.Errorf("the log: %s", s)
		}
		if !slices.Equal(kinds, []market.TradeKind{market.Other}) {
			t.Errorf("kinds %v", kinds)
		}
	})
}

// TestShare: 1600 options and more, and there are only so many connections to
// open. The documentation of the exchange promises 200 streams on each.
func TestShare(t *testing.T) {
	if diffs.PerSocket != perSocket || symbolQuotes.PerSocket != perSocket || perSocket < 200 || perSocket > 1000 {
		t.Errorf("%d and %d streams on a connection", diffs.PerSocket, symbolQuotes.PerSocket)
	}
}

func TestAddress(t *testing.T) {
	if address != "wss://fstream.binance.com" || second != "wss://fstream.binance.info" || public != "/public/stream" || common != "/market/stream" {
		t.Error("a stream asked for elsewhere is silent")
	}
}
