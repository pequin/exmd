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

package inverse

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

// samples returns events of every type as the exchange sent them on 2026-12-23,
// save !contractInfo, which is the example of the documentation.
func samples(t testing.TB) map[string][]string {
	t.Helper()
	all := feedtest.Samples(t, "testdata/events.jsonl")
	all["!contractInfo"] = []string{`{"e":"contractInfo","E":1669647330128,"s":"BTCUSD_PERP","ps":"BTCUSD","ct":"PERPETUAL","dt":4133404800000,"ot":1597042800000,"cs":"TRADING","st":2}`}
	return all
}

var plain = futures.Trades(slog.New(slog.DiscardHandler))

func TestRead(t *testing.T) {
	all := samples(t)
	num := func(s string) dnum.Decimal { return feedtest.Num(t, s) }
	levels := func(texts ...string) []market.Level { return feedtest.Levels(t, texts...) }
	feedtest.Check(t, plain, "btcusd_perp@trade", "BTCUSD_PERP", all["btcusd_perp@trade"][0], market.Trade{
		Symbol: "BTCUSD_PERP", ID: 1175989039, Price: num("46825.7"), Size: num("1"), Taker: market.Sell, Time: ms(1798049311965), Event: ms(1798049311965),
	}, futures.One(1175989039))
	feedtest.Check(t, futures.AggTrades(false), "ethusd_perp@aggTrade", "ETHUSD_PERP", all["ethusd_perp@aggTrade"][0], market.AggTrade{
		Symbol: "ETHUSD_PERP", ID: 550632795, First: 1260745949, Last: 1260745950, Price: num("1511.46"), Size: num("7"), Shown: num("7"),
		Taker: market.Sell, Time: ms(1798049314759), Event: ms(1798049314909),
	}, futures.One(550632795))
	feedtest.Check(t, futures.Diffs("@depth@0ms"), "btcusd_perp@depth@0ms", "BTCUSD_PERP", all["btcusd_perp@depth@0ms"][0], market.Diff{
		Symbol: "BTCUSD_PERP", First: 12529411976574, Last: 12529411978399, Prev: 12529411973463,
		Bids: levels("42144.5", "1", "46810.2", "274"), Asks: levels("46834.6", "0", "46844.9", "0"),
		Time: ms(1798049309464), Event: ms(1798049309473),
	}, feed.Order{First: 12529411976574, Last: 12529411978399, Prev: 12529411973463})
	feedtest.Check(t, futures.Diffs("@depth@100ms"), "btcusd_270326@depth@100ms", "BTCUSD_270326", all["btcusd_270326@depth@100ms"][0], market.Diff{
		Symbol: "BTCUSD_270326", First: 12529412143176, Last: 12529412143668, Prev: 12529412121773,
		Bids: levels("46298.4", "0"), Asks: levels("48095.7", "960"), Time: ms(1798049311508), Event: ms(1798049311607),
	}, feed.Order{First: 12529412143176, Last: 12529412143668, Prev: 12529412121773})
	feedtest.Check(t, futures.Quotes, "btcusd_perp@bookTicker", "BTCUSD_PERP", all["btcusd_perp@bookTicker"][0], market.Quote{
		Symbol: "BTCUSD_PERP", ID: 12529412158136, Bid: levels("46827.3", "467")[0], Ask: levels("46827.4", "667")[0],
		Time: ms(1798049311677), Event: ms(1798049311677),
	}, futures.One(12529412158136))
	feedtest.Check(t, futures.Liquidations, "xrpusd_perp@forceOrder", "XRPUSD_PERP", all["xrpusd_perp@forceOrder"][0], market.Liquidation{
		Symbol: "XRPUSD_PERP", Side: market.Buy, Price: num("0.7783"), Average: num("0.7707"), Size: num("57"),
		Time: ms(1798050579220), Event: ms(1798050580225),
	}, at(1798050580225))
	feedtest.Check(t, marks, "btcusd_perp@markPrice@1s", "BTCUSD_PERP", all["btcusd_perp@markPrice@1s"][0], market.Mark{
		Symbol: "BTCUSD_PERP", Price: num("46827.55684474"), Settle: num("46898.58964919"), Index: num("46846.49367074"),
		Funding: num("0.00006722"), NextFunding: ms(1798070400000), Event: ms(1798049310000),
	}, at(1798049310000))
	feedtest.Check(t, marks, "btcusd_270326@markPrice@1s", "BTCUSD_270326", all["btcusd_270326@markPrice@1s"][0], market.Mark{
		Symbol: "BTCUSD_270326", Price: num("47251.91851141"), Settle: num("46898.58964919"), Index: num("46846.49367074"),
		Funding: num("0.00000000"), Event: ms(1798049310000),
	}, at(1798049310000))
	feedtest.Check(t, indexPrices, "btcusd@indexPrice", "BTCUSD", all["btcusd@indexPrice"][0], market.Index{
		Symbol: "BTCUSD", Price: num("46846.58535154"), Event: ms(1798049311000),
	}, at(1798049311000))
	feedtest.Check(t, tickers, "btcusd_perp@miniTicker", "BTCUSD_PERP", all["btcusd_perp@miniTicker"][0], market.Ticker{
		Symbol: "BTCUSD_PERP", Last: num("46825.7"), Open: num("44979.0"), High: num("49515.0"), Low: num("44926.7"),
		Volume: num("8524765"), QuoteVolume: num("18022.9"), Event: ms(1798049311965),
	}, at(1798049311965))
}

func TestMissing(t *testing.T) {
	all := samples(t)
	feedtest.Missing(t, futures.AggTrades(false), all["ethusd_perp@aggTrade"][0], "E", "a", "p", "q", "f", "l", "T", "m")
	feedtest.Missing(t, marks, all["btcusd_perp@markPrice@1s"][0], "E", "s", "p", "P", "i", "r", "T", "st")
	feedtest.Missing(t, indexPrices, all["btcusd@indexPrice"][0], "E", "s", "p")
	feedtest.Missing(t, tickers, all["btcusd_perp@miniTicker"][0], "E", "s", "c", "o", "h", "l", "v", "q", "st")
}

// TestStreams: all types together, from the function that opens them to the
// callback. The second copy brings the last event once more and one that is new.
func TestStreams(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		all := samples(t)
		later := map[string]*strings.Replacer{
			"btcusd_perp@trade":         strings.NewReplacer("1175989040", "1175989041"),
			"ethusd_perp@aggTrade":      strings.NewReplacer("550632795", "550632796"),
			"btcusd_perp@depth@0ms":     strings.NewReplacer("12529411976574", "12529411978400", "12529411978399", "12529411978500", "12529411973463", "12529411978399"),
			"btcusd_270326@depth@100ms": strings.NewReplacer("12529412143176", "12529412143900", "12529412143668", "12529412143999", "12529412121773", "12529412143800"),
			"btcusd_perp@bookTicker":    strings.NewReplacer("12529412158136", "12529412158139"),
			"xrpusd_perp@forceOrder":    strings.NewReplacer("1798050580225", "1798050581225"),
			"btcusd_perp@markPrice@1s":  strings.NewReplacer("1798049310000", "1798049311000"),
			"btcusd@indexPrice":         strings.NewReplacer("1798049311000", "1798049312000"),
			"btcusd_perp@miniTicker":    strings.NewReplacer("1798049311965", "1798049312965"),
			"!contractInfo":             strings.NewReplacer("BTCUSD_PERP", "BTCUSD_261225"),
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
		cfg := Config{Set: set, Member: c.Join("inverse"), Log: log, Options: []wscl.Option{wscl.NetDialer(server.Dial)}, URL: "ws://exchange/first", Second: "ws://exchange"}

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
		a := Trades(cfg, func(e *market.Trade) { add("trade", e.ID) }, lost("trade"))
		symbol(a.Add, a.Close, "BTCUSD_PERP")
		b := AggTrades(cfg, func(e *market.AggTrade) { add("agg", e.ID) }, lost("agg"))
		symbol(b.Add, b.Close, "ETHUSD_PERP")
		d := Diffs(cfg, func(e *market.Diff) { add("diff", e.Last) }, lost("diff"))
		symbol(d.Add, d.Close, "BTCUSD_PERP")
		s := SlowDiffs(cfg, func(e *market.Diff) { add("slow", e.Last) }, lost("slow"))
		symbol(s.Add, s.Close, "BTCUSD_270326")
		q := Quotes(cfg, func(e *market.Quote) { add("quote", e.ID) })
		symbol(q.Add, q.Close, "BTCUSD_PERP")
		l := Liquidations(cfg, func(e *market.Liquidation) { add("liquidation", e.Event) }, lost("liquidation"))
		symbol(l.Add, l.Close, "XRPUSD_PERP")
		m := Marks(cfg, func(e *market.Mark) { add("mark", e.Symbol, e.Event) })
		symbol(m.Add, m.Close, "BTCUSD_PERP")
		x := IndexPrices(cfg, func(e *market.Index) { add("index", e.Symbol, e.Event) })
		symbol(x.Add, x.Close, "BTCUSD")
		k := Tickers(cfg, func(e *market.Ticker) { add("ticker", e.Symbol, e.Event) })
		symbol(k.Add, k.Close, "BTCUSD_PERP")
		stops = append(stops, Contracts(cfg, func(e *market.Contract) { add("contract", e.Symbol) }, lost("contract")).Close)
		time.Sleep(10 * time.Minute)
		for _, stop := range stops {
			stop()
		}

		want := map[string][]string{
			"trade":       {"gap BTCUSD_PERP -1 0", "1175989039", "1175989040", "1175989041"},
			"agg":         {"gap ETHUSD_PERP -1 0", "550632795", "550632796"},
			"diff":        {"gap BTCUSD_PERP -1 0", "12529411978399", "12529411978500"},
			"slow":        {"gap BTCUSD_270326 -1 0", "12529412143668", "gap BTCUSD_270326 12529412143668 12529412143900", "12529412143999"},
			"quote":       {"12529412158136", "12529412158139"},
			"liquidation": {"gap XRPUSD_PERP -1 0", "1798050580225000000", "1798050581225000000"},
			"mark":        {"BTCUSD_PERP 1798049310000000000", "BTCUSD_PERP 1798049311000000000"},
			"index":       {"BTCUSD 1798049311000000000", "BTCUSD 1798049312000000000"},
			"ticker":      {"BTCUSD_PERP 1798049311965000000", "BTCUSD_PERP 1798049312965000000"},
			"contract":    {"gap  -1 0", "BTCUSD_PERP", "BTCUSD_261225"},
		}
		if !maps.EqualFunc(got, want, slices.Equal) {
			t.Errorf("%q, want\n%q", got, want)
		}
		// At the second address a stream has its path, and is silent at the other
		// one: checked on the exchange on 2026-12-23.
		paths := map[string]string{
			"@trade": public, "@depth@0ms": public, "@depth@100ms": public, "@bookTicker": public,
			"@aggTrade": common, "@forceOrder": common, "@markPrice@1s": common, "@indexPrice": common, "@miniTicker": common,
		}
		asked := server.Asked()
		for name := range asked {
			_, kind, _ := strings.Cut(name, "@")
			path := paths["@"+kind]
			if name == "!contractInfo" {
				path = common
			}
			if urls := server.URLs(name); !slices.Equal(urls, []string{"/first", path}) {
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
		text := strings.Replace(samples(t)["btcusd_perp@trade"][0], "MARKET", "NEW", 1)
		server := feedtest.NewExchange(t, func(string, int) []string { return []string{text} })
		var records bytes.Buffer // the handler has a lock
		log := slog.New(slog.NewTextHandler(&records, nil))
		set, err := limiter.Open(pool.Config{Log: log})
		if err != nil {
			t.Fatal(err)
		}
		c := conductor.New(log)
		defer c.Close()
		f := Trades(Config{Set: set, Member: c.Join("inverse"), Log: log, Options: []wscl.Option{wscl.NetDialer(server.Dial)}, URL: "ws://exchange", Second: "ws://exchange"},
			func(*market.Trade) {}, func(market.Gap) {})
		f.Add(feed.Stream{Symbol: "BTCUSD_PERP"})
		time.Sleep(time.Minute)
		f.Close()
		if s := records.String(); !strings.Contains(s, `msg="unknown value" host=dstream stream=@trade code=NEW symbol=BTCUSD_PERP id=1175989039`) {
			t.Errorf("the log: %s", s)
		}
	})
}

func TestAddress(t *testing.T) {
	if address != "wss://dstream.binance.com/stream" || second != "wss://fstream.binance.com" || public != "/public/stream" || common != "/market/stream" {
		t.Error("a stream asked for elsewhere is silent")
	}
}
