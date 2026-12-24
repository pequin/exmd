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

package spot

import (
	"fmt"
	"log/slog"
	"maps"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pequin/rscl"
	"github.com/pequin/wscl"

	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/binance/internal/spot/internal/fetch"
	"github.com/pequin/exmd/internal/binance/internal/spot/internal/limiter"
	"github.com/pequin/exmd/internal/binance/internal/spot/internal/query"
	"github.com/pequin/exmd/internal/binance/internal/spot/internal/stream"
	"github.com/pequin/exmd/internal/binance/internal/venuetest"
	"github.com/pequin/exmd/internal/conductor"
	"github.com/pequin/exmd/internal/journal"
	"github.com/pequin/exmd/internal/market"
	"github.com/pequin/exmd/internal/stamp"
)

func micro(t stamp.Time) int64 { return int64(t) / 1000 }

var style = venuetest.Style{
	Trade: func(t *market.Trade) (stream, text string) {
		return strings.ToLower(t.Symbol) + "@trade", fmt.Sprintf(`{"e":"trade","E":%d,"s":%q,"t":%d,"p":"%v","q":"%v","T":%d,"m":false,"M":true}`, micro(t.Event), t.Symbol, t.ID, t.Price, t.Size, micro(t.Time))
	},
	Diff: func(d *market.Diff) (stream, text string) {
		return strings.ToLower(d.Symbol) + "@depth@100ms", fmt.Sprintf(`{"e":"depthUpdate","E":%d,"s":%q,"U":%d,"u":%d,"b":%s,"a":[]}`, micro(d.Event), d.Symbol, d.First, d.Last, venuetest.Levels(d.Bids))
	},
}

// newExchange makes Spot.
func newExchange(t *testing.T, seed uint64) *venuetest.Exchange {
	const (
		weight = `"rateLimits":[{"rateLimitType":"REQUEST_WEIGHT","interval":"MINUTE","intervalNum":1,"limit":6000}`
		limits = weight + `,{"rateLimitType":"RAW_REQUESTS","interval":"MINUTE","intervalNum":5,"limit":300000}]`
	)
	x := venuetest.New(t, seed, style)
	x.Limits = "," + weight + "]"
	list := func(l []market.Trade) string {
		return venuetest.Join(l, func(t *market.Trade) string {
			return fmt.Sprintf(`{"id":%d,"price":"%v","qty":"%v","time":%d,"isBuyerMaker":false,"isBestMatch":true}`, t.ID, t.Price, t.Size, micro(t.Time))
		})
	}
	x.Answer = func(path string, get func(string) string) (int, string) {
		limit, _ := strconv.Atoi(get("limit"))
		from, _ := strconv.ParseInt(get("fromId"), 10, 64)
		s := x.Symbol(get("symbol"))
		what := path[strings.LastIndexByte(path, '/')+1:]
		if get("symbol") != "" && s == nil {
			return 400, `{"code":-1121,"msg":"Invalid symbol."}`
		}
		switch what {
		case "time":
			return 200, fmt.Sprintf(`{"serverTime":%d}`, time.Now().UnixMicro())
		case "exchangeInfo":
			return 200, fmt.Sprintf(`{"timezone":"UTC","serverTime":%d,%s,"exchangeFilters":[],"symbols":%s}`, time.Now().UnixMicro(), limits, venuetest.Join(x.Names(), func(name *string) string {
				return fmt.Sprintf(`{"symbol":%q,"status":"TRADING","baseAsset":"A","baseAssetPrecision":8,"quoteAsset":"USDT","quotePrecision":8,"quoteAssetPrecision":8,"baseCommissionPrecision":8,"quoteCommissionPrecision":8,"orderTypes":["LIMIT"],"filters":[{"filterType":"PRICE_FILTER","minPrice":"1","maxPrice":"1000","tickSize":"1"},{"filterType":"LOT_SIZE","minQty":"1","maxQty":"1000","stepSize":"1"}]}`, *name)
			}))
		case "depth":
			b := x.Book(s.Name)
			return 200, fmt.Sprintf(`{"lastUpdateId":%d,"bids":%s,"asks":[]}`, b.Last, venuetest.Levels(b.Bids[:min(limit, len(b.Bids))]))
		case "24hr", "ticker.24hr":
			return 200, venuetest.Join(x.Names(), func(name *string) string {
				last := int64(-1)
				if l := x.Symbol(*name).Recent(1); len(l) > 0 {
					last = l[0].ID
				}
				return fmt.Sprintf(`{"symbol":%q,"openPrice":"1","highPrice":"1","lowPrice":"1","lastPrice":"1","volume":"1","quoteVolume":"1","openTime":1,"closeTime":%d,"firstId":1,"lastId":%d,"count":1}`, *name, time.Now().UnixMicro(), last)
			})
		case "trades", "trades.recent":
			return 200, list(s.Recent(limit))
		case "trades.historical":
			return 200, list(s.Since(from, limit))
		case "blockTrades.historical":
			var l []market.Trade
			for id := from; id < 3; id++ {
				l = append(l, market.Trade{ID: id, Price: venuetest.Number(1), Size: venuetest.Number(1)})
			}
			return 200, list(l)
		}
		t.Errorf("a request of %s", path)
		return 404, ""
	}
	return x
}

// watched is what has come but for trades and books.
type watched struct {
	sync.Mutex
	symbols [][]string
	quotes  int
	tickers int
	blocks  []int64
	gaps    []string
}

// rig is a venue at an exchange.
type rig struct {
	*Venue
	x    *venuetest.Exchange
	k    *venuetest.Keeper
	log  *venuetest.Log
	seen watched
	stop func()
}

func open1(t *testing.T, x *venuetest.Exchange, change func(h *Handler)) *rig {
	t.Helper()
	r := &rig{x: x, k: x.Keep(), log: &venuetest.Log{}}
	log := journal.New(slog.New(slog.NewTextHandler(r.log, &slog.HandlerOptions{Level: slog.LevelDebug})))
	c := conductor.New(log)
	h := Handler{
		Trades: r.k.Trade, Diffs: r.k.Diff, Book: r.k.Book,
		Symbols: func(l []Symbol) {
			r.seen.Lock()
			defer r.seen.Unlock()
			var names []string
			for i := range l {
				names = append(names, l[i].Symbol)
			}
			r.seen.symbols = append(r.seen.symbols, names)
		},
		Quotes:  func(*market.Quote) { r.seen.Lock(); defer r.seen.Unlock(); r.seen.quotes++ },
		Tickers: func(*market.Tickers) { r.seen.Lock(); defer r.seen.Unlock(); r.seen.tickers++ },
		BlockTrades: func(e *market.Trade) {
			r.seen.Lock()
			defer r.seen.Unlock()
			r.seen.blocks = append(r.seen.blocks, e.ID)
		},
		Gap: func(d Data, g market.Gap) {
			switch d {
			case Trades:
				r.k.Lost(g)
			case Depth:
				r.k.Broken(g)
			default:
				r.seen.Lock()
				defer r.seen.Unlock()
				r.seen.gaps = append(r.seen.gaps, fmt.Sprint(d, g))
			}
		},
		Refill: func(d Data, f *market.Refill) {
			if d == Trades {
				r.k.Refill(f)
				return
			}
			r.seen.Lock()
			defer r.seen.Unlock()
			for i := range f.Trades {
				r.seen.blocks = append(r.seen.blocks, f.Trades[i].ID)
			}
		},
	}
	if change != nil {
		change(&h)
	}
	set, err := limiter.Open(pool.Config{Log: log})
	if err != nil {
		t.Fatal(err)
	}
	http := []rscl.Option{rscl.NetDialer(x.REST.Dial)}
	r.Venue = open(log, h, set,
		fetch.Config{Set: set, Log: log, Options: http, URL: "http://exchange"},
		query.Config{Set: set, Log: log, Options: []wscl.Option{wscl.NetDialer(x.API.Dial)}, URL: "ws://api"},
		stream.Config{Set: set, Member: c.Join("spot"), Log: log, Options: []wscl.Option{wscl.NetDialer(x.Stream.Dial)}, URL: "ws://first", Second: "ws://second"})
	r.stop = func() {
		begin := time.Now()
		r.Venue.Close()
		c.Close()
		if d := time.Since(begin); d > 3*time.Second {
			t.Errorf("Close takes %v", d)
		}
	}
	return r
}

func run(t *testing.T, f func(t *testing.T)) {
	t.Helper()
	runtime.GC() // rscl keeps channels in a sync.Pool; those of another bubble must not get into this one
	runtime.GC()
	synctest.Test(t, f)
}

func all(want Want) func(*Symbol) Want { return func(*Symbol) Want { return want } }

// TestVenue: pairs come and go, connections break one by one and all together,
// requests fail, trades are not sent. Every trade comes once, and the books are
// right.
func TestVenue(t *testing.T) {
	for seed := range uint64(4) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			run(t, func(t *testing.T) {
				x := newExchange(t, seed)
				x.List("AUSDT", 0)
				x.List("BUSDT", 500)
				x.Trade("BUSDT", 3000, false) // of the past
				r := open1(t, x, nil)
				r.Follow(func(s *Symbol) Want {
					if s.Symbol == "BUSDT" {
						return Want{Data: Trades | Depth, From: 1000}
					}
					return Want{Data: Trades | Depth, From: 1}
				})
				from := map[string]int64{"AUSDT": 1, "BUSDT": 1000}
				const step = 150 * time.Millisecond
				calm := func(what string) venuetest.Report {
					x.Run(20*time.Second, step)
					time.Sleep(30 * time.Second)
					return r.k.Check(what, from)
				}
				x.Run(3*time.Minute, step)
				calm("the beginning")
				one := func() {
					for _, c := range x.Stream.Conns() {
						if c.Alive() {
							c.Break()
							return
						}
					}
				}
				for range 5 {
					one()
					x.Run(20*time.Second, step)
				}
				before := calm("one connection after another")
				for range 3 {
					x.Cut()
					x.Run(40*time.Second, step)
				}
				after := calm("all connections at once")
				if after.Refills == before.Refills || after.Books == before.Books {
					t.Errorf("nothing was missing: %+v, %+v", before, after)
				}
				x.Trade("AUSDT", 5, true)
				x.Run(time.Minute, step)
				if hidden := calm("trades that were not sent"); hidden.Unsent != after.Unsent+5 {
					t.Errorf("%d of 5 trades that were not sent", hidden.Unsent-after.Unsent)
				}
				x.Cut()
				x.Trade("BUSDT", 7, false) // and then it is quiet
				time.Sleep(time.Minute)
				r.k.Check("a quiet pair", from)
				x.Fail(func(path string) bool {
					return strings.HasPrefix(path, "/") && !strings.HasSuffix(path, "exchangeInfo")
				})
				x.Cut()
				x.Run(time.Minute, step)
				calm("no REST")
				x.Fail(func(path string) bool { return !strings.HasPrefix(path, "/") })
				x.Cut()
				x.Run(time.Minute, step)
				calm("no WS-API")
				x.Fail(nil)
				r.stop()
				if s := r.log.String(); strings.Contains(s, "level=ERROR") || os.Getenv("LOG") != "" {
					t.Error(s)
				}
				x.Run(time.Minute, step)
			})
		})
	}
}

// TestFollow: what is switched on and off, and when.
func TestFollow(t *testing.T) {
	run(t, func(t *testing.T) {
		x := newExchange(t, 1)
		x.List("AUSDT", 0)
		x.List("BUSDT", 0)
		r := open1(t, x, nil)
		defer r.stop()
		time.Sleep(time.Minute)
		on := func(what string, want ...string) {
			t.Helper()
			var got []string
			for _, s := range []string{"ausdt", "busdt", "cusdt"} {
				for _, kind := range []string{"trade", "depth@100ms", "bookTicker", "blockTrade"} {
					if x.Listened(s + "@" + kind) {
						got = append(got, s+"@"+kind)
					}
				}
			}
			if !slices.Equal(got, want) {
				t.Errorf("%s: %q, want %q", what, got, want)
			}
		}
		on("nothing is wanted")
		r.Follow(func(s *Symbol) Want {
			if s.Symbol == "BUSDT" {
				return Want{}
			}
			return Want{Data: Quotes}
		})
		time.Sleep(3 * time.Minute)
		on("trades are always there", "ausdt@trade", "ausdt@bookTicker")
		r.Follow(func(s *Symbol) Want {
			if s.Symbol == "AUSDT" {
				return Want{Data: Depth}
			}
			return Want{Data: All}
		})
		time.Sleep(3 * time.Minute)
		on("others", "ausdt@trade", "ausdt@depth@100ms", "busdt@trade", "busdt@depth@100ms", "busdt@bookTicker", "busdt@blockTrade")
		x.List("CUSDT", 0)
		x.Send("!miniTicker@arr", fmt.Sprintf(`[{"e":"24hrMiniTicker","E":%d,"s":"CUSDT","c":"1","o":"1","h":"1","l":"1","v":"1","q":"1"}]`, time.Now().UnixMicro()))
		time.Sleep(3 * time.Second)
		on("a new pair", "ausdt@trade", "ausdt@depth@100ms", "busdt@trade", "busdt@depth@100ms", "busdt@bookTicker", "busdt@blockTrade", "cusdt@trade", "cusdt@depth@100ms", "cusdt@bookTicker", "cusdt@blockTrade")
		x.Delist("BUSDT")
		var gone time.Duration
		for r.names(t) == "AUSDT BUSDT CUSDT" {
			time.Sleep(time.Second)
			if gone += time.Second; gone > 10*time.Minute {
				t.Fatal("BUSDT is still in the list")
			}
		}
		time.Sleep(110 * time.Second)
		on("a pair that has gone stays", "ausdt@trade", "ausdt@depth@100ms", "busdt@trade", "busdt@depth@100ms", "busdt@bookTicker", "busdt@blockTrade", "cusdt@trade", "cusdt@depth@100ms", "cusdt@bookTicker", "cusdt@blockTrade")
		time.Sleep(20 * time.Second)
		on("for two minutes", "ausdt@trade", "ausdt@depth@100ms", "cusdt@trade", "cusdt@depth@100ms", "cusdt@bookTicker", "cusdt@blockTrade")
		r.Follow(all(Want{}))
		time.Sleep(time.Second)
		on("nothing any more")
		x.Trade("AUSDT", 1, false)
		time.Sleep(time.Second)
		r.seen.Lock()
		defer r.seen.Unlock()
		if r.seen.tickers != 1 {
			t.Errorf("%d tickers", r.seen.tickers)
		}
	})
}

// TestHalt: trading of a pair stops for a minute. The exchange changes its order
// book meanwhile without a word, and the last trade does not come either.
func TestHalt(t *testing.T) {
	run(t, func(t *testing.T) {
		x := newExchange(t, 1)
		x.List("AUSDT", 0)
		x.List("BUSDT", 0)
		r := open1(t, x, nil)
		r.Follow(all(Want{Data: Trades | Depth, From: 1}))
		x.Run(3*time.Minute, time.Second)
		time.Sleep(20 * time.Second)
		news := func() { // a pair that nobody knows is a reason to ask for the list
			x.Send("!miniTicker@arr", fmt.Sprintf(`[{"e":"24hrMiniTicker","E":%d,"s":"X%d","c":"1","o":"1","h":"1","l":"1","v":"1","q":"1"}]`, time.Now().UnixMicro(), time.Now().Unix()))
			time.Sleep(20 * time.Second)
		}
		x.Halt("AUSDT", true)
		news()
		if s := r.names(t); s != "BUSDT" {
			t.Fatalf("the list: %s", s)
		}
		x.Silence("depth@100ms", true)
		x.Change("AUSDT")
		x.Silence("depth@100ms", false)
		x.Trade("AUSDT", 1, true)
		x.Halt("AUSDT", false)
		news()
		time.Sleep(30 * time.Second)
		r.k.Check("back", map[string]int64{"AUSDT": 1, "BUSDT": 1})
		r.stop()
	})
}

func (r *rig) names(t *testing.T) string {
	r.seen.Lock()
	defer r.seen.Unlock()
	if len(r.seen.symbols) == 0 {
		t.Fatal("no symbols")
	}
	return strings.Join(r.seen.symbols[len(r.seen.symbols)-1], " ")
}

// TestRestart: a program begins where another one has stopped.
func TestRestart(t *testing.T) {
	run(t, func(t *testing.T) {
		x := newExchange(t, 5)
		x.List("AUSDT", 0)
		first := open1(t, x, nil)
		first.Follow(all(Want{Data: Trades | Depth | BlockTrades, From: 1}))
		x.Run(2*time.Minute, time.Second)
		first.stop()
		var last int64
		x.Inside(func() { l := x.Symbol("AUSDT").Trades; last = l[len(l)-1].ID })
		x.Trade("AUSDT", 5000, false)
		second := open1(t, x, nil)
		second.Follow(all(Want{Data: Trades | Depth | BlockTrades, From: last + 1, FromBlock: 2}))
		time.Sleep(time.Minute)
		x.Run(time.Minute, time.Second)
		time.Sleep(time.Minute)
		if r := second.k.Check("the second", map[string]int64{"AUSDT": last + 1}); r.Refills == 0 || r.Lost > 0 {
			t.Errorf("%+v", r)
		}
		second.stop()
		if a, b := first.seen.blocks, second.seen.blocks; !slices.Equal(a, []int64{0, 1, 2}) || !slices.Equal(b, []int64{2}) {
			t.Errorf("block trades %v and %v", a, b)
		}
	})
}

// TestHandler: what has no function is not asked for.
func TestHandler(t *testing.T) {
	run(t, func(t *testing.T) {
		x := newExchange(t, 1)
		x.List("AUSDT", 0)
		x.Run(time.Minute, time.Second)
		r := open1(t, x, func(h *Handler) { *h = Handler{Quotes: h.Quotes} })
		r.Follow(all(Want{Data: All}))
		time.Sleep(5 * time.Minute)
		x.Run(time.Minute, time.Second)
		x.Cut()
		x.Run(time.Minute, time.Second)
		for kind, want := range map[string]bool{"trade": true, "bookTicker": true, "depth@100ms": false, "blockTrade": false} {
			if x.Listened("ausdt@"+kind) != want {
				t.Errorf("%s: %v, want %v", kind, !want, want)
			}
		}
		if asked := x.Asked(); asked["depth"] > 0 || asked["blockTrades.historical"] > 0 {
			t.Errorf("asked for %v", asked)
		}
		r.stop()
		nobody := open1(t, x, func(h *Handler) { *h = Handler{Diffs: nil, Quotes: h.Quotes} })
		nobody.Follow(all(Want{Data: Trades | Depth}))
		time.Sleep(5 * time.Minute)
		if x.Listened("ausdt@trade") {
			t.Error("trades that nobody takes")
		}
		nobody.stop()
	})
}

// TestNoLimits: the exchange does not tell its limits any more. The venue works.
func TestNoLimits(t *testing.T) {
	run(t, func(t *testing.T) {
		x := newExchange(t, 5)
		x.List("AUSDT", 0)
		answer := x.Answer
		x.Answer = func(path string, get func(string) string) (int, string) {
			status, body := answer(path, get)
			return status, strings.Replace(body, `"rateLimits"`, `"others"`, 1)
		}
		r := open1(t, x, nil)
		r.Follow(all(Want{Data: Trades | Depth, From: 1}))
		x.Run(2*time.Minute, time.Second)
		time.Sleep(time.Minute)
		r.k.Check("no limits", map[string]int64{"AUSDT": 1})
		r.stop()
		if !strings.Contains(r.log.String(), "limit not told") {
			t.Error("it is not in the log")
		}
	})
}

// TestTurnover: who is the busiest.
func TestTurnover(t *testing.T) {
	run(t, func(t *testing.T) {
		u := newTurnover()
		u.learn([]Symbol{{Symbol: "BTCUSDT", Quote: "USDT"}, {Symbol: "ETHBTC", Quote: "BTC"}, {Symbol: "BTCJPY", Quote: "JPY"}, {Symbol: "AB", Quote: "B"}})
		n := venuetest.Number
		m := &market.Tickers{List: []market.Ticker{
			{Symbol: "BTCUSDT", Last: n(100), QuoteVolume: n(5000)}, {Symbol: "ETHBTC", Last: n(1), QuoteVolume: n(70)},
			{Symbol: "USDTJPY", Last: n(150), QuoteVolume: n(1)}, {Symbol: "BTCJPY", Last: n(15000), QuoteVolume: n(900000)}, {Symbol: "AB", QuoteVolume: n(3)},
		}}
		got := map[string]int64{}
		for range ready - 1 {
			u.take(m)
		}
		select {
		case <-u.ready:
			t.Error("ready too early")
		default:
		}
		u.take(m)
		<-u.ready
		for _, s := range []string{"BTCUSDT", "ETHBTC", "BTCJPY", "AB", "NEW"} {
			got[s] = u.of(s)
		}
		if want := map[string]int64{"BTCUSDT": 5000, "ETHBTC": 7000, "BTCJPY": 6000, "AB": 3, "NEW": 0}; !maps.Equal(got, want) {
			t.Errorf("%v, want %v", got, want)
		}
		u.take(m)
		time.Sleep(2 * patience)
		begin := time.Now()
		<-newTurnover().ready
		if d := time.Since(begin); d != patience {
			t.Errorf("without prices ready after %v", d)
		}
	})
}
