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

package derivatives

import (
	"fmt"
	"log/slog"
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

	fetchinverse "github.com/pequin/exmd/internal/binance/internal/derivatives/internal/fetch/inverse"
	fetchlinear "github.com/pequin/exmd/internal/binance/internal/derivatives/internal/fetch/linear"
	fetchoptions "github.com/pequin/exmd/internal/binance/internal/derivatives/internal/fetch/options"
	"github.com/pequin/exmd/internal/binance/internal/derivatives/internal/limiter"
	"github.com/pequin/exmd/internal/binance/internal/derivatives/internal/query"
	streaminverse "github.com/pequin/exmd/internal/binance/internal/derivatives/internal/stream/inverse"
	streamlinear "github.com/pequin/exmd/internal/binance/internal/derivatives/internal/stream/linear"
	streamoptions "github.com/pequin/exmd/internal/binance/internal/derivatives/internal/stream/options"
	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/binance/internal/venuetest"
	"github.com/pequin/exmd/internal/conductor"
	"github.com/pequin/exmd/internal/journal"
	"github.com/pequin/exmd/internal/market"
	"github.com/pequin/exmd/internal/stamp"
)

func milli(t stamp.Time) int64 { return int64(t) / 1_000_000 }

func option(symbol string) bool { return strings.Contains(symbol, "-") }

func inverse(symbol string) bool { return strings.Contains(symbol, "USD_") }

// asset is what an option of the tests is about: "A-1-C" about "AUSDT".
func asset(symbol string) string { return symbol[:strings.IndexByte(symbol, '-')] + "USDT" }

func diff(stream string) func(d *market.Diff) (string, string) {
	return func(d *market.Diff) (string, string) {
		name := stream
		if option(d.Symbol) {
			name = "@depth@100ms"
		}
		return strings.ToLower(d.Symbol) + name, fmt.Sprintf(`{"e":"depthUpdate","E":%d,"T":%d,"s":%q,"U":%d,"u":%d,"pu":%d,"b":%s,"a":[]}`,
			milli(d.Event), milli(d.Time), d.Symbol, d.First, d.Last, d.Prev, venuetest.Levels(d.Bids))
	}
}

var style = venuetest.Style{
	Prev: true,
	Trade: func(t *market.Trade) (stream, text string) {
		stream = strings.ToLower(t.Symbol) + "@trade"
		if option(t.Symbol) {
			stream = strings.ToLower(asset(t.Symbol)) + "@optionTrade"
		}
		return stream, fmt.Sprintf(`{"e":"trade","E":%d,"T":%d,"s":%q,"t":%d,"p":"%v","q":"%v","X":"MARKET","m":false}`, milli(t.Event), milli(t.Time), t.Symbol, t.ID, t.Price, t.Size)
	},
	Agg: func(a *market.AggTrade) (stream, text string) {
		return strings.ToLower(a.Symbol) + "@aggTrade", fmt.Sprintf(`{"e":"aggTrade","E":%d,"a":%d,"s":%q,"p":"%v","q":"%v","nq":"%v","f":%d,"l":%d,"T":%d,"m":false}`,
			milli(a.Event), a.ID, a.Symbol, a.Price, a.Size, a.Shown, a.First, a.Last, milli(a.Time))
	},
	Diff: diff("@depth@0ms"),
}

// exchange is the derivatives.
type exchange struct {
	*venuetest.Exchange
	pending map[string]bool // under the lock of the other
	reject  bool            // WS-API does not take contracts of inverse
}

func newExchange(t *testing.T, seed uint64) *exchange {
	const limits = `"rateLimits":[{"rateLimitType":"REQUEST_WEIGHT","interval":"MINUTE","intervalNum":1,"limit":%d}]`
	st := style
	st.Copy = func(d *market.Diff) (streams []string, text string) {
		name, text := diff("")(d)
		if option(d.Symbol) {
			return nil, ""
		}
		return []string{name + "@rpiDepth@500ms", name + "@depth@100ms"}, text
	}
	x := &exchange{Exchange: venuetest.New(t, seed, st), pending: map[string]bool{}}
	x.Limits = "," + fmt.Sprintf(limits, 2400)
	x.Answer = func(path string, get func(string) string) (int, string) {
		limit, _ := strconv.Atoi(get("limit"))
		from, _ := strconv.ParseInt(get("fromId"), 10, 64)
		symbol := get("symbol")
		s := x.Symbol(symbol)
		what := path[strings.LastIndexByte(path, '/')+1:]
		is := func(name string) bool { return !option(name) && !inverse(name) }
		switch {
		case strings.HasPrefix(path, "/dapi/"):
			is = inverse
		case strings.HasPrefix(path, "/eapi/"):
			is = option
		}
		names := slices.DeleteFunc(x.Names(), func(name string) bool { return !is(name) })
		now := time.Now().UnixMilli()
		if slices.Contains([]string{"depth", "rpiDepth", "trades", "aggTrades", "openInterest"}, what) && s == nil {
			return 400, `{"code":-1121,"msg":"Invalid symbol."}`
		}
		switch what {
		case "time":
			return 200, fmt.Sprintf(`{"serverTime":%d}`, now)
		case "exchangeInfo":
			if path[1] == 'e' {
				return 200, fmt.Sprintf(`{"serverTime":%d,%s,"optionSymbols":%s}`, now, fmt.Sprintf(limits, 400), venuetest.Join(names, func(name *string) string {
					status := "TRADING"
					if x.pending[*name] {
						status = "PENDING_TRADING"
					}
					return fmt.Sprintf(`{"symbol":%q,"side":"CALL","strikePrice":"1","underlying":%q,"unit":1,"quoteAsset":"USDT","status":%q,"contractType":"CRYPTO_OPTIONS","underlyingType":"CRYPTO","expiryDate":%d,"filters":[{"filterType":"PRICE_FILTER","tickSize":"1"},{"filterType":"LOT_SIZE","stepSize":"1"}]}`,
						*name, asset(*name), status, time.Date(2000, 6, 1, 8, 0, 0, 0, time.UTC).UnixMilli())
				}))
			}
			return 200, fmt.Sprintf(`{"timezone":"UTC","serverTime":%d,%s,"exchangeFilters":[],"symbols":%s}`, now, fmt.Sprintf(limits, 2400), venuetest.Join(names, func(name *string) string {
				status, pair := "status", *name
				if inverse(*name) {
					status, pair = "contractStatus", (*name)[:strings.IndexByte(*name, '_')]
				}
				return fmt.Sprintf(`{"symbol":%q,"pair":%q,"contractType":"PERPETUAL","deliveryDate":4133404800000,"onboardDate":1,%q:"TRADING","baseAsset":"A","quoteAsset":"USDT","marginAsset":"USDT","pricePrecision":2,"quantityPrecision":3,"baseAssetPrecision":8,"quotePrecision":8,"underlyingType":"COIN","underlyingSubType":[],"contractSize":10,"orderTypes":["LIMIT"],"filters":[{"filterType":"PRICE_FILTER","minPrice":"1","maxPrice":"1000","tickSize":"1"},{"filterType":"LOT_SIZE","minQty":"1","maxQty":"1000","stepSize":"1"}]}`, *name, pair, status)
			}))
		case "depth", "rpiDepth":
			if path == "depth" && inverse(symbol) && x.reject {
				return 400, ""
			}
			b := x.Book(symbol)
			return 200, fmt.Sprintf(`{"lastUpdateId":%d,"E":%d,"T":%d,"bids":%s,"asks":[]}`, b.Last, milli(b.Event), milli(b.Time), venuetest.Levels(b.Bids))
		case "trades":
			return 200, venuetest.Join(s.Recent(limit), func(t *market.Trade) string {
				if option(symbol) {
					return fmt.Sprintf(`{"id":1,"tradeId":%d,"symbol":%q,"price":"%v","qty":"%v","quoteQty":"1","side":1,"time":%d}`, t.ID, symbol, t.Price, t.Size, milli(t.Time))
				}
				retail := `,"isRPITrade":false`
				if inverse(symbol) {
					retail = ""
				}
				return fmt.Sprintf(`{"id":%d,"price":"%v","qty":"%v","time":%d,"isBuyerMaker":false%s}`, t.ID, t.Price, t.Size, milli(t.Time), retail)
			})
		case "aggTrades":
			l := s.Aggs[max(0, len(s.Aggs)-limit):]
			if from > 0 {
				l = s.Aggs[min(len(s.Aggs), int(from-1)):]
				l = l[:min(len(l), limit)]
			}
			return 200, venuetest.Join(l, func(a *market.AggTrade) string {
				return fmt.Sprintf(`{"a":%d,"p":"%v","q":"%v","nq":"%v","f":%d,"l":%d,"T":%d,"m":false}`, a.ID, a.Price, a.Size, a.Shown, a.First, a.Last, milli(a.Time))
			})
		case "openInterest":
			return 200, fmt.Sprintf(`{"symbol":%q,"openInterest":"5","time":%d}`, symbol, now)
		case "constituents":
			return 200, fmt.Sprintf(`{"symbol":%q,"time":%d,"constituents":[{"exchange":"okex","symbol":"A-B","price":"1","weight":"1"}]}`, symbol, now)
		case "24hr":
			return 200, venuetest.Join(names, func(name *string) string {
				last := int64(-1)
				if l := x.Symbol(*name).Recent(1); len(l) > 0 {
					last = l[0].ID
				}
				return fmt.Sprintf(`{"symbol":%q,"openPrice":"1","highPrice":"1","lowPrice":"1","lastPrice":"1","volume":"1","quoteVolume":"1","baseVolume":"1","openTime":1,"closeTime":%d,"firstId":1,"lastId":%d,"count":1}`, *name, now, last)
			})
		case "ticker":
			return 200, venuetest.Join(names, func(name *string) string {
				var last int64
				if l := x.Symbol(*name).Recent(1); len(l) > 0 {
					last = milli(l[0].Time)
				}
				return fmt.Sprintf(`{"symbol":%q,"lastPrice":"1","open":"1","high":"1","low":"1","volume":"1","amount":"1","openTime":1,"closeTime":%d}`, *name, last)
			})
		case "fundingRate", "fundingInfo", "symbolAdlRisk", "insuranceBalance", "blockTrades", "exerciseHistory", "delivery-price",
			"globalLongShortAccountRatio", "topLongShortAccountRatio", "topLongShortPositionRatio":
			return 200, "[]"
		}
		t.Errorf("a request of %s", path)
		return 404, ""
	}
	return x
}

// rig is a venue at an exchange. What comes besides trades and books is counted.
type rig struct {
	*Venue
	x         *exchange
	k, retail *venuetest.Keeper
	log       *venuetest.Log
	c         *conductor.Conductor
	stop      func()

	mu    sync.Mutex
	count map[string]int
}

func (r *rig) add(what string, n int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.count[what] += n
}

func counted[E any](r *rig, what string) func(E) { return func(E) { r.add(what, 1) } }

func (r *rig) gap(d Data, g market.Gap) {
	switch d {
	case Trades:
		r.k.Lost(g)
	case Depth:
		r.k.Broken(g)
	case RetailDepth:
		r.retail.Broken(g)
	default:
		r.add("gap "+d.String(), 1)
	}
}

func open1(t *testing.T, x *exchange, change func(h *Handler)) *rig {
	t.Helper()
	r := &rig{x: x, k: x.Keep(), retail: x.Keep(), log: &venuetest.Log{}, count: map[string]int{}}
	log := journal.New(slog.New(slog.NewTextHandler(r.log, nil)))
	c := conductor.New(log)
	r.c = c
	h := Handler{
		Linear: Linear{
			Contracts: func(l []Contract) { r.add("linear", len(l)) },
			Trades:    r.k.Trade, Agg: r.k.Agg, Refill: r.k.Refill, Diffs: r.k.Diff, Book: r.k.Book, RetailDiffs: r.retail.Diff, RetailBook: r.retail.Book,
			Quotes: counted[*market.Quote](r, "quotes"), Interest: func(o market.OpenInterest) { r.add("interest "+o.Symbol, 1) },
			Index: func(x *market.Index) { r.add("index "+x.Symbol, 1) }, Gap: r.gap, Marks: counted[*market.Marks](r, "marks"),
		},
		Inverse: Inverse{
			Contracts: func(l []Contract) { r.add("inverse", len(l)) },
			Trades:    r.k.Trade, Agg: r.k.Agg, Refill: r.k.Refill, Diffs: r.k.Diff, Book: r.k.Book,
			Interest: func(o market.OpenInterest) { r.add("interest "+o.Symbol, 1) }, Index: func(x *market.Index) { r.add("index "+x.Symbol, 1) },
			IndexPrice: func(x *market.Index) { r.add("price "+x.Symbol, 1) }, Marks: func(m *market.Mark) { r.add("mark "+m.Symbol, 1) },
			Fundings: func([]market.Funding) {}, Gap: r.gap,
		},
		Options: Options{
			Contracts: func(l []Option) { r.add("options", len(l)) },
			Trades:    r.k.Trade, Refill: r.k.Refill, Diffs: r.k.Diff, Book: r.k.Book, Gap: r.gap,
			Quotes: func(q *market.Quote) { r.add("quote "+q.Symbol, 1) },
			Marks: func(m *market.OptionMarks) {
				for i := range m.List {
					r.add("mark "+m.List[i].Symbol, 1)
				}
			},
			Interest: func(l *market.OpenInterests) {
				for i := range l.List {
					r.add("interest "+l.List[i].Symbol, 1)
				}
			},
		},
	}
	if change != nil {
		change(&h)
	}
	set, err := limiter.Open(pool.Config{Log: log})
	if err != nil {
		t.Fatal(err)
	}
	http, ws, api := []rscl.Option{rscl.NetDialer(x.REST.Dial)}, []wscl.Option{wscl.NetDialer(x.Stream.Dial)}, []wscl.Option{wscl.NetDialer(x.API.Dial)}
	r.Venue = open(log, h, clients{
		set:           set,
		linear:        fetchlinear.Config{Set: set, Log: log, Options: http, URL: "http://exchange"},
		inverse:       fetchinverse.Config{Set: set, Log: log, Options: http, URL: "http://exchange"},
		options:       fetchoptions.Config{Set: set, Log: log, Options: http, URL: "http://exchange"},
		query:         query.Config{Set: set, Log: log, Options: api, URL: "ws://api"},
		streamLinear:  streamlinear.Config{Set: set, Member: c.Join("linear"), Log: log, Options: ws, URL: "ws://first", Second: "ws://second"},
		streamInverse: streaminverse.Config{Set: set, Member: c.Join("inverse"), Log: log, Options: ws, URL: "ws://first", Second: "ws://second"},
		streamOptions: streamoptions.Config{Set: set, Member: c.Join("options"), Log: log, Options: ws, URL: "ws://first", Second: "ws://second"},
	})
	r.stop = func() {
		begin := time.Now()
		r.Venue.Close()
		c.Close()
		if d := time.Since(begin); d > 3*time.Second {
			t.Errorf("Close takes %v", d)
		}
		if s := r.log.String(); strings.Contains(s, "level=ERROR") || os.Getenv("LOG") != "" {
			t.Error(s)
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

func want[S any](w Want) func(*S) Want { return func(*S) Want { return w } }

// TestVenue: all three markets, and connections break one by one and all
// together, requests fail, trades are not sent. Every trade comes once, and the
// books are right.
func TestVenue(t *testing.T) {
	for seed := range uint64(3) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			run(t, func(t *testing.T) {
				x := newExchange(t, seed)
				from := map[string]int64{"AUSDT": 1, "BUSDT": 3000, "AUSD_PERP": 1, "A-1-C": 1, "A-2-C": 1, "B-1-P": 1}
				for name := range from {
					x.List(name, 0)
				}
				for range 2000 {
					x.Trade("BUSDT", 3, false) // of the past
				}
				r := open1(t, x, nil)
				r.Linear(func(c *Contract) Want { return Want{Data: Trades | Depth | RetailDepth, From: from[c.Symbol]} })
				r.Inverse(func(c *Contract) Want { return Want{Data: Trades | Depth, From: from[c.Symbol]} })
				r.Options(func(o *Option) Want { return Want{Data: Trades | Depth, From: from[o.Symbol]} })
				const step = 400 * time.Millisecond
				calm := func(what string) venuetest.Report {
					t.Helper()
					x.Run(20*time.Second, step)
					time.Sleep(90 * time.Second)
					r.retail.Books(what+", retail", "AUSDT", "BUSDT")
					return r.k.Check(what, from)
				}
				x.Run(2*time.Minute, step)
				before := calm("the beginning")
				if n := x.Asked()["openInterest"]; n > 0 {
					t.Errorf("the open interest, which nobody wants, asked for %d times", n)
				}
				if before.Agg == 0 {
					t.Error("no AggTrades of what is long ago")
				}
				for range 4 {
					for _, c := range x.Stream.Conns() {
						if c.Alive() {
							c.Break()
							break
						}
					}
					x.Run(20*time.Second, step)
				}
				before = calm("one connection after another")
				for range 2 {
					x.Cut()
					x.Run(30*time.Second, step)
				}
				after := calm("all connections at once")
				if after.Refills == before.Refills || after.Books == before.Books || after.Lost > 0 {
					t.Errorf("before %+v, after %+v", before, after)
				}
				x.Trade("A-1-C", 5, true)
				x.Trade("A-1-C", 1, false)
				x.Trade("B-1-P", 5, true) // and then it is quiet
				time.Sleep(11 * time.Minute)
				if hidden := r.k.Check("trades that were not sent", from); hidden.Unsent != after.Unsent+10 {
					t.Errorf("%d of 10 trades that were not sent", hidden.Unsent-after.Unsent)
				}
				x.Cut()
				for name := range from {
					x.Trade(name, 7, false) // and then it is quiet
				}
				time.Sleep(time.Minute)
				r.k.Check("quiet contracts", from)
				x.Fail(func(path string) bool { return !strings.HasPrefix(path, "/") })
				x.Cut()
				x.Run(time.Minute, step)
				calm("no WS-API")
				x.Fail(nil)
				r.stop()
				x.Run(time.Minute, step)
			})
		})
	}
}

// listened returns which streams somebody listens to, of those named.
func (x *exchange) listened(names ...string) (l []string) {
	for _, name := range names {
		if x.Listened(name) {
			l = append(l, name)
		}
	}
	return l
}

// TestSpare: the exchange stops sending streams that are not in its
// documentation, and the connections go on. Others take their place, and give it
// back. A market that is only quiet does not deceive us.
func TestSpare(t *testing.T) {
	run(t, func(t *testing.T) {
		x := newExchange(t, 3)
		from := map[string]int64{"AUSDT": 1, "BUSDT": 1, "AUSD_PERP": 1}
		for name := range from {
			x.List(name, 0)
		}
		x.List("A-1-C", 0)
		r := open1(t, x, func(h *Handler) {
			h.Linear.Interest, h.Linear.Index, h.Inverse.Interest, h.Inverse.Index = nil, nil, nil, nil
		})
		data := Want{Data: Trades | Depth | Quotes, From: 1}
		r.Linear(want[Contract](data))
		r.Inverse(want[Contract](data))
		r.Options(want[Option](data))
		const step = 500 * time.Millisecond
		others := []string{"ausdt@aggTrade", "busdt@aggTrade", "ausd_perp@aggTrade", "ausdt@depth@100ms", "busdt@depth@100ms", "ausd_perp@depth@100ms", "a-1-c@bookTicker"}
		quote := func(stream string, id int) {
			x.Send(stream, fmt.Sprintf(`{"e":"bookTicker","u":%d,"s":"A-1-C","b":"1","B":"1","a":"2","A":"1","T":%d,"E":%d}`, id, time.Now().UnixMilli(), time.Now().UnixMilli()))
		}
		id := 0
		both := func(d time.Duration) { // quotes come, too
			for range d / time.Minute {
				id++
				quote("!optionBookTicker", id)
				x.Run(time.Minute, step)
			}
		}
		both(4 * time.Minute)
		for range 15 { // nothing but the quotes
			id++
			quote("!optionBookTicker", id)
			time.Sleep(time.Minute)
		}
		if l := x.listened(others...); len(l) > 0 {
			t.Errorf("a quiet market: %v", l)
		}
		r.k.Check("a quiet market", from)
		before := r.k.Check("before", from)

		x.Silence("trade", true)
		x.Silence("depth@0ms", true)
		both(5 * time.Minute)
		if l := x.listened(others...); !slices.Equal(l, others[:6]) {
			t.Errorf("silent: %v, want %v", l, others[:6])
		}
		time.Sleep(time.Minute)
		x.List("CUSDT", 0)
		from["CUSDT"] = 1
		x.Send("!contractInfo", fmt.Sprintf(`{"e":"contractInfo","E":%d,"s":"CUSDT"}`, time.Now().UnixMilli()))
		both(3 * time.Minute)
		time.Sleep(time.Minute)
		if !x.Listened("cusdt@aggTrade") {
			t.Error("a new contract has no AggTrades")
		}
		if silent := r.k.Check("silent", from); silent.Agg == before.Agg {
			t.Error("no trade has come in another way")
		}

		x.Silence("trade", false)
		x.Silence("depth@0ms", false)
		both(2 * time.Minute)
		if l := x.listened(others...); len(l) > 0 {
			t.Errorf("they are back: %v", l)
		}
		time.Sleep(time.Minute)
		r.k.Check("back", from)

		r.mu.Lock()
		clear(r.count)
		r.mu.Unlock()
		x.Silence("optionBookTicker", true)
		time.Sleep(3 * time.Minute)
		if l := x.listened(others...); !slices.Contains(l, "a-1-c@bookTicker") {
			t.Errorf("quotes of options: %v", l)
		}
		quote("a-1-c@bookTicker", id+1)
		quote("a-1-c@bookTicker", id+2)
		time.Sleep(time.Second)
		quote("!optionBookTicker", id+1)
		quote("!optionBookTicker", id+2)
		quote("!optionBookTicker", id+3)
		time.Sleep(time.Second)
		r.mu.Lock()
		if n := r.count["quote A-1-C"]; n != 3 {
			t.Errorf("%d quotes, want 3", n)
		}
		r.mu.Unlock()
		r.quietly()
		if n := strings.Count(r.log.String(), "stream withheld"); n < 5 {
			t.Errorf("%d records of silent streams, want 5", n)
		}
	})
}

// quietly stops the venue; errors in the log are expected.
func (r *rig) quietly() {
	r.Venue.Close()
	r.c.Close()
}

// TestFollow: what is switched on and off, and what is handed out.
func TestFollow(t *testing.T) {
	run(t, func(t *testing.T) {
		x := newExchange(t, 1)
		for _, name := range []string{"AUSDT", "BUSDT", "AUSD_PERP", "AUSD_000630", "BUSD_PERP", "A-1-C", "A-2-C", "B-1-P"} {
			x.List(name, 0)
			x.Change(name)
		}
		x.Fail(func(path string) bool { return !strings.HasPrefix(path, "/") }) // WS-API does not work from the beginning
		r := open1(t, x, nil)
		defer r.quietly() // no quotes of options come, and that is an error
		time.Sleep(time.Minute)
		streams := []string{
			"ausdt@trade", "ausdt@depth@0ms", "ausdt@rpiDepth@500ms", "ausdt@bookTicker", "busdt@trade", "busdt@depth@0ms",
			"ausd_perp@trade", "ausd_perp@markPrice@1s", "ausd@indexPrice", "ausd_000630@trade", "busd_perp@trade", "busd_perp@markPrice@1s", "busd@indexPrice",
			"ausdt@optionTrade", "busdt@optionTrade", "a-1-c@depth@100ms", "a-2-c@depth@100ms", "ausdt@optionMarkPrice", "ausdt@optionOpenInterest@000601",
		}
		on := func(what string, want ...string) {
			t.Helper()
			if l := x.listened(streams...); !slices.Equal(l, want) {
				t.Errorf("%s: %q, want %q", what, l, want)
			}
		}
		count := func(what string, want map[string]bool) {
			t.Helper()
			r.mu.Lock()
			defer r.mu.Unlock()
			for name, is := range want {
				if (r.count[name] > 0) != is {
					t.Errorf("%s: %s has come %d times, want %v", what, name, r.count[name], is)
				}
			}
			clear(r.count)
		}
		on("nothing is wanted")
		count("the lists", map[string]bool{"linear": true, "inverse": true, "options": true})

		pick := func(m map[string]Data) (func(*Contract) Want, func(*Option) Want) {
			return func(c *Contract) Want { return Want{Data: m[c.Symbol]} }, func(o *Option) Want { return Want{Data: m[o.Symbol]} }
		}
		f, o := pick(map[string]Data{"AUSDT": RetailDepth, "BUSDT": Interest, "AUSD_PERP": Index, "AUSD_000630": Index, "BUSD_PERP": Payments, "A-1-C": Depth, "B-1-P": Mark})
		r.Linear(f)
		r.Inverse(f)
		r.Options(o)
		time.Sleep(4 * time.Minute)
		on("one kind each", "ausdt@trade", "ausdt@rpiDepth@500ms", "busdt@trade", "ausd_perp@trade", "ausd@indexPrice", "ausd_000630@trade", "busd_perp@trade", "busd_perp@markPrice@1s",
			"ausdt@optionTrade", "busdt@optionTrade", "a-1-c@depth@100ms")
		r.retail.Books("a contract by itself", "AUSDT")
		x.Trade("BUSDT", 1, false)
		mark := func(symbol string) {
			x.Send(strings.ToLower(symbol)+"@markPrice@1s", fmt.Sprintf(`{"e":"markPriceUpdate","E":%d,"s":%q,"p":"1","ap":"1","P":"1","i":"1","r":"0.1","T":%d,"st":2}`, time.Now().UnixMilli(), symbol, time.Now().Add(time.Hour).UnixMilli()))
		}
		mark("BUSD_PERP")
		x.Send("ausd@indexPrice", fmt.Sprintf(`{"E":%d,"s":"AUSD","p":"5","e":"IndexUpdate"}`, time.Now().UnixMilli()))
		x.Send("ausdt@optionTrade", fmt.Sprintf(`{"e":"trade","E":%d,"T":%d,"s":"A-2-C","t":5,"p":"1","q":"1","X":"MARKET","m":false}`, time.Now().UnixMilli(), time.Now().UnixMilli()))
		time.Sleep(3 * time.Minute)
		count("one kind each", map[string]bool{
			"interest BUSDT": true, "interest AUSDT": false, "interest AUSD_PERP": false, "index AUSD": true, "index BUSDT": false, "index BUSD": false,
			"price AUSD": true, "mark BUSD_PERP": false,
		})

		f, o = pick(map[string]Data{"AUSDT": Trades, "AUSD_PERP": Mark, "BUSD_PERP": 0, "AUSD_000630": Index, "A-1-C": Interest | Mark | Quotes, "A-2-C": Depth})
		r.Linear(f)
		r.Inverse(f)
		r.Options(o)
		time.Sleep(4 * time.Minute)
		on("others", "ausdt@trade", "ausd_perp@trade", "ausd_perp@markPrice@1s", "ausd@indexPrice", "ausd_000630@trade",
			"ausdt@optionTrade", "a-2-c@depth@100ms", "ausdt@optionMarkPrice", "ausdt@optionOpenInterest@000601")
		mark("AUSD_PERP")
		one := `{"s":%q,"mp":"1","E":%d,"e":"markPrice","i":"1","P":"0","hl":"2","ll":"1","vo":"1","rf":"1","t":"0","g":"0"}`
		now := time.Now().UnixMilli()
		x.Send("ausdt@optionMarkPrice", "["+fmt.Sprintf(one, "A-1-C", now)+","+fmt.Sprintf(one, "A-2-C", now)+"]")
		x.Send("ausdt@optionOpenInterest@000601", fmt.Sprintf(`[{"e":"openInterest","E":%d,"s":"A-1-C","o":"1","h":"1"},{"e":"openInterest","E":%d,"s":"A-2-C","o":"1","h":"1"}]`, now, now))
		for _, s := range []string{"A-1-C", "A-2-C"} {
			x.Send("!optionBookTicker", fmt.Sprintf(`{"e":"bookTicker","u":%d,"s":%q,"b":"1","B":"1","a":"2","A":"1","T":%d,"E":%d}`, now+int64(s[2]), s, now, now))
		}
		time.Sleep(time.Second)
		if s := r.futures.inverse; !s.has("AUSD", Index) || s.has("BUSD", All&^Payments) || !s.has("BUSD", Payments) {
			t.Error("what is wanted of the pairs")
		}
		count("others", map[string]bool{"mark AUSD_PERP": true, "mark A-1-C": true, "mark A-2-C": false, "interest A-1-C": true, "interest A-2-C": false, "quote A-1-C": true, "quote A-2-C": false})
		r.k.Books("an option by itself", "A-2-C")
	})
}

// TestBusyUnknown: before the first contracts are switched on there is none to ask
// about, and that is no reason to fall over.
func TestBusyUnknown(t *testing.T) {
	if got := (&side{}).busy(0); got != "" {
		t.Errorf("the busiest is %q", got)
	}
}

// TestBusiest: of the busiest contract only trades are wanted, and the order books
// of another one go silent. That is noticed all the same.
func TestBusiest(t *testing.T) {
	run(t, func(t *testing.T) {
		x := newExchange(t, 1)
		x.List("AUSDT", 0)
		x.List("BUSDT", 0)
		r := open1(t, x, func(h *Handler) { h.Inverse, h.Options = Inverse{}, Options{} })
		for i, s := range []string{"AUSDT", "BUSDT"} {
			for k := range ready {
				x.Send("!miniTicker@arr", fmt.Sprintf(`[{"e":"24hrMiniTicker","E":%d,"s":%q,"c":"1","o":"1","h":"1","l":"1","v":"1","q":"%d","st":1}]`, time.Now().UnixMilli()+int64(1000*(ready*i+k)), s, 1000-i))
				time.Sleep(time.Second)
			}
		}
		data := map[string]Data{"AUSDT": Trades, "BUSDT": Trades | Depth}
		r.Linear(func(c *Contract) Want { return Want{Data: data[c.Symbol], From: 1} })
		x.Run(2*time.Minute, time.Second)
		if a, b := *r.futures.linear.busiest[0].Load(), *r.futures.linear.busiest[1].Load(); a != "AUSDT" || b != "BUSDT" {
			t.Errorf("the busiest are %q and %q", a, b)
		}
		x.Silence("depth@0ms", true)
		x.Run(5*time.Minute, time.Second)
		if !x.Listened("busdt@depth@100ms") {
			t.Error("nobody has noticed")
		}
		r.Linear(want[Contract](Want{}))
		time.Sleep(time.Second)
		if s := r.futures.linear; s.has("AUSDT", All) || s.has("BUSDT", All) {
			t.Error("what is not wanted any more is given out")
		}
		r.quietly()
	})
}

// TestInverse: WS-API does not take the contracts of COIN-M any more, so REST is
// asked, and WS-API only once an hour.
func TestInverse(t *testing.T) {
	run(t, func(t *testing.T) {
		x := newExchange(t, 1)
		x.reject = true
		x.List("AUSD_PERP", 0)
		x.List("BUSD_PERP", 0)
		x.Change("AUSD_PERP")
		x.Change("BUSD_PERP")
		r := open1(t, x, func(h *Handler) { h.Linear, h.Options = Linear{}, Options{} })
		r.Inverse(want[Contract](Want{Data: Depth}))
		r.Linear(want[Contract](Want{Data: Depth})) // nobody is there for that
		time.Sleep(4 * time.Minute)
		r.k.Books("from REST", "AUSD_PERP", "BUSD_PERP")
		x.Cut()
		time.Sleep(4 * time.Minute)
		x.Change("AUSD_PERP")
		time.Sleep(time.Minute)
		r.stop()
		if n := strings.Count(r.log.String(), "msg=refused"); n > 2 {
			t.Errorf("%d refusals", n)
		}
	})
}

// TestGone: a contract that the exchange takes from its list.
func TestGone(t *testing.T) {
	run(t, func(t *testing.T) {
		x := newExchange(t, 1)
		x.List("AUSDT", 0)
		x.List("BUSDT", 0)
		r := open1(t, x, nil)
		r.Linear(want[Contract](Want{Data: Trades}))
		time.Sleep(time.Minute)
		x.Trade("AUSDT", 1, false)
		time.Sleep(time.Minute)
		x.Asked()
		x.Delist("AUSDT")
		time.Sleep(6 * time.Minute)
		if n := x.Asked()["trades"]; n != 4 { // three times because the market is silent
			t.Errorf("the last trades asked for %d times", n)
		}
		time.Sleep(2 * time.Minute)
		if l := x.listened("ausdt@trade", "busdt@trade"); !slices.Equal(l, []string{"busdt@trade"}) {
			t.Errorf("%v", l)
		}
		r.stop()
	})
}

// TestPending: an option that is listed before it is traded. Its book begins
// empty and needs no snapshot, and nothing of it is missed.
func TestPending(t *testing.T) {
	run(t, func(t *testing.T) {
		x := newExchange(t, 1)
		x.List("A-1-C", 0)
		x.pending["A-1-C"] = true
		x.List("A-2-C", 0)
		r := open1(t, x, func(h *Handler) { h.Linear, h.Inverse = Linear{}, Inverse{} })
		r.Options(want[Option](Want{Data: Trades | Depth}))
		time.Sleep(5 * time.Minute)
		if n := x.Asked()["depth"]; n != 1 {
			t.Errorf("%d snapshots, want that of the option that is traded", n)
		}
		x.Inside(func() { delete(x.pending, "A-1-C") })
		time.Sleep(5 * time.Minute)
		if n := x.Asked()["depth"]; n != 1 {
			t.Errorf("%d snapshots of an option without orders that is traded now", n)
		}
		x.Trade("A-1-C", 2, true)
		time.Sleep(11 * time.Minute)
		r.k.Check("its first trades were not sent", map[string]int64{"A-1-C": 0})
		x.Delist("A-2-C")
		time.Sleep(5 * time.Minute)
		if x.Asked()["trades"] == 0 {
			t.Error("the last trades of an option that has expired are not asked for")
		}
		r.stop()
	})
}
