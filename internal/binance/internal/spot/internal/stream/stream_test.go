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

package stream

import (
	"bytes"
	"cmp"
	"encoding/json/v2"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pequin/dnum"
	"github.com/pequin/wscl"

	"github.com/pequin/exmd/internal/binance/internal/fake"
	"github.com/pequin/exmd/internal/binance/internal/feed"
	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/binance/internal/spot/internal/limiter"
	"github.com/pequin/exmd/internal/binance/internal/wire"
	"github.com/pequin/exmd/internal/conductor"
	"github.com/pequin/exmd/internal/market"
	"github.com/pequin/exmd/internal/stamp"
)

func num(t testing.TB, s string) dnum.Decimal {
	t.Helper()
	d, err := dnum.Parse([]byte(s))
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func levels(t testing.TB, texts ...string) (l []market.Level) {
	for i := 0; i < len(texts); i += 2 {
		l = append(l, market.Level{Price: num(t, texts[i]), Size: num(t, texts[i+1])})
	}
	return l
}

func micro(us int64) stamp.Time { return stamp.Time(us * 1000) }

// samples returns an event of every type as the exchange sends it. All were
// recorded on 2026-12-23, save @blockTrade, which is an example of the
// documentation with times in microseconds.
func samples(t testing.TB) map[string]string {
	t.Helper()
	all := map[string]string{
		"bnbbtc@blockTrade": `{"e":"blockTrade","E":1772506983582123,"s":"BNBBTC","t":582,"p":"0.052","q":"5838","T":1772506983321456,"m":true}`,
	}
	data, err := os.ReadFile("../../../wire/testdata/spot.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	for line := range bytes.Lines(data) {
		if name, event, ok := wire.Event(bytes.TrimSpace(line)); ok {
			all[string(name)] = string(event)
		}
	}
	// It differs from this one in the number of prices only.
	all["btcusdt@depth20@100ms"] = all["btcusdt@depth5@100ms"]
	return all
}

// check reads an event into a value that has been used before, compares it, and
// checks that the number is found without parsing.
func check[E any](t *testing.T, kind feed.Kind[E], stream, symbol string, want E, order feed.Order) {
	t.Helper()
	text := samples(t)[stream]
	if text == "" {
		t.Fatalf("no sample of %s", stream)
	}
	if name := strings.ToLower(symbol) + kind.Suffix; name != stream {
		t.Errorf("the stream is called %s, not %s", stream, name)
	}
	var r wire.Reader
	var e E
	for range 2 {
		r.Reset([]byte(text))
		kind.Read(&r, symbol, &e)
		if err := r.End(); err != nil {
			t.Fatalf("%s: %v", stream, err)
		}
		if !reflect.DeepEqual(e, want) {
			t.Errorf("%s:\n%+v, want\n%+v", stream, e, want)
		}
	}
	if o := kind.Order(&e); o != order {
		t.Errorf("%s: order %+v, want %+v", stream, o, order)
	}
	if n, ok := kind.Key([]byte(text)); !ok || n != order.Last {
		t.Errorf("%s: number %d %v, want %d", stream, n, ok, order.Last)
	}
}

func TestRead(t *testing.T) {
	check(t, trades, "btcusdt@trade", "BTCUSDT", market.Trade{
		Symbol: "BTCUSDT", ID: 7069052347, Price: num(t, "47267.45000000"), Size: num(t, "0.00028000"), Taker: market.Sell,
		Time: micro(1798027811427261), Event: micro(1798027811427457),
	}, feed.Order{First: 7069052347, Last: 7069052347})
	check(t, blockTrades, "bnbbtc@blockTrade", "BNBBTC", market.Trade{
		Symbol: "BNBBTC", ID: 582, Price: num(t, "0.052"), Size: num(t, "5838"), Taker: market.Sell, OffBook: true,
		Time: micro(1772506983321456), Event: micro(1772506983582123),
	}, feed.Order{First: 582, Last: 582})
	check(t, diffs, "btcusdt@depth@100ms", "BTCUSDT", market.Diff{
		Symbol: "BTCUSDT", First: 105921599560, Last: 105921599571, Event: micro(1798027811014303),
		Bids: levels(t, "47161.93000000", "0.01386000", "47160.49000000", "0.00000000"),
		Asks: levels(t, "47269.62000000", "0.00000000", "47269.77000000", "0.00000000"),
	}, feed.Order{First: 105921599560, Last: 105921599571})
	check(t, top, "btcusdt@depth20@100ms", "BTCUSDT", market.Book{
		Symbol: "BTCUSDT", Last: 105921599571,
		Bids: levels(t, "47267.45000000", "3.60876000", "47267.44000000", "0.00066000"),
		Asks: levels(t, "47267.46000000", "1.71244000", "47267.47000000", "0.00033000"),
	}, feed.Order{First: 105921599571, Last: 105921599571})
	check(t, quotes, "btcusdt@bookTicker", "BTCUSDT", market.Quote{
		Symbol: "BTCUSDT", ID: 105921599583,
		Bid: levels(t, "47267.45000000", "3.60876000")[0], Ask: levels(t, "47267.46000000", "1.56435000")[0],
	}, feed.Order{First: 105921599583, Last: 105921599583})
	check(t, tickers, "!miniTicker@arr", "", market.Tickers{
		Event: micro(1798027810020307),
		List: []market.Ticker{{
			Symbol: "BTCUSDT", Event: micro(1798027810018073), Last: num(t, "47267.46000000"), Open: num(t, "45331.36000000"),
			High: num(t, "49588.00000000"), Low: num(t, "44952.53000000"), Volume: num(t, "31600.23200000"), QuoteVolume: num(t, "1485532355.63713350"),
		}, {
			Symbol: "ETHUSDT", Event: micro(1798027810020307), Last: num(t, "1521.51000000"), Open: num(t, "1470.83000000"),
			High: num(t, "1584.57000000"), Low: num(t, "1457.07000000"), Volume: num(t, "448299.13940000"), QuoteVolume: num(t, "680415069.02526100"),
		}},
	}, feed.Order{First: 1798027810018073000, Last: 1798027810018073000})
}

// TestMicroseconds: Spot sends milliseconds unless asked, and they would be read
// as times in January 1970.
func TestMicroseconds(t *testing.T) {
	if u, err := url.Parse(address); err != nil || u.Query().Get("timeUnit") != "MICROSECOND" {
		t.Errorf("%s: %v", address, err)
	}
}

func TestTaker(t *testing.T) {
	var r wire.Reader
	var e market.Trade
	r.Reset([]byte(strings.Replace(samples(t)["btcusdt@trade"], `"m":true`, `"m":false`, 1)))
	readTrade(&r, "BTCUSDT", &e)
	if err := r.End(); err != nil || e.Taker != market.Buy {
		t.Errorf("%v, %v: the buyer was not in the book", e.Taker, err)
	}
}

// missing removes one field after another from an event: none may turn into 0
// in silence.
func missing[E any](t *testing.T, kind feed.Kind[E], stream string, fields ...string) {
	t.Helper()
	text := samples(t)[stream]
	for _, field := range fields {
		broken := strings.Replace(text, `"`+field+`":`, `"renamed":`, 1)
		if broken == text {
			t.Fatalf("%s has no %s", stream, field)
		}
		var r wire.Reader
		var e E
		r.Reset([]byte(broken))
		kind.Read(&r, "BTCUSDT", &e)
		if err := r.End(); err == nil {
			t.Errorf("%s without %s: no error", stream, field)
		}
	}
}

func TestMissing(t *testing.T) {
	missing(t, trades, "btcusdt@trade", "E", "t", "p", "q", "T", "m")
	missing(t, blockTrades, "bnbbtc@blockTrade", "E", "t", "p", "q", "T", "m")
	missing(t, diffs, "btcusdt@depth@100ms", "E", "U", "u", "b", "a")
	missing(t, top, "btcusdt@depth20@100ms", "lastUpdateId", "bids", "asks")
	missing(t, quotes, "btcusdt@bookTicker", "u", "b", "B", "a", "A")
	missing(t, tickers, "!miniTicker@arr", "E", "s", "c", "o", "h", "l", "v", "q")
}

func TestNoAllocations(t *testing.T) {
	all := samples(t)
	none := func(stream string, read func(r *wire.Reader)) {
		t.Helper()
		var r wire.Reader
		text := []byte(all[stream])
		if n := testing.AllocsPerRun(100, func() {
			r.Reset(text)
			read(&r)
			if r.End() != nil {
				t.Error("an error")
			}
		}); n > 0 {
			t.Errorf("%s: %v allocations", stream, n)
		}
	}
	var trade market.Trade
	var diff market.Diff
	var book market.Book
	var quote market.Quote
	none("btcusdt@trade", func(r *wire.Reader) { readTrade(r, "BTCUSDT", &trade) })
	none("btcusdt@depth@100ms", func(r *wire.Reader) { readDiff(r, "BTCUSDT", &diff) })
	none("btcusdt@depth20@100ms", func(r *wire.Reader) { readTop(r, "BTCUSDT", &book) })
	none("btcusdt@bookTicker", func(r *wire.Reader) { readQuote(r, "BTCUSDT", &quote) })
}

// TestStreams: all types together, from the function that opens them to the
// callback, on a server that sends two events of each stream it is asked for.
// The numbers of the second ones are higher by 5, and the lists of tickers are
// the same one a little later, as another server of the exchange would send it.
func TestStreams(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		all := samples(t)
		next := strings.NewReplacer(
			`"t":7069052347`, `"t":7069052352`, `"t":582`, `"t":587`, `"U":105921599560,"u":105921599571`, `"U":105921599576,"u":105921599576`,
			`"lastUpdateId":105921599571`, `"lastUpdateId":105921599576`, `"u":105921599583`, `"u":105921599588`,
			`"E":1798027810018073`, `"E":1798027810318073`,
		)
		var mu sync.Mutex
		asked := map[string]int{}
		mixed := map[*fake.Conn]string{} // what a connection carries
		server := &fake.WebSocket{}
		server.Message = func(c *fake.Conn, msg []byte) {
			var q struct {
				ID     int64    `json:"id"`
				Method string   `json:"method"`
				Params []string `json:"params"`
			}
			if err := json.Unmarshal(msg, &q); err != nil {
				t.Error(err)
			}
			c.Send(fmt.Sprintf(`{"result":null,"id":%d}`, q.ID))
			if q.Method != "SUBSCRIBE" {
				return
			}
			mu.Lock()
			defer mu.Unlock()
			for _, name := range q.Params {
				asked[name]++
				_, kind, _ := strings.Cut(name, "@")
				if mixed[c] != "" && mixed[c] != kind {
					t.Errorf("%s and %s on one connection", mixed[c], kind)
				}
				mixed[c] = kind
				if all[name] == "" {
					t.Errorf("a stream %q", name)
				}
				for _, event := range []string{all[name], next.Replace(all[name])} {
					c.Send(fmt.Sprintf(`{"stream":%q,"data":%s}`, name, event))
				}
			}
		}

		var records bytes.Buffer // the handler has a lock
		log := slog.New(slog.NewTextHandler(&records, nil))
		set, err := limiter.Open(pool.Config{Log: log})
		if err != nil {
			t.Fatal(err)
		}
		c := conductor.New(log)
		defer c.Close()
		cfg := Config{Set: set, Member: c.Join("spot"), Log: log, Options: []wscl.Option{wscl.NetDialer(server.Dial)}, url: "ws://exchange"}
		var got []string
		add := func(what string, e any) {
			mu.Lock()
			defer mu.Unlock()
			got = append(got, fmt.Sprintf("%s %v", what, e))
		}
		var gaps []market.Gap
		lost := func(g market.Gap) { mu.Lock(); defer mu.Unlock(); gaps = append(gaps, g) }

		symbol := feed.Stream{Symbol: "BTCUSDT"}
		a := Trades(cfg, func(e *market.Trade) { add("trade", e.ID) }, lost)
		a.Add(symbol)
		b := BlockTrades(cfg, func(e *market.Trade) { add("block", e.ID) }, lost)
		b.Add(feed.Stream{Symbol: "BNBBTC"})
		d := Diffs(cfg, func(e *market.Diff) { add("diff", e.Last) }, lost)
		d.Add(symbol)
		e := Top(cfg, func(e *market.Book) { add("top", e.Last) })
		e.Add(symbol)
		q := Quotes(cfg, func(e *market.Quote) { add("quote", e.ID) })
		q.Add(symbol)
		k := Tickers(cfg, func(e *market.Tickers) { add("tickers", len(e.List)) })
		time.Sleep(10 * time.Minute)
		for _, stop := range []func(){a.Close, b.Close, d.Close, e.Close, q.Close, k.Close} {
			stop()
		}
		slices.Sort(got)
		if want := []string{
			"block 582", "block 587", "diff 105921599571", "diff 105921599576", "quote 105921599583", "quote 105921599588",
			"tickers 2", "top 105921599571", "top 105921599576", "trade 7069052347", "trade 7069052352",
		}; !slices.Equal(got, want) {
			t.Errorf("%q", got)
		}
		slices.SortFunc(gaps, func(a, b market.Gap) int { return cmp.Compare(a.After, b.After) })
		if want := []market.Gap{
			{Symbol: "BNBBTC", After: -1}, {Symbol: "BNBBTC", After: 582, Next: 587},
			{Symbol: "BTCUSDT", After: 7069052347, Next: 7069052352}, {Symbol: "BTCUSDT", After: 105921599571, Next: 105921599576},
		}; !slices.Equal(gaps, want) {
			t.Errorf("gaps %v, want %v", gaps, want)
		}
		if n := strings.Count(records.String(), `msg="data gap"`); n != 3 { // not of the prices
			t.Errorf("%d gaps in the log: %s", n, records.String())
		}
		if len(asked) != 6 || len(server.Conns()) != 12 {
			t.Errorf("asked for %v on %d connections", asked, len(server.Conns()))
		}
		for name, n := range asked {
			if n != 2 {
				t.Errorf("%s in %d copies", name, n)
			}
		}
	})
}
