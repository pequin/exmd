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

package query

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/pequin/dnum"

	"github.com/pequin/exmd/internal/binance/internal/feed/feedtest"
	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/binance/internal/rest/resttest"
	"github.com/pequin/exmd/internal/binance/internal/spot/internal/limiter"
	"github.com/pequin/exmd/internal/binance/internal/wsapi/wsapitest"
	"github.com/pequin/exmd/internal/market"
	"github.com/pequin/exmd/internal/stamp"
)

func TestRequests(t *testing.T) {
	wsapitest.Run(t, "testdata/replies.jsonl", func(t *testing.T, x *wsapitest.Exchange) {
		set, err := limiter.Open(pool.Config{Log: x.Log()})
		if err != nil {
			t.Fatal(err)
		}
		c := Open(Config{Set: set, Log: x.Log(), Options: x.Options(), URL: wsapitest.URL + "/ws?timeUnit=MICROSECOND"})
		defer c.Close()
		num := func(s string) dnum.Decimal { return feedtest.Num(t, s) }
		ctx := t.Context()
		if _, err := c.Tickers(ctx); err != pool.ErrClosed {
			t.Errorf("before the limits: %v", err)
		}

		symbol := func(base, quote, price, size string) Symbol {
			return Symbol{
				Symbol: base + quote, Status: "TRADING", Base: base, Quote: quote, BasePrecision: 8, QuotePrecision: 8, QuoteAssetPrecision: 8, BaseCommissionPrecision: 8, QuoteCommissionPrecision: 8,
				PriceStep: num(price), SizeStep: num(size), Orders: []string{"LIMIT", "LIMIT_MAKER", "MARKET", "STOP_LOSS", "STOP_LOSS_LIMIT", "TAKE_PROFIT", "TAKE_PROFIT_LIMIT"},
			}
		}
		block := func(id int64, price, size string, at int64) market.Trade {
			return market.Trade{Symbol: "BTCUSDT", ID: id, Price: num(price), Size: num(size), Taker: market.Sell, Kind: market.Block, Time: stampOf(at)}
		}
		// Symbols first: it opens the pool, though REST has not been heard.
		for _, r := range []wsapitest.Case{
			{
				Do: func() (any, error) { return resttest.Do(c.Symbols(ctx)) }, Asks: `exchangeInfo {"showPermissionSets":false,"symbolStatus":"TRADING"}`, Call: "ws-api/exchangeInfo",
				Want: []Symbol{symbol("ETH", "BTC", "0.00001", "0.001"), symbol("BTC", "USDT", "0.01", "0.00001")},
			},
			{
				Do: func() (any, error) { return resttest.Do(c.Book(ctx, "BTCUSDT", 7500)) }, Asks: `depth {"limit":7500,"symbol":"BTCUSDT"}`, Call: "ws-api/depth/7500",
				Want: &market.Book{
					Symbol: "BTCUSDT", Last: 105958197833,
					Bids: feedtest.Levels(t, "47131.66", "1.09225", "47131.65", "0.00078", "47131.12", "0.00021", "47131.11", "0.00042", "47130.98", "0.00011"),
					Asks: feedtest.Levels(t, "47131.67", "7.45035", "47131.68", "0.00011", "47131.82", "0.00024", "47131.83", "0.9263", "47131.84", "2.4387"),
				},
			},
			{
				Do: func() (any, error) { return resttest.Do(c.Trades(ctx, "BTCUSDT", 2)) }, Asks: `trades.recent {"limit":2,"symbol":"BTCUSDT"}`, Call: "ws-api/trades.recent",
				Want: []market.Trade{
					{Symbol: "BTCUSDT", ID: 7071715917, Price: num("47131.67"), Size: num("0.2"), Taker: market.Buy, Time: stampOf(1798082135651887)},
					{Symbol: "BTCUSDT", ID: 7071715918, Price: num("47131.67"), Size: num("0.24055"), Taker: market.Buy, Time: stampOf(1798082135651887)},
				},
			},
			{
				Do: func() (any, error) { return resttest.Do(c.Tickers(ctx)) }, Asks: `ticker.24hr {"symbolStatus":"TRADING","type":"MINI"}`, Call: "ws-api/ticker.24hr/all",
				Want: []market.Ticker{
					{Symbol: "ETHBTC", Last: num("0.03249"), Open: num("0.03223"), High: num("0.03255"), Low: num("0.03204"), Volume: num("6561.285"), QuoteVolume: num("211.51040283"), Event: stampOf(1798082135976925), Trade: 537724877},
					{Symbol: "LTCBTC", Last: num("0.000893"), Open: num("0.000885"), High: num("0.000916"), Low: num("0.000876"), Volume: num("18219.77"), QuoteVolume: num("16.34940064"), Event: stampOf(1798082134954005), Trade: 107496080},
				},
			},
			{
				Do: func() (any, error) { return resttest.Do(c.History(ctx, "BTCUSDT", 0, 2)) }, Asks: `trades.historical {"fromId":0,"limit":2,"symbol":"BTCUSDT"}`, Call: "ws-api/trades.historical",
				Want: []market.Trade{
					{Symbol: "BTCUSDT", ID: 4328322556, Price: num("93961.45"), Size: num("0.00031"), Taker: market.Buy, Time: stampOf(1735009200268431)},
					{Symbol: "BTCUSDT", ID: 4328322557, Price: num("93961.45"), Size: num("0.0001"), Taker: market.Buy, Time: stampOf(1735009200268431)},
				},
			},
			{
				Do: func() (any, error) { return resttest.Do(c.BlockTrades(ctx, "BTCUSDT", 0, 1000)) }, Asks: `blockTrades.historical {"fromId":0,"limit":1000,"symbol":"BTCUSDT"}`, Call: "ws-api/blockTrades.historical",
				Want: []market.Trade{
					block(0, "63706.01", "0.000001", 1780558354006414), block(1, "62284.35", "0.0000001", 1780573138447953),
					block(2, "62847.99", "0.0000001", 1780974802794179), block(3, "63928.95", "0.00001", 1784533382646289),
				},
			},
		} {
			x.Check(t, r)
		}
		if paths := x.Paths(); !slices.Equal(paths, []string{"/ws?timeUnit=MICROSECOND"}) {
			t.Errorf("connected to %v", paths)
		}
		for name, do := range map[string]func() (any, error){
			"no symbol":          func() (any, error) { return resttest.Do(c.Book(ctx, "", 5)) },
			"no symbol, trades":  func() (any, error) { return resttest.Do(c.Trades(ctx, "", 5)) },
			"no symbol, history": func() (any, error) { return resttest.Do(c.History(ctx, "", 1, 5)) },
			"0 levels":           func() (any, error) { return resttest.Do(c.Book(ctx, "BTCUSDT", 0)) },
			"7501 levels":        func() (any, error) { return resttest.Do(c.Book(ctx, "BTCUSDT", 7501)) },
			"1001 trades":        func() (any, error) { return resttest.Do(c.Trades(ctx, "BTCUSDT", 1001)) },
			"1001 of history":    func() (any, error) { return resttest.Do(c.History(ctx, "BTCUSDT", 1, 1001)) },
			"from -1":            func() (any, error) { return resttest.Do(c.BlockTrades(ctx, "BTCUSDT", -1, 5)) },
		} {
			x.Wrong(t, name, do)
		}
	})
}

// TestLarge: the replies of megabytes have more time.
func TestLarge(t *testing.T) {
	wsapitest.Run(t, "testdata/replies.jsonl", func(t *testing.T, x *wsapitest.Exchange) {
		x.Delay = 10 * time.Second
		set, err := limiter.Open(pool.Config{Log: x.Log()})
		if err != nil {
			t.Fatal(err)
		}
		c := Open(Config{Set: set, Log: x.Log(), Options: x.Options(), URL: wsapitest.URL})
		defer c.Close()
		if _, err := c.Symbols(t.Context()); err != nil {
			t.Error(err)
		}
		if _, err := c.Tickers(t.Context()); err != nil {
			t.Error(err)
		}
	})
}

// stampOf is a time in microseconds.
func stampOf(us int64) stamp.Time { return stamp.Time(us * 1000) }

// TestAddress: without the parameter the times would be in milliseconds, and
// read as microseconds.
func TestAddress(t *testing.T) {
	if !strings.HasSuffix(address, "?timeUnit=MICROSECOND") {
		t.Error(address)
	}
}
