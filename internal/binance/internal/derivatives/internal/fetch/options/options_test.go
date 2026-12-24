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
	"testing"

	"github.com/pequin/dnum"

	"github.com/pequin/exmd/internal/binance/internal/derivatives/internal/limiter"
	"github.com/pequin/exmd/internal/binance/internal/feed/feedtest"
	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/binance/internal/rest/resttest"
	"github.com/pequin/exmd/internal/market"
	"github.com/pequin/exmd/internal/stamp"
)

func ms(n int64) stamp.Time { return stamp.Time(n * 1_000_000) }

func TestRequests(t *testing.T) {
	resttest.Run(t, "testdata/replies.jsonl", func(t *testing.T, x *resttest.Exchange) {
		set, err := limiter.Open(pool.Config{Log: x.Log()})
		if err != nil {
			t.Fatal(err)
		}
		c := Open(Config{Set: set, Log: x.Log(), Options: x.Options(), URL: resttest.URL})
		defer c.Close()
		num := func(s string) dnum.Decimal { return feedtest.Num(t, s) }
		ctx := t.Context()
		if _, err := c.Tickers(ctx); err != pool.ErrClosed {
			t.Errorf("before the limits: %v", err)
		}

		const option = "BTC-270101-45000-C"
		for _, r := range []resttest.Case{
			{
				Name: "exchangeInfo", Do: func() (any, error) { return resttest.Do(c.Symbols(ctx)) }, URI: "/eapi/v1/exchangeInfo", Call: "eapi/exchangeInfo",
				Want: []Symbol{ // and one that is not traded any more
					{
						Symbol: "BTC-261225-85000-C", Underlying: "BTCUSDT", Quote: "USDT", Contract: "CRYPTO_OPTIONS", Type: "CRYPTO", Call: true,
						Strike: num("85000"), Unit: num("1"), Expiry: ms(1798185600000), PriceStep: num("5"), SizeStep: num("0.01"),
					},
					{
						Symbol: "XRP-261225-0.8-P", Underlying: "XRPUSDT", Quote: "USDT", Contract: "CRYPTO_OPTIONS", Type: "CRYPTO",
						Strike: num("0.8"), Unit: num("100"), Expiry: ms(1798185600000), PriceStep: num("0.01"), SizeStep: num("0.01"),
					},
					{
						Symbol: "BTC-261230-50000-C", Underlying: "BTCUSDT", Quote: "USDT", Contract: "CRYPTO_OPTIONS", Type: "CRYPTO", Pending: true, Call: true,
						Strike: num("50000"), Unit: num("1"), Expiry: ms(1798617600000), PriceStep: num("5"), SizeStep: num("0.01"),
					},
				},
				Ignored: "rateLimits timezone serverTime optionContracts baseAsset settleAsset nakedSell optionAssets name minPrice maxPrice minQty maxQty " +
					"liquidationFeeRate initialMargin maintenanceMargin minInitialMargin minMaintenanceMargin priceScale quantityScale",
				Data: "quoteAsset underlying", // the first ones are in optionContracts
			},
			{
				Name: "depth", Do: func() (any, error) { return resttest.Do(c.Book(ctx, option, 10)) }, URI: "/eapi/v1/depth?symbol=BTC-270101-45000-C&limit=10", Call: "eapi/depth/10",
				Want: &market.Book{
					Symbol: option, Last: 57944701342, Time: ms(1798067217152),
					Bids: feedtest.Levels(t, "2855", "4.3", "2730", "43.03", "630", "0.27"), Asks: feedtest.Levels(t, "2890", "0.3", "2895", "0.1", "2980", "42.91"),
				},
			},
			{
				Name: "trades", Do: func() (any, error) { return resttest.Do(c.Trades(ctx, option, 100)) }, URI: "/eapi/v1/trades?symbol=BTC-270101-45000-C&limit=100", Call: "eapi/trades",
				Want: []market.Trade{
					{Symbol: option, ID: 798, Price: num("4390"), Size: num("0.05"), Taker: market.Buy, Time: ms(1797979857021)},
					{Symbol: option, ID: 799, Price: num("4200"), Size: num("0.02"), Taker: market.Sell, Time: ms(1797979902152)},
				},
				Ignored: "id symbol quoteQty",
			},
			{
				Name: "blockTrades", Do: func() (any, error) { return resttest.Do(c.BlockTrades(ctx, 500)) }, URI: "/eapi/v1/blockTrades?limit=500", Call: "eapi/blockTrades",
				Want: []market.Trade{
					{Symbol: "BTC-270101-45000-P", ID: 448, Price: num("2060"), Size: num("0.1"), Taker: market.Buy, Kind: market.Block, Time: ms(1797924903179)},
					{Symbol: "BTC-270101-45000-C", ID: 692, Price: num("2060"), Size: num("0.1"), Taker: market.Buy, Kind: market.Block, Time: ms(1797924903179)},
				},
				Ignored: "id quoteQty",
			},
			{
				Name: "ticker", Do: func() (any, error) { return resttest.Do(c.Tickers(ctx)) }, URI: "/eapi/v1/ticker", Call: "eapi/ticker/all",
				Want: []market.Ticker{
					{Symbol: "BTC-261225-85000-C", Last: num("10"), Open: num("5"), High: num("10"), Low: num("5"), Volume: num("0.41"), QuoteVolume: num("2.55"), Event: ms(1797603601670)},
					{Symbol: "BTC-261225-100000-P"},
				},
				Ignored: "priceChange priceChangePercent lastQty bidPrice askPrice openTime firstTradeId tradeCount strikePrice exercisePrice",
				Data:    "closeTime", // an option that has never traded does not have it
			},
			{
				Name: "exerciseHistory", Do: func() (any, error) { return resttest.Do(c.Exercises(ctx, 2000)) }, URI: "/eapi/v1/exerciseHistory?limit=2000", Call: "eapi/exerciseHistory",
				Want: []market.Exercise{
					{Symbol: "XAU-261223-3570-P", Strike: num("3570"), Settle: num("3627.98"), Time: ms(1798063200000)},
					{Symbol: "XAU-261223-3590-C", Strike: num("3590"), Settle: num("3627.98"), Exercised: true, Time: ms(1798063200000)},
				},
			},
		} {
			x.Check(t, r)
		}
		for name, do := range map[string]func() (any, error){
			"no symbol, book":    func() (any, error) { return resttest.Do(c.Book(ctx, "", 50)) },
			"levels":             func() (any, error) { return resttest.Do(c.Book(ctx, option, 500)) }, // refused, for a weight of 10
			"no symbol, trades":  func() (any, error) { return resttest.Do(c.Trades(ctx, "", 5)) },
			"too many trades":    func() (any, error) { return resttest.Do(c.Trades(ctx, option, 101)) },
			"no trades":          func() (any, error) { return resttest.Do(c.Trades(ctx, option, 0)) },
			"too many blocks":    func() (any, error) { return resttest.Do(c.BlockTrades(ctx, 501)) },
			"too many exercises": func() (any, error) { return resttest.Do(c.Exercises(ctx, 2001)) },
		} {
			x.Wrong(t, name, do)
		}
	})
}

func TestAddress(t *testing.T) {
	if address != "https://eapi.binance.com" {
		t.Error(address)
	}
}
