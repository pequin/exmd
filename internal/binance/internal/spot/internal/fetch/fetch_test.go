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

package fetch

import (
	"testing"

	"github.com/pequin/dnum"

	"github.com/pequin/exmd/internal/binance/internal/feed/feedtest"
	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/binance/internal/rest/resttest"
	"github.com/pequin/exmd/internal/binance/internal/spot/internal/limiter"
	"github.com/pequin/exmd/internal/market"
)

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

		orders := []string{"LIMIT", "LIMIT_MAKER", "MARKET", "STOP_LOSS", "STOP_LOSS_LIMIT", "TAKE_PROFIT", "TAKE_PROFIT_LIMIT"}
		symbol := func(base, quote, price, size string) Symbol {
			return Symbol{
				Symbol: base + quote, Status: "TRADING", Base: base, Quote: quote, BasePrecision: 8, QuotePrecision: 8, QuoteAssetPrecision: 8, BaseCommissionPrecision: 8, QuoteCommissionPrecision: 8,
				PriceStep: num(price), SizeStep: num(size), Orders: orders,
			}
		}
		for _, r := range []resttest.Case{
			{
				Name: "exchangeInfo", Do: func() (any, error) { return resttest.Do(c.Symbols(ctx)) },
				URI: "/api/v3/exchangeInfo?symbolStatus=TRADING&showPermissionSets=false", Call: "data-api/exchangeInfo",
				Want: []Symbol{symbol("ETH", "BTC", "0.00001", "0.001"), symbol("BTC", "USDT", "0.01", "0.00001")},
				Ignored: "rateLimits timezone serverTime exchangeFilters icebergAllowed ocoAllowed otoAllowed opoAllowed quoteOrderQtyMarketAllowed allowTrailingStop cancelReplaceAllowed amendAllowed " +
					"pegInstructionsAllowed marketQuoteNotionalLimitAllowed limitQuoteNotionalLimitAllowed isSpotTradingAllowed isMarginTradingAllowed permissions defaultSelfTradePreventionMode " +
					"allowedSelfTradePreventionModes minPrice maxPrice minQty maxQty minNotional maxNotional applyMinToMarket applyMaxToMarket avgPriceMins maxNumOrders " +
					"minTrailingAboveDelta maxTrailingAboveDelta minTrailingBelowDelta maxTrailingBelowDelta bidMultiplierUp bidMultiplierDown askMultiplierUp askMultiplierDown " +
					"maxNumOrderLists maxNumAlgoOrders maxNumOrderAmends permissionSets",
			},
			{
				Name: "depth", Do: func() (any, error) { return resttest.Do(c.Book(ctx, "BTCUSDT", 5)) }, URI: "/api/v3/depth?symbol=BTCUSDT&limit=5", Call: "data-api/depth/5",
				Want: &market.Book{
					Symbol: "BTCUSDT", Last: 105947585096,
					Bids: feedtest.Levels(t, "46960.87", "1.62444", "46960.86", "0.01094", "46960.57", "0.00022", "46960.52", "0.00024", "46960.51", "0.20817"),
					Asks: feedtest.Levels(t, "46960.88", "1.42933", "46960.89", "0.00077", "46960.98", "0.00011", "46961", "0.0538", "46961.45", "0.00022"),
				},
			},
			{
				Name: "trades", Do: func() (any, error) { return resttest.Do(c.Trades(ctx, "BTCUSDT", 2)) }, URI: "/api/v3/trades?symbol=BTCUSDT&limit=2", Call: "data-api/trades",
				Want: []market.Trade{
					{Symbol: "BTCUSDT", ID: 7070916461, Price: num("46870.07"), Size: num("0.00011"), Taker: market.Buy, Time: 1798061016415693_000},
					{Symbol: "BTCUSDT", ID: 7070926427, Price: num("46913.49"), Size: num("0.00011"), Taker: market.Sell, Time: 1798061312745771_000},
				},
				Ignored: "quoteQty isBestMatch",
			},
			{
				Name: "ticker/24hr", Do: func() (any, error) { return resttest.Do(c.Tickers(ctx)) }, URI: "/api/v3/ticker/24hr?type=MINI&symbolStatus=TRADING", Call: "data-api/ticker/24hr/all",
				Want: []market.Ticker{
					{Symbol: "ETHBTC", Last: num("0.03228"), Open: num("0.03221"), High: num("0.0324"), Low: num("0.03197"), Volume: num("10435.339"), QuoteVolume: num("335.85485847"), Event: 1798061016963325_000, Trade: 537718604},
					{Symbol: "LTCBTC", Last: num("0.000897"), Open: num("0.000913"), High: num("0.000916"), Low: num("0.000876"), Volume: num("17424.14"), QuoteVolume: num("15.60961628"), Event: 1798061016624732_000, Trade: 107495681},
				},
				Ignored: "openTime firstId count",
			},
		} {
			x.Check(t, r)
		}

		x.Asked()
		if _, err := c.Trades(ctx, "ETHBTC", 1000); err != nil {
			t.Error(err)
		}
		if asked := x.Asked(); len(asked) != 1 || asked[0].Header.Get("X-Mbx-Time-Unit") != "MICROSECOND" {
			t.Errorf("asked for %v", asked)
		}
		for name, do := range map[string]func() (any, error){
			"no symbol":         func() (any, error) { return resttest.Do(c.Book(ctx, "", 5)) },
			"no symbol, trades": func() (any, error) { return resttest.Do(c.Trades(ctx, "", 5)) },
			"0 levels":          func() (any, error) { return resttest.Do(c.Book(ctx, "BTCUSDT", 0)) },
			"7501 levels":       func() (any, error) { return resttest.Do(c.Book(ctx, "BTCUSDT", 7501)) },
			"1001 trades":       func() (any, error) { return resttest.Do(c.Trades(ctx, "BTCUSDT", 1001)) },
		} {
			x.Wrong(t, name, do)
		}
	})
}
