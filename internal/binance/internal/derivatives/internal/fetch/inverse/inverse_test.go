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
		if _, err := c.OpenInterest(ctx, "BTCUSD_PERP"); err != pool.ErrClosed {
			t.Errorf("before the limits: %v", err)
		}

		from := ms(1798060200000)
		orders := []string{"LIMIT", "MARKET", "STOP", "STOP_MARKET", "TAKE_PROFIT", "TAKE_PROFIT_MARKET", "TRAILING_STOP_MARKET"}
		ratio := func(kind market.RatioKind, n ...string) []market.Ratio {
			return []market.Ratio{
				{Symbol: "BTCUSD", Kind: kind, Long: num(n[0]), Short: num(n[1]), Time: ms(1798059900000)},
				{Symbol: "BTCUSD", Kind: kind, Long: num(n[2]), Short: num(n[3]), Time: from},
			}
		}
		part := func(exchange, symbol, weight string) market.Part {
			return market.Part{Exchange: exchange, Symbol: symbol, Weight: num(weight)}
		}
		for _, r := range []resttest.Case{
			{
				Name: "exchangeInfo", Do: func() (any, error) { return resttest.Do(c.Symbols(ctx)) }, URI: "/dapi/v1/exchangeInfo", Call: "dapi/exchangeInfo",
				Want: []Symbol{
					{
						Symbol: "BTCUSD_PERP", Pair: "BTCUSD", Contract: "PERPETUAL", Underlying: "COIN", Tags: []string{"PoW"}, Base: "BTC", Quote: "USD", Margin: "BTC",
						BasePrecision: 8, QuotePrecision: 8, PricePrecision: 1, PriceStep: num("0.1"), SizeStep: num("1"), Worth: num("100"),
						Onboard: ms(1597042800000), Delivery: ms(4133404800000), Orders: orders,
					},
					{
						Symbol: "BTCUSD_270326", Pair: "BTCUSD", Contract: "NEXT_QUARTER", Underlying: "COIN", Base: "BTC", Quote: "USD", Margin: "BTC",
						BasePrecision: 8, QuotePrecision: 8, PricePrecision: 1, PriceStep: num("0.1"), SizeStep: num("1"), Worth: num("100"),
						Onboard: ms(1790323200000), Delivery: ms(1806048000000), Orders: orders,
					},
				},
				Ignored: "rateLimits timezone serverTime exchangeFilters maintMarginPercent requiredMarginPercent triggerProtect liquidationFee marketTakeBound maxMoveOrderLimit equalQtyPrecision " +
					"maxPrice minPrice minQty maxQty multiplierDown multiplierUp multiplierDecimal timeInForce permissionSets",
			},
			{
				Name: "depth", Do: func() (any, error) { return resttest.Do(c.Book(ctx, "BTCUSD_PERP", 5)) }, URI: "/dapi/v1/depth?symbol=BTCUSD_PERP&limit=5", Call: "dapi/depth/5",
				Want: &market.Book{
					Symbol: "BTCUSD_PERP", Last: 12530530347891, Event: ms(1798060668708), Time: ms(1798060668700),
					Bids: feedtest.Levels(t, "46884.7", "4475", "46884.5", "134", "46884.4", "300", "46883.2", "104", "46882.6", "14"),
					Asks: feedtest.Levels(t, "46884.8", "417", "46884.9", "80", "46885.0", "41", "46886.0", "2", "46886.1", "3"),
				},
				Ignored: "symbol pair",
			},
			{
				Name: "trades", Do: func() (any, error) { return resttest.Do(c.Trades(ctx, "BTCUSD_PERP", 2)) }, URI: "/dapi/v1/trades?symbol=BTCUSD_PERP&limit=2", Call: "dapi/trades/2",
				Want: []market.Trade{
					{Symbol: "BTCUSD_PERP", ID: 1175999868, Price: num("46880.2"), Size: num("10"), Taker: market.Buy, Time: ms(1798060257807)},
					{Symbol: "BTCUSD_PERP", ID: 1175999869, Price: num("46880.2"), Size: num("2"), Taker: market.Buy, Time: ms(1798060257807)},
				},
				Ignored: "baseQty",
			},
			{
				Name: "aggTrades", Do: func() (any, error) { return resttest.Do(c.AggTrades(ctx, "BTCUSD_PERP", 0, 2)) }, URI: "/dapi/v1/aggTrades?symbol=BTCUSD_PERP&limit=2", Call: "dapi/aggTrades",
				Want: []market.AggTrade{
					{Symbol: "BTCUSD_PERP", ID: 509556325, First: 1176000866, Last: 1176000866, Price: num("46883.3"), Size: num("4"), Shown: num("4"), Taker: market.Buy, Time: ms(1798060662638)},
					{Symbol: "BTCUSD_PERP", ID: 509556326, First: 1176000867, Last: 1176000867, Price: num("46884.7"), Size: num("2"), Shown: num("2"), Taker: market.Sell, Time: ms(1798060668346)},
				},
			},
			{
				Name: "ticker/24hr", Do: func() (any, error) { return resttest.Do(c.Tickers(ctx)) }, URI: "/dapi/v1/ticker/24hr", Call: "dapi/ticker/24hr/all",
				Want: []market.Ticker{
					{Symbol: "BNBUSD_270326", Last: num("456.12"), Open: num("459.84"), High: num("473.12"), Low: num("447.85"), Volume: num("10005"), QuoteVolume: num("218.344"), Event: ms(1798060240313), Trade: 141105},
					{Symbol: "XRPUSD_270326", Last: num("0.775"), Open: num("0.7839"), High: num("0.8017"), Low: num("0.7583"), Volume: num("1989"), QuoteVolume: num("25649.0242"), Event: ms(1798060256046), Trade: 88634},
				},
				Ignored: "count firstId lastQty openTime pair priceChange priceChangePercent weightedAvgPrice",
			},
			{
				Name: "openInterest", Do: func() (any, error) { return resttest.Do(c.OpenInterest(ctx, "BTCUSD_PERP")) }, URI: "/dapi/v1/openInterest?symbol=BTCUSD_PERP", Call: "dapi/openInterest",
				Want: market.OpenInterest{Symbol: "BTCUSD_PERP", Size: num("7351421"), Time: ms(1798060662638)}, Ignored: "pair contractType",
			},
			{
				Name: "futures/data/openInterestHist", Do: func() (any, error) { return resttest.Do(c.OpenInterests(ctx, "BTCUSD", "PERPETUAL", from, 2)) },
				URI: "/futures/data/openInterestHist?pair=BTCUSD&contractType=PERPETUAL&period=5m&startTime=1798060200000&endTime=1798060799999&limit=2", Call: "dapi/futures/data/openInterestHist",
				Want: []market.OpenInterest{{Symbol: "BTCUSD", Size: num("7607363"), Time: from}, {Symbol: "BTCUSD", Size: num("7611938"), Time: ms(1798060500000)}}, Ignored: "contractType sumOpenInterestValue",
			},
			{
				Name: "futures/data/globalLongShortAccountRatio", Do: func() (any, error) { return resttest.Do(c.Ratios(ctx, market.Accounts, "BTCUSD", 0, 2)) },
				URI: "/futures/data/globalLongShortAccountRatio?pair=BTCUSD&period=5m&limit=2", Call: "dapi/futures/data/globalLongShortAccountRatio",
				Want: ratio(market.Accounts, "0.2081", "0.7886", "0.2080", "0.7887"), Ignored: "longShortRatio",
			},
			{
				Name: "futures/data/topLongShortAccountRatio", Do: func() (any, error) { return resttest.Do(c.Ratios(ctx, market.TopAccounts, "BTCUSD", 0, 2)) },
				URI: "/futures/data/topLongShortAccountRatio?pair=BTCUSD&period=5m&limit=2", Call: "dapi/futures/data/topLongShortAccountRatio",
				Want: ratio(market.TopAccounts, "0.7940", "0.1940", "0.7938", "0.1942"), Ignored: "longShortRatio",
			},
			{
				Name: "futures/data/topLongShortPositionRatio", Do: func() (any, error) { return resttest.Do(c.Ratios(ctx, market.TopPositions, "BTCUSD", 0, 2)) },
				URI: "/futures/data/topLongShortPositionRatio?pair=BTCUSD&period=5m&limit=2", Call: "dapi/futures/data/topLongShortPositionRatio",
				Want: ratio(market.TopPositions, "0.5994", "0.4006", "0.5995", "0.4005"), Ignored: "longShortRatio",
			},
			{
				Name: "fundingRate", Do: func() (any, error) { return resttest.Do(c.Fundings(ctx, "BTCUSD_PERP", 0, 2)) }, URI: "/dapi/v1/fundingRate?symbol=BTCUSD_PERP&limit=2", Call: "dapi/fundingRate",
				Want: []market.Funding{
					{Symbol: "BTCUSD_PERP", Rate: num("0.0000882"), Mark: num("47361.9"), Type: "Regular", Time: ms(1798012800000)},
					{Symbol: "BTCUSD_PERP", Rate: num("0.00006318"), Mark: num("46600.25484657"), Type: "Regular", Time: ms(1798041600001)},
				},
			},
			{
				Name: "constituents", Do: func() (any, error) { return resttest.Do(c.Index(ctx, "BTCUSD")) }, URI: "/dapi/v1/constituents?symbol=BTCUSD", Call: "dapi/constituents",
				Want: &market.Index{Symbol: "BTCUSD", Event: ms(1798060661150), Parts: []market.Part{
					part("binance_cross", "BTCUSDT*uindex(USDTUSD)", "0.33333333"), part("okex", "BTC-USDT*uindex(USDTUSD)", "0.16666667"), part("coinbase", "BTC-USD", "0.33333333"), part("bitstamp", "btcusd", "0.16666667"),
				}},
				Ignored: "price",
			},
			{
				Name: "futures/data/delivery-price", Do: func() (any, error) { return resttest.Do(c.Deliveries(ctx, "BTCUSD")) }, URI: "/futures/data/delivery-price?pair=BTCUSD", Call: "dapi/futures/data/delivery-price",
				Want: []market.Delivery{{Pair: "BTCUSD", Price: num("60510.3"), Time: ms(1782432000000)}, {Pair: "BTCUSD", Price: num("68597.7"), Time: ms(1774569600000)}},
			},
		} {
			x.Check(t, r)
		}
		for name, do := range map[string]func() (any, error){
			"no pair, interests": func() (any, error) { return resttest.Do(c.OpenInterests(ctx, "", "PERPETUAL", 0, 5)) },
			"no contract":        func() (any, error) { return resttest.Do(c.OpenInterests(ctx, "BTCUSD", "", 0, 5)) },
			"no pair, ratios":    func() (any, error) { return resttest.Do(c.Ratios(ctx, market.Accounts, "", 0, 5)) },
			"no symbol":          func() (any, error) { return resttest.Do(c.Fundings(ctx, "", 0, 5)) },
		} {
			x.Wrong(t, name, do)
		}
	})
}
