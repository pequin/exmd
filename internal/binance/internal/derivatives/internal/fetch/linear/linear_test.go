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
	"testing"
	"time"

	"github.com/pequin/dnum"

	"github.com/pequin/exmd/internal/binance/internal/derivatives/internal/limiter"
	"github.com/pequin/exmd/internal/binance/internal/feed/feedtest"
	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/binance/internal/rest/resttest"
	"github.com/pequin/exmd/internal/market"
	"github.com/pequin/exmd/internal/stamp"
)

func ms(n int64) stamp.Time { return stamp.Time(n * 1_000_000) }

func run(t *testing.T, f func(t *testing.T, x *resttest.Exchange, c *Client, num func(string) dnum.Decimal)) {
	resttest.Run(t, "testdata/replies.jsonl", func(t *testing.T, x *resttest.Exchange) {
		set, err := limiter.Open(pool.Config{Log: x.Log()})
		if err != nil {
			t.Fatal(err)
		}
		c := Open(Config{Set: set, Log: x.Log(), Options: x.Options(), URL: resttest.URL})
		defer c.Close()
		f(t, x, c, func(s string) dnum.Decimal { return feedtest.Num(t, s) })
	})
}

func TestSymbols(t *testing.T) {
	run(t, func(t *testing.T, x *resttest.Exchange, c *Client, num func(string) dnum.Decimal) {
		ctx := t.Context()
		if _, err := c.Book(ctx, "BTCUSDT", 5); err != pool.ErrClosed {
			t.Errorf("before the limits: %v", err)
		}
		if _, err := c.FundingTerms(ctx); err != nil {
			t.Errorf("a pool whose limit is not told: %v", err)
		}
		orders := []string{"LIMIT", "MARKET", "STOP", "STOP_MARKET", "TAKE_PROFIT", "TAKE_PROFIT_MARKET", "TRAILING_STOP_MARKET"}
		x.Check(t, resttest.Case{
			Name: "exchangeInfo", Do: func() (any, error) { return resttest.Do(c.Symbols(ctx)) }, URI: "/fapi/v1/exchangeInfo", Call: "fapi/exchangeInfo",
			Want: []Symbol{ // one has been delisted, another is not traded yet
				{
					Symbol: "BTCUSDT", Pair: "BTCUSDT", Contract: "PERPETUAL", Underlying: "COIN", Tags: []string{"PoW", "Crypto"}, Base: "BTC", Quote: "USDT", Margin: "USDT",
					BasePrecision: 8, QuotePrecision: 8, PricePrecision: 2, SizePrecision: 3, PriceStep: num("0.1"), SizeStep: num("0.001"),
					Onboard: ms(1567965300000), Delivery: ms(4133404800000), Orders: orders,
				},
				{
					Symbol: "TSLAUSDT", Pair: "TSLAUSDT", Contract: "TRADIFI_PERPETUAL", Underlying: "EQUITY", Tags: []string{"TradFi"}, Base: "TSLA", Quote: "USDT", Margin: "USDT",
					BasePrecision: 8, QuotePrecision: 8, PricePrecision: 5, SizePrecision: 2, PriceStep: num("0.01"), SizeStep: num("0.01"),
					Onboard: ms(1769610600000), Delivery: ms(4133404800000), Orders: orders,
				},
				{
					Symbol: "BTCUSDT_270326", Pair: "BTCUSDT", Contract: "NEXT_QUARTER", Underlying: "COIN", Base: "BTC", Quote: "USDT", Margin: "USDT",
					BasePrecision: 8, QuotePrecision: 8, PricePrecision: 1, SizePrecision: 3, PriceStep: num("0.1"), SizeStep: num("0.001"),
					Onboard: ms(1790323200000), Delivery: ms(1806048000000), Orders: orders,
				},
			},
			Ignored: "rateLimits timezone serverTime futuresType exchangeFilters maintMarginPercent requiredMarginPercent triggerProtect liquidationFee marketTakeBound maxMoveOrderLimit " +
				"maxPrice minPrice minQty maxQty notional multiplierDown multiplierUp multiplierDecimal positionControlSide timeInForce permissionSets",
		})
		if _, err := c.Book(ctx, "BTCUSDT", 5); err != nil {
			t.Errorf("after the limits: %v", err)
		}
	})
}

func TestRequests(t *testing.T) {
	run(t, func(t *testing.T, x *resttest.Exchange, c *Client, num func(string) dnum.Decimal) {
		ctx := t.Context()
		if _, err := c.Symbols(ctx); err != nil {
			t.Fatal(err)
		}
		from := ms(1798060200000)
		ratio := func(kind market.RatioKind, first, second stamp.Time, n ...string) []market.Ratio {
			return []market.Ratio{
				{Symbol: "BTCUSDT", Kind: kind, Long: num(n[0]), Short: num(n[1]), Time: first},
				{Symbol: "BTCUSDT", Kind: kind, Long: num(n[2]), Short: num(n[3]), Time: second},
			}
		}
		part := func(exchange, symbol, weight string) market.Part {
			return market.Part{Exchange: exchange, Symbol: symbol, Weight: num(weight)}
		}
		for _, r := range []resttest.Case{
			{
				Name: "depth", Do: func() (any, error) { return resttest.Do(c.Book(ctx, "BTCUSDT", 5)) }, URI: "/fapi/v1/depth?symbol=BTCUSDT&limit=5", Call: "fapi/depth/5",
				Want: &market.Book{
					Symbol: "BTCUSDT", Last: 12530530238388, Event: ms(1798060667073), Time: ms(1798060667069),
					Bids: feedtest.Levels(t, "46942.60", "4.280", "46942.50", "0.039", "46942.40", "0.002", "46942.20", "0.002", "46942.10", "0.005"),
					Asks: feedtest.Levels(t, "46942.70", "1.176", "46942.80", "0.074", "46942.90", "0.344", "46943.10", "0.002", "46943.30", "0.002"),
				},
			},
			{
				Name: "rpiDepth", Do: func() (any, error) { return resttest.Do(c.RetailBook(ctx, "XPTUSDT")) }, URI: "/fapi/v1/rpiDepth?symbol=XPTUSDT&limit=1000", Call: "fapi/rpiDepth/1000",
				Want: &market.Book{
					Symbol: "XPTUSDT", Last: 12530530213350, Event: ms(1798060666912), Time: ms(1798060666902),
					Bids: feedtest.Levels(t, "1353", "0.005", "1352.97", "0.004"), Asks: feedtest.Levels(t, "1353.03", "5.593", "1353.05", "0.004"),
				},
			},
			{
				Name: "trades", Do: func() (any, error) { return resttest.Do(c.Trades(ctx, "XPTUSDT", 1000)) }, URI: "/fapi/v1/trades?symbol=XPTUSDT&limit=1000", Call: "fapi/trades/1000",
				Want: []market.Trade{
					{Symbol: "XPTUSDT", ID: 8576216194, Price: num("46924"), Size: num("0.002"), Taker: market.Buy, Time: ms(1798060622404)},
					{Symbol: "XPTUSDT", ID: 22977873, Price: num("1352.28"), Size: num("0.079"), Taker: market.Sell, Kind: market.Retail, Time: ms(1798059363335)},
				},
				Ignored: "quoteQty",
			},
			{
				Name: "aggTrades", Do: func() (any, error) { return resttest.Do(c.AggTrades(ctx, "XPTUSDT", 17739785, 2)) }, URI: "/fapi/v1/aggTrades?symbol=XPTUSDT&fromId=17739785&limit=2", Call: "fapi/aggTrades",
				Want: []market.AggTrade{
					{Symbol: "XPTUSDT", ID: 3648820002, First: 8576214360, Last: 8576214360, Price: num("46920.8"), Size: num("0.001"), Shown: num("0.001"), Taker: market.Sell, Time: ms(1798060570779)},
					{Symbol: "XPTUSDT", ID: 17739785, First: 22977341, Last: 22977341, Price: num("1351.45"), Size: num("0.032"), Taker: market.Sell, Time: ms(1798058569532)},
				},
			},
			{
				Name: "ticker/24hr", Do: func() (any, error) { return resttest.Do(c.Tickers(ctx)) }, URI: "/fapi/v1/ticker/24hr", Call: "fapi/ticker/24hr/all",
				Want: []market.Ticker{
					{Symbol: "CBRSUSDT", Last: num("130.7"), Open: num("128.02"), High: num("131.98"), Low: num("124.94"), Volume: num("286459.01"), QuoteVolume: num("36958041.7346"), Event: ms(1798060652537), Trade: 49444153},
					{Symbol: "SOXXUSDT", Last: num("143.44"), Open: num("141.07"), High: num("143.84"), Low: num("138.2"), Volume: num("36581.83"), QuoteVolume: num("5139475.2641"), Event: ms(1798060622682), Trade: 1344068},
				},
				Ignored: "count firstId lastQty openTime priceChange priceChangePercent weightedAvgPrice",
			},
			{
				Name: "openInterest", Do: func() (any, error) { return resttest.Do(c.OpenInterest(ctx, "BTCUSDT")) }, URI: "/fapi/v1/openInterest?symbol=BTCUSDT", Call: "fapi/openInterest",
				Want: market.OpenInterest{Symbol: "BTCUSDT", Size: num("115241.796"), Time: ms(1798060659572)},
			},
			{
				Name: "futures/data/openInterestHist", Do: func() (any, error) { return resttest.Do(c.OpenInterests(ctx, "BTCUSDT", from, 2)) },
				URI: "/futures/data/openInterestHist?symbol=BTCUSDT&period=5m&startTime=1798060200000&endTime=1798060799999&limit=2", Call: "fapi/futures/data/openInterestHist",
				Want: []market.OpenInterest{
					{Symbol: "BTCUSDT", Size: num("115756.417"), Time: from}, {Symbol: "BTCUSDT", Size: num("115254.432"), Time: ms(1798060500000)},
				},
				Ignored: "sumOpenInterestValue CMCCirculatingSupply",
			},
			{
				Name: "futures/data/globalLongShortAccountRatio", Do: func() (any, error) { return resttest.Do(c.Ratios(ctx, market.Accounts, "BTCUSDT", 0, 2)) },
				URI: "/futures/data/globalLongShortAccountRatio?symbol=BTCUSDT&period=5m&limit=2", Call: "fapi/futures/data/globalLongShortAccountRatio",
				Want: ratio(market.Accounts, from, ms(1798060500000), "0.7187", "0.2813", "0.7176", "0.2824"), Ignored: "longShortRatio",
			},
			{
				Name: "futures/data/topLongShortAccountRatio", Do: func() (any, error) { return resttest.Do(c.Ratios(ctx, market.TopAccounts, "BTCUSDT", from, 500)) },
				URI: "/futures/data/topLongShortAccountRatio?symbol=BTCUSDT&period=5m&startTime=1798060200000&endTime=1798210199999&limit=500", Call: "fapi/futures/data/topLongShortAccountRatio",
				Want: ratio(market.TopAccounts, from, ms(1798060500000), "0.7491", "0.2509", "0.7483", "0.2517"), Ignored: "longShortRatio",
			},
			{
				Name: "futures/data/topLongShortPositionRatio", Do: func() (any, error) { return resttest.Do(c.Ratios(ctx, market.TopPositions, "BTCUSDT", 0, 2)) },
				URI: "/futures/data/topLongShortPositionRatio?symbol=BTCUSDT&period=5m&limit=2", Call: "fapi/futures/data/topLongShortPositionRatio",
				Want: ratio(market.TopPositions, ms(1798059900000), from, "0.6978", "0.3022", "0.6954", "0.3046"), Ignored: "longShortRatio",
			},
			{
				Name: "fundingRate", Do: func() (any, error) { return resttest.Do(c.Fundings(ctx, "", ms(1798041600000), 1000)) }, URI: "/fapi/v1/fundingRate?startTime=1798041600000&limit=1000", Call: "fapi/fundingRate",
				Want: []market.Funding{
					{Symbol: "GSUSDT", Mark: num("807.99137387"), Type: "Regular", Time: ms(1798041600001)},
					{Symbol: "BTCUSDT", Rate: num("-0.00012359"), Type: "Regular", Time: ms(1577836800000)}, // in 2020 it had no mark price
				},
			},
			{
				Name: "fundingInfo", Do: func() (any, error) { return resttest.Do(c.FundingTerms(ctx)) }, URI: "/fapi/v1/fundingInfo", Call: "fapi/fundingInfo",
				Want: []market.FundingTerms{
					{Symbol: "GTCUSDT", Cap: num("0.02"), Floor: num("-0.02"), Every: 4 * time.Hour, Time: ms(1791950460152)},
					{Symbol: "BCHUSD_PERP", Cap: num("0.01875"), Floor: num("-0.01875"), Every: 8 * time.Hour}, // it has never changed
				},
				Ignored: "disclaimer",
			},
			{
				Name: "symbolAdlRisk", Do: func() (any, error) { return resttest.Do(c.Risks(ctx)) }, URI: "/fapi/v1/symbolAdlRisk", Call: "fapi/symbolAdlRisk",
				Want: []market.Risk{{Symbol: "ALABUSDT", Level: "LOW", Time: ms(1798059600473)}, {Symbol: "CGPTUSDT", Level: "LOW", Time: ms(1798059600473)}},
			},
			{
				Name: "insuranceBalance", Do: func() (any, error) { return resttest.Do(c.Insurance(ctx)) }, URI: "/fapi/v1/insuranceBalance", Call: "fapi/insuranceBalance",
				Want: func() []market.InsuranceFund {
					one := []string{"ARUSDT", "EIGENUSDT", "KAITOUSDT", "ZKCUSDT", "ZKUSDT"}
					two := []string{"BNBUSDT", "BTCUSDT", "BTCUSDT_261225", "BTCUSDT_270326", "ETHBTC", "ETHUSDT", "ETHUSDT_261225", "ETHUSDT_270326"}
					at := ms(1797984001000)
					return []market.InsuranceFund{
						{Symbols: one, Asset: "USDT", Balance: num("3004387.32220229"), Time: at},
						{Symbols: two, Asset: "USDC", Balance: num("199980383.58181804"), Time: at}, {Symbols: two, Asset: "USDT", Balance: num("700089687.4060538"), Time: at},
					}
				}(),
			},
			{
				Name: "constituents", Do: func() (any, error) { return resttest.Do(c.Index(ctx, "TSLAUSDT")) }, URI: "/fapi/v1/constituents?symbol=TSLAUSDT", Call: "fapi/constituents",
				Want: &market.Index{Symbol: "TSLAUSDT", Event: ms(1798060627402), Parts: []market.Part{
					part("binance_future", "TSLAUSDT", "0.00862069"), part("databento", "TSLA//uindex(USDTUSD)", "0.12931034"), part("dxfeed", "TSLA:USLF24//uindex(USDTUSD)", "0.12931034"),
					part("kaiko", "KK_RFR_TSLAUSD//uindex(USDTUSD)", "0.30172414"), part("massive", "FMV.TSLA//uindex(USDTUSD)", "0.12931034"), part("pyth_pro", "TSLA//uindex(USDTUSD)", "0.30172414"),
				}},
				Ignored: "price",
			},
			{
				Name: "tradingSchedule", Do: func() (any, error) { return resttest.Do(c.Sessions(ctx)) }, URI: "/fapi/v1/tradingSchedule", Call: "fapi/tradingSchedule",
				Want: []market.Session{
					{Market: "KR_EQUITY", State: "NO_TRADING", Begin: ms(1797346800000), End: ms(1797379200000), Event: ms(1798060220213)},
					{Market: "KR_EQUITY", State: "REGULAR", Begin: ms(1797379200000), End: ms(1797402000000), Event: ms(1798060220213)},
					{Market: "EQUITY", State: "NO_TRADING", Begin: ms(1797224400000), End: ms(1797238800000), Event: ms(1798060220213)},
					{Market: "EQUITY", State: "PRE_MARKET", Begin: ms(1797238800000), End: ms(1797258600000), Event: ms(1798060220213)},
				},
				Data: "KR_EQUITY EQUITY",
			},
			{
				Name: "futures/data/delivery-price", Do: func() (any, error) { return resttest.Do(c.Deliveries(ctx, "BTCUSDT")) }, URI: "/futures/data/delivery-price?pair=BTCUSDT", Call: "fapi/futures/data/delivery-price",
				Want: []market.Delivery{{Pair: "BTCUSDT", Price: num("60608.3"), Time: ms(1782432000000)}, {Pair: "BTCUSDT", Price: num("68656.7"), Time: ms(1774569600000)}},
			},
		} {
			x.Check(t, r)
		}

		// One contract, and the last ones.
		x.Asked()
		if _, err := c.Fundings(ctx, "BTCUSDT", 0, 10); err != nil {
			t.Error(err)
		}
		if _, err := c.AggTrades(ctx, "BTCUSDT", 0, 10); err != nil {
			t.Error(err)
		}
		asked := x.Asked()
		if len(asked) != 2 || asked[0].RequestURI != "/fapi/v1/fundingRate?symbol=BTCUSDT&limit=10" || asked[1].RequestURI != "/fapi/v1/aggTrades?symbol=BTCUSDT&limit=10" {
			t.Errorf("asked for %v", asked)
		}

		for name, do := range map[string]func() (any, error){
			"no symbol":            func() (any, error) { return resttest.Do(c.Book(ctx, "", 5)) },
			"no symbol, retail":    func() (any, error) { return resttest.Do(c.RetailBook(ctx, "")) },
			"no symbol, trades":    func() (any, error) { return resttest.Do(c.Trades(ctx, "", 5)) },
			"no symbol, agg":       func() (any, error) { return resttest.Do(c.AggTrades(ctx, "", 0, 5)) },
			"no symbol, interest":  func() (any, error) { return resttest.Do(c.OpenInterest(ctx, "")) },
			"no symbol, interests": func() (any, error) { return resttest.Do(c.OpenInterests(ctx, "", 0, 5)) },
			"no symbol, ratios":    func() (any, error) { return resttest.Do(c.Ratios(ctx, market.Accounts, "", 0, 5)) },
			"no symbol, index":     func() (any, error) { return resttest.Do(c.Index(ctx, "")) },
			"no pair":              func() (any, error) { return resttest.Do(c.Deliveries(ctx, "")) },
			"250 levels":           func() (any, error) { return resttest.Do(c.Book(ctx, "BTCUSDT", 250)) },
			"0 levels":             func() (any, error) { return resttest.Do(c.Book(ctx, "BTCUSDT", 0)) },
			"0 trades":             func() (any, error) { return resttest.Do(c.Trades(ctx, "BTCUSDT", 0)) },
			"1001 trades":          func() (any, error) { return resttest.Do(c.Trades(ctx, "BTCUSDT", 1001)) },
			"1001 agg":             func() (any, error) { return resttest.Do(c.AggTrades(ctx, "BTCUSDT", 0, 1001)) },
			"agg from -1":          func() (any, error) { return resttest.Do(c.AggTrades(ctx, "BTCUSDT", -1, 5)) },
			"501 points":           func() (any, error) { return resttest.Do(c.OpenInterests(ctx, "BTCUSDT", 0, 501)) },
			"points from -1":       func() (any, error) { return resttest.Do(c.OpenInterests(ctx, "BTCUSDT", -1, 5)) },
			"501 ratios":           func() (any, error) { return resttest.Do(c.Ratios(ctx, market.Accounts, "BTCUSDT", 0, 501)) },
			"another kind":         func() (any, error) { return resttest.Do(c.Ratios(ctx, 3, "BTCUSDT", 0, 5)) },
			"1001 payments":        func() (any, error) { return resttest.Do(c.Fundings(ctx, "BTCUSDT", 0, 1001)) },
			"payments from -1":     func() (any, error) { return resttest.Do(c.Fundings(ctx, "BTCUSDT", -1, 5)) },
		} {
			x.Wrong(t, name, do)
		}
	})
}
