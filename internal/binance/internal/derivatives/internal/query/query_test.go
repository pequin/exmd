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
	"testing"

	"github.com/pequin/exmd/internal/binance/internal/derivatives/internal/limiter"
	"github.com/pequin/exmd/internal/binance/internal/feed/feedtest"
	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/binance/internal/rest/resttest"
	"github.com/pequin/exmd/internal/binance/internal/wsapi/wsapitest"
	"github.com/pequin/exmd/internal/market"
)

func TestRequests(t *testing.T) {
	wsapitest.Run(t, "testdata/replies.jsonl", func(t *testing.T, x *wsapitest.Exchange) {
		set, err := limiter.Open(pool.Config{Log: x.Log()})
		if err != nil {
			t.Fatal(err)
		}
		c := Open(Config{Set: set, Log: x.Log(), Options: x.Options(), url: wsapitest.URL})
		defer c.Close()
		ctx := t.Context()

		// Nobody has told the limits before.
		for _, r := range []wsapitest.Case{
			{
				Do: func() (any, error) { return resttest.Do(c.Book(ctx, "BTCUSDT", 5)) }, Asks: `depth {"limit":5,"symbol":"BTCUSDT"}`, Call: "ws-fapi/depth/5",
				Want: &market.Book{
					Symbol: "BTCUSDT", Last: 12532494825213, Time: 1798082139105e6, Event: 1798082139107e6,
					Bids: feedtest.Levels(t, "47110.4", "9.734", "47110.3", "0.004", "47110", "0.454", "47109.9", "0.391", "47109.7", "0.006"),
					Asks: feedtest.Levels(t, "47110.5", "2.643", "47110.6", "0.008", "47110.8", "0.033", "47111.1", "0.048", "47111.2", "0.033"),
				},
			},
			{
				Do: func() (any, error) { return resttest.Do(c.Book(ctx, "BTCUSD_PERP", 1000)) }, Asks: `depth {"limit":1000,"symbol":"BTCUSD_PERP"}`, Call: "ws-fapi/depth/1000",
				Want: &market.Book{
					Symbol: "BTCUSD_PERP", Last: 12532494847386, Time: 1798082139320e6, Event: 1798082139336e6,
					Bids: feedtest.Levels(t, "47052.5", "52", "47051.1", "1", "47048.8", "1", "47048.7", "1", "47048.1", "1"),
					Asks: feedtest.Levels(t, "47053.6", "131", "47054", "131", "47054.4", "359", "47055.5", "3743", "47056.5", "80"),
				},
			},
		} {
			x.Check(t, r)
		}
		for name, do := range map[string]func() (any, error){
			"no symbol": func() (any, error) { return resttest.Do(c.Book(ctx, "", 5)) },
			"6 levels":  func() (any, error) { return resttest.Do(c.Book(ctx, "BTCUSDT", 6)) },
		} {
			x.Wrong(t, name, do)
		}
	})
}
