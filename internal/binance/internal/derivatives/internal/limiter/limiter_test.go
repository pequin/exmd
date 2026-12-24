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

package limiter

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/stamp"
)

// spent is what a request has taken from a pool, by the log.
type spent struct {
	Venue, Pool string
	Cost        int
}

type venue struct {
	*pool.Set
	log bytes.Buffer
}

func open(t *testing.T) *venue {
	t.Helper()
	v := &venue{}
	set, err := Open(pool.Config{Log: slog.New(slog.NewJSONHandler(&v.log, &slog.HandlerOptions{Level: slog.LevelDebug}))})
	if err != nil {
		t.Fatal(err)
	}
	v.Set = set
	return v
}

// do makes a request that the exchange answers at once with r.
func (v *venue) do(t *testing.T, host, name string, size int, r pool.Reply) ([]spent, error) {
	t.Helper()
	ticket, err := v.Acquire(t.Context(), pool.Call{Host: host, Name: name, Size: size})
	if err != nil {
		return nil, err
	}
	if r.Status == 0 {
		r.Status = 200
	}
	r.Server, r.Unit = stamp.Time(time.Now().UnixNano()), 1
	v.log.Reset()
	ticket.Done(r)
	var all []spent
	for line := range strings.Lines(v.log.String()) {
		var s spent
		if err := json.Unmarshal([]byte(line), &s); err != nil {
			t.Fatal(err)
		}
		if s.Pool != "" {
			all = append(all, s)
		}
	}
	return all, nil
}

func weight(limit int) pool.Window {
	return pool.Window{Kind: pool.Weight, Every: time.Minute, Limit: limit}
}

// start opens all pools, the way that a venue does.
func start(t *testing.T) *venue {
	t.Helper()
	v := open(t)
	for _, h := range []struct {
		host  string
		limit int
	}{{Linear, 2400}, {Inverse, 2400}, {Options, 400}, {LinearQuery, 2400}} {
		if _, err := v.do(t, h.host, "depth", 50, pool.Reply{}); err != pool.ErrClosed && h.host != Inverse {
			t.Errorf("%s before the limits: %v", h.host, err)
		}
		if h.host == LinearQuery {
			got, err := v.do(t, h.host, "dial", 0, pool.Reply{Status: 101})
			if err != nil || len(got) != 2 || got[0] != (spent{"derivatives", "handshake", 1}) || got[1] != (spent{"derivatives", "query", 5}) {
				t.Errorf("a dial to WS-API: %v, %v", got, err)
			}
		}
		if _, err := v.do(t, h.host, "time", 0, pool.Reply{}); err != nil {
			t.Fatal(h.host, err)
		}
		if err := v.SetLimits(h.host, []pool.Window{weight(h.limit)}); err != nil {
			t.Fatal(h.host, err)
		}
	}
	return v
}

// TestWeights compares the file with what was measured on the exchange on
// 2026-12-23.
func TestWeights(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := start(t)
		for _, c := range []struct {
			hosts, name string
			size        int
			pool        string
			cost        int
		}{
			{"fapi dapi", "ping", 0, "request", 1}, {"fapi dapi", "exchangeInfo", 0, "request", 1},
			{"fapi dapi", "depth", 50, "request", 2}, {"fapi dapi", "depth", 100, "request", 5}, {"fapi dapi", "depth", 500, "request", 10}, {"fapi dapi", "depth", 1000, "request", 20},
			{"fapi dapi", "trades", 100, "request", 5}, {"fapi dapi", "aggTrades", 0, "request", 20},
			{"fapi dapi", "klines", 100, "request", 1}, {"fapi dapi", "klines", 101, "request", 2}, {"fapi dapi", "klines", 500, "request", 2}, {"fapi dapi", "klines", 501, "request", 5}, {"fapi dapi", "klines", 1500, "request", 10},
			{"fapi dapi", "continuousKlines", 1500, "request", 10}, {"fapi dapi", "indexPriceKlines", 1500, "request", 10}, {"fapi dapi", "markPriceKlines", 1500, "request", 10}, {"fapi dapi", "premiumIndexKlines", 1500, "request", 10},
			{"fapi dapi", "premiumIndex", 1, "request", 1}, {"fapi dapi", "premiumIndex", pool.All, "request", 10}, {"fapi dapi", "openInterest", 0, "request", 1}, {"fapi dapi", "constituents", 0, "request", 1},
			{"fapi dapi", "ticker/24hr", 1, "request", 1}, {"fapi dapi", "ticker/24hr", pool.All, "request", 40}, {"fapi dapi", "ticker/price", 1, "request", 1}, {"fapi dapi", "ticker/price", pool.All, "request", 2},
			{"fapi dapi", "ticker/bookTicker", 1, "ticker", 2}, {"fapi dapi", "ticker/bookTicker", pool.All, "ticker", 5}, {"fapi", "v2/ticker/price", pool.All, "ticker", 2},
			{"fapi", "fundingRate", 0, "funding", 1}, {"fapi", "fundingInfo", 0, "funding", 1}, {"dapi", "fundingRate", 0, "request", 1},
			{"fapi dapi", "futures/data/openInterestHist", 0, "data", 1}, {"fapi dapi", "futures/data/basis", 0, "data", 1}, {"fapi dapi", "futures/data/delivery-price", 0, "data", 1},
			{"fapi", "indexInfo", 0, "request", 10}, {"fapi", "assetIndex", 0, "request", 10}, {"fapi", "insuranceBalance", 0, "request", 40}, {"fapi", "rpiDepth", 0, "request", 20}, {"fapi", "symbolAdlRisk", 0, "request", 1}, {"fapi", "tradingSchedule", 0, "request", 5},
			{"eapi", "exchangeInfo", 0, "options", 1}, {"eapi", "klines", 0, "options", 1}, {"eapi", "index", 0, "options", 1}, {"eapi", "depth", 50, "options", 2}, {"eapi", "depth", 100, "options", 5}, {"eapi", "depth", 1000, "options", 20},
			{"eapi", "trades", 0, "options", 5}, {"eapi", "mark", 0, "options", 5}, {"eapi", "blockTrades", 0, "options", 5}, {"eapi", "exerciseHistory", 0, "options", 3}, {"eapi", "openInterest", 0, "options", 0}, {"eapi", "ticker", 1, "options", 1}, {"eapi", "ticker", pool.All, "options", 40},
			{"ws-fapi", "depth", 50, "query", 2}, {"ws-fapi", "depth", 1000, "query", 20}, {"ws-fapi", "ticker.price", 1, "query_ticker", 1}, {"ws-fapi", "ticker.price", pool.All, "query_ticker", 2}, {"ws-fapi", "ticker.book", 1, "query_ticker", 2}, {"ws-fapi", "ticker.book", pool.All, "query_ticker", 5},
			{"fstream dstream fstream-info", "dial", 0, "handshake", 1},
		} {
			for host := range strings.FieldsSeq(c.hosts) {
				got, err := v.do(t, host, c.name, c.size, pool.Reply{})
				if err != nil || len(got) != 1 || got[0] != (spent{"derivatives", c.pool, c.cost}) {
					t.Errorf("%s/%s %d: %v, %v; want %d of %s", host, c.name, c.size, got, err, c.cost, c.pool)
				}
			}
		}
	})
}

// TestReserve: when REST is told to wait, WS-API works, and so do options. That
// is what the reserve stands on. A ban stops everything.
func TestReserve(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := start(t)
		if _, err := v.do(t, Linear, "depth", 50, pool.Reply{Status: 429, RetryAfter: time.Hour}); err != nil {
			t.Fatal(err)
		}
		begin := time.Now()
		for _, host := range []string{LinearQuery, Options} {
			if _, err := v.do(t, host, "depth", 50, pool.Reply{}); err != nil || time.Since(begin) > 0 {
				t.Errorf("%s: %v after %v", host, err, time.Since(begin))
			}
		}
		if _, err := v.do(t, Inverse, "depth", 50, pool.Reply{}); err != nil || time.Since(begin) < time.Hour {
			t.Errorf("COIN-M, which shares the pool: %v after %v", err, time.Since(begin))
		}
		if _, err := v.do(t, Options, "depth", 50, pool.Reply{Status: 418, RetryAfter: time.Hour}); err != nil {
			t.Fatal(err)
		}
		for _, host := range []string{Linear, Inverse, Options, LinearQuery} {
			if _, err := v.do(t, host, "depth", 50, pool.Reply{}); err == nil {
				t.Errorf("%s works during a ban", host)
			}
		}
	})
}

// TestLowest: the two futures tell limits of one pool, and the lower one holds.
func TestLowest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := start(t)
		if err := v.SetLimits(Inverse, []pool.Window{weight(30)}); err != nil {
			t.Fatal(err)
		}
		if err := v.SetLimits(Linear, []pool.Window{weight(6000)}); err != nil {
			t.Fatal(err)
		}
		if _, err := v.do(t, Linear, "insuranceBalance", 0, pool.Reply{}); err != pool.ErrTooHeavy {
			t.Errorf("40 of 30: %v", err)
		}
	})
}

// TestShared: either of the futures opens the pool that they share, and the
// other one, which does it later, does not make it forget what has been used.
func TestShared(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := open(t)
		for _, c := range []string{"fundingInfo", "futures/data/openInterestHist"} {
			if _, err := v.do(t, Linear, c, 0, pool.Reply{}); err != nil {
				t.Errorf("%s before any limits: %v", c, err)
			}
		}
		if _, err := v.do(t, Linear, "openInterest", 0, pool.Reply{}); err != pool.ErrClosed {
			t.Errorf("closed: %v", err)
		}
		if _, err := v.do(t, Inverse, "exchangeInfo", 0, pool.Reply{}); err != nil {
			t.Fatal(err)
		}
		if err := v.SetLimits(Inverse, []pool.Window{weight(2400)}); err != nil {
			t.Fatal(err)
		}
		// COIN-M alone has opened the pool, for both.
		begin := time.Now()
		for i := range 59 {
			if _, err := v.do(t, Linear, "insuranceBalance", 0, pool.Reply{}); err != nil {
				t.Fatal(i, err)
			}
		}
		var wg sync.WaitGroup
		for range 20 {
			wg.Go(func() { v.SetLimits(Linear, []pool.Window{weight(2400)}) })
			wg.Go(func() { v.SetLimits(Inverse, []pool.Window{weight(2400)}) })
		}
		wg.Wait()
		if took := time.Since(begin); took != 0 {
			t.Errorf("waited %v before the limit", took)
		}
		if _, err := v.do(t, Linear, "insuranceBalance", 0, pool.Reply{}); err != nil {
			t.Fatal(err)
		}
		if took := time.Since(begin); took < 50*time.Second {
			t.Errorf("the used weight is forgotten: waited %v", took)
		}
	})
}

func TestSockets(t *testing.T) {
	v := open(t)
	for _, host := range []string{Linear, Inverse, Options} {
		if v.Socket(host) != nil {
			t.Errorf("a socket of %s", host)
		}
	}
	for host, streams := range map[string]int{LinearQuery: 0, LinearStream: 1024, InverseStream: 1024, OptionsStream: 1024} {
		if s := v.Socket(host); s.Streams != streams || s.Lifetime != 24*time.Hour {
			t.Errorf("%s: %+v", host, s)
		}
	}
}
