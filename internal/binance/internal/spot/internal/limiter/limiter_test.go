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

var raw = pool.Window{Kind: pool.Raw, Every: 5 * time.Minute, Limit: 300000}

// TestWeights compares the file with what was measured on the exchange on
// 2026-12-23.
func TestWeights(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := open(t)
		if _, err := v.do(t, REST, "time", 0, pool.Reply{}); err != nil {
			t.Fatal(err)
		}
		if err := v.SetLimits(REST, []pool.Window{weight(6000), raw}); err != nil {
			t.Fatal(err)
		}
		for _, c := range []struct {
			rest, query string
			size, cost  int
		}{
			{"ping", "ping", 0, 1}, {"time", "time", 0, 1}, {"exchangeInfo", "exchangeInfo", 0, 20},
			{"depth", "depth", 5, 5}, {"depth", "depth", 100, 5}, {"depth", "depth", 500, 25}, {"depth", "depth", 1000, 50}, {"depth", "depth", 5000, 250}, {"depth", "depth", 7500, 250},
			{"trades", "trades.recent", 0, 25}, {"aggTrades", "trades.aggregate", 0, 4}, {"", "trades.historical", 0, 25}, {"", "blockTrades.historical", 0, 25},
			{"klines", "klines", 0, 2}, {"uiKlines", "uiKlines", 0, 2}, {"avgPrice", "avgPrice", 0, 2}, {"", "referencePrice", 0, 2}, {"", "executionRules", 0, 2},
			{"ticker/24hr", "ticker.24hr", 1, 2}, {"ticker/24hr", "ticker.24hr", 21, 40}, {"ticker/24hr", "ticker.24hr", pool.All, 80},
			{"ticker/tradingDay", "ticker.tradingDay", 2, 8}, {"ticker", "ticker", 2, 8}, {"ticker", "ticker", 100, 200},
			{"ticker/price", "ticker.price", 1, 2}, {"ticker/price", "ticker.price", 2, 4}, {"ticker/price", "ticker.price", pool.All, 4},
			{"ticker/bookTicker", "ticker.book", 1, 2}, {"ticker/bookTicker", "ticker.book", pool.All, 4},
		} {
			for host, name := range map[string]string{REST: c.rest, Query: c.query} {
				if name == "" {
					continue
				}
				got, err := v.do(t, host, name, c.size, pool.Reply{})
				if err != nil || len(got) != 1 || got[0] != (spent{"spot", "request", c.cost}) {
					t.Errorf("%s/%s %d: %v, %v; want %d", host, name, c.size, got, err, c.cost)
				}
			}
		}
	})
}

// TestStart goes the way that a venue does.
func TestStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := open(t)
		if _, err := v.do(t, REST, "depth", 100, pool.Reply{}); err != pool.ErrClosed {
			t.Errorf("before the limits: %v", err)
		}
		for _, name := range []string{"time", "exchangeInfo"} {
			if _, err := v.do(t, REST, name, 0, pool.Reply{}); err != nil {
				t.Errorf("%s: %v", name, err)
			}
		}
		// Streams do not wait for REST.
		if got, err := v.do(t, SecondStream, "dial", 0, pool.Reply{Status: 101}); err != nil || len(got) != 1 || got[0] != (spent{"spot", "handshake", 1}) {
			t.Errorf("the second address: %v, %v", got, err)
		}
		if got, err := v.do(t, Stream, "dial", 0, pool.Reply{Status: 101}); err != nil || len(got) != 1 || got[0] != (spent{"spot", "handshake", 1}) {
			t.Errorf("a dial to streams: %v, %v", got, err)
		}
		if err := v.SetLimits(REST, []pool.Window{weight(6000), raw}); err != nil {
			t.Fatal(err)
		}
		if _, err := v.do(t, REST, "depth", 100, pool.Reply{}); err != nil {
			t.Errorf("after the limits: %v", err)
		}

		got, err := v.do(t, Query, "dial", 0, pool.Reply{Status: 101})
		if err != nil || len(got) != 2 || got[0] != (spent{"spot", "handshake", 1}) || got[1] != (spent{"spot", "request", 2}) {
			t.Errorf("a dial to WS-API: %v, %v", got, err)
		}
		// exchangeInfo of WS-API tells other limits than that of REST.
		if err := v.SetLimits(Query, []pool.Window{weight(6000), {Kind: pool.Connections, Every: 5 * time.Minute, Limit: 300}}); err != nil {
			t.Error(err)
		}
		if strings.Contains(v.log.String(), "unknown limit") || strings.Contains(v.log.String(), "exchange changed") {
			t.Errorf("the exchange has told nothing new, but: %s", v.log.String())
		}
	})
}

func TestSockets(t *testing.T) {
	v := open(t)
	if v.Socket(REST) != nil {
		t.Error("a socket of REST")
	}
	if s := v.Socket(Query); s.Streams != 0 || s.Lifetime != 24*time.Hour {
		t.Errorf("WS-API: %+v", s)
	}
	if a, b := v.Socket(Stream), v.Socket(SecondStream); a.Streams != b.Streams || a.Request != b.Request || a.Load != b.Load || a.Lifetime != b.Lifetime {
		t.Errorf("%+v, and at the second address %+v", a, b)
	}
	if s := v.Socket(Stream); s.Streams != 1024 || s.Lifetime != 24*time.Hour {
		t.Errorf("streams: %+v", s)
	}
}
