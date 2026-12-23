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

package wire

import (
	"errors"
	"math"
	"net/http"
	"strconv"
	"time"

	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/stamp"
)

var limitFields = Need("rateLimitType", "interval", "intervalNum", "limit").May("count")

var errInterval = errors.New("unknown interval")

// RateLimits reads the array rateLimits of exchangeInfo and of a WS-API reply:
// the limits, and how much of them is used if the array tells. Limits that are
// not on market data, such as ORDERS, are left out.
func (r *Reader) RateLimits() (windows []pool.Window, used []pool.Usage) {
	for range r.Array() {
		var w pool.Window
		var unit time.Duration
		num, count := int64(0), int64(-1)
		for name := range r.Object(limitFields) {
			switch name {
			case "rateLimitType":
				w.Kind = kindOf(r.Text())
			case "interval":
				if unit = unitOf(r.Text()); unit == 0 {
					r.fail(errInterval)
				}
			case "intervalNum":
				if num = r.Int(); num <= 0 || num > 1000 {
					r.fail(errInterval)
				}
			case "limit":
				w.Limit = int(r.Int())
			case "count":
				count = r.Int()
			}
		}
		if r.err != nil {
			return nil, nil
		}
		if w.Kind == "" {
			continue
		}
		w.Every = time.Duration(num) * unit
		windows = append(windows, w)
		if w.Kind == pool.Weight && count >= 0 {
			used = append(used, pool.Usage{Every: w.Every, Count: int(count)})
		}
	}
	return windows, used
}

func kindOf(name []byte) pool.Kind {
	switch string(name) {
	case "REQUEST_WEIGHT":
		return pool.Weight
	case "RAW_REQUESTS":
		return pool.Raw
	case "CONNECTIONS":
		return pool.Connections
	default:
		return ""
	}
}

func unitOf(name []byte) time.Duration {
	switch string(name) {
	case "SECOND":
		return time.Second
	case "MINUTE":
		return time.Minute
	case "HOUR":
		return time.Hour
	case "DAY":
		return 24 * time.Hour
	default:
		return 0
	}
}

// usedHeaders are the headers that may tell the weight used. Now it is always
// one minute; the name follows the window if the exchange changes it.
var usedHeaders = []struct {
	name  string
	every time.Duration
}{
	{"X-Mbx-Used-Weight-1m", time.Minute},
	{"X-Mbx-Used-Weight-1s", time.Second},
	{"X-Mbx-Used-Weight-10s", 10 * time.Second},
	{"X-Mbx-Used-Weight-30s", 30 * time.Second},
	{"X-Mbx-Used-Weight-2m", 2 * time.Minute},
	{"X-Mbx-Used-Weight-3m", 3 * time.Minute},
	{"X-Mbx-Used-Weight-5m", 5 * time.Minute},
	{"X-Mbx-Used-Weight-10m", 10 * time.Minute},
	{"X-Mbx-Used-Weight-15m", 15 * time.Minute},
	{"X-Mbx-Used-Weight-30m", 30 * time.Minute},
	{"X-Mbx-Used-Weight-1h", time.Hour},
	{"X-Mbx-Used-Weight-1d", 24 * time.Hour},
}

// Header reads what a REST reply says about the limits. header returns a
// header by its name, as the method Header of rscl.Response does. A header that
// is absent or makes no sense is as good as none.
func Header(status int, header func(name string) (string, bool)) pool.Reply {
	p := pool.Reply{Status: status}
	for _, h := range usedHeaders {
		if n, ok := number(header, h.name); ok { // -1: the exchange does not tell
			p.Used = append(p.Used, pool.Usage{Every: h.every, Count: int(n)})
		}
	}
	if text, ok := header("Date"); ok {
		// The time of the exchange with the fraction of the second cut off.
		if t, err := http.ParseTime(text); err == nil {
			if at, err := stamp.Milli(t.UnixMilli()); err == nil {
				p.Server, p.Unit = at, time.Second
			}
		}
	}
	if n, ok := number(header, "Retry-After"); ok && n <= math.MaxInt64/int64(time.Second) {
		p.RetryAfter = time.Duration(n) * time.Second
	}
	return p
}

func number(header func(string) (string, bool), name string) (int64, bool) {
	text, ok := header(name)
	if !ok {
		return 0, false
	}
	n, err := strconv.ParseInt(text, 10, 64)
	return n, err == nil && n >= 0
}
