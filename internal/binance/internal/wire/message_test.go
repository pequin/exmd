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
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode"

	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/market"
	"github.com/pequin/exmd/internal/stamp"
)

// lines returns the samples of a file, recorded from the exchange on
// 2026-12-23. Long arrays are cut to two elements.
func lines(t testing.TB, name string) [][]byte {
	t.Helper()
	data, err := os.ReadFile("testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	return bytes.Split(bytes.TrimSpace(data), []byte("\n"))
}

// formats is what the event of every stream looks like to its reader: the
// fields that a package of the stream would need. No two are quite the same.
var formats = map[string]struct {
	fields *Fields
	micro  bool   // its times are in microseconds
	times  string // names of the fields with a time
	inner  string // the field with an object in it, and its fields
	within *Fields
}{
	"spot btcusdt@trade":          {fields: Need("e", "E", "s", "t", "p", "q", "T", "m", "M"), micro: true, times: "ET"},
	"spot btcusdt@aggTrade":       {fields: Need("e", "E", "s", "a", "p", "q", "f", "l", "T", "m"), micro: true, times: "ET"},
	"spot btcusdt@depth@100ms":    {fields: Need("e", "E", "s", "U", "u", "b", "a"), micro: true, times: "E"},
	"spot btcusdt@depth5@100ms":   {fields: Need("lastUpdateId", "bids", "asks")},
	"spot btcusdt@bookTicker":     {fields: Need("u", "s", "b", "B", "a", "A")},
	"spot btcusdt@avgPrice":       {fields: Need("e", "E", "s", "i", "w", "T"), micro: true, times: "ET"},
	"spot btcusdt@referencePrice": {fields: Need("e", "s", "r", "t"), micro: true, times: "t"},
	"spot btcusdt@kline_1m":       {fields: Need("e", "E", "s", "k"), micro: true, times: "EtT", inner: "k", within: Need("t", "T", "i", "o", "c", "h", "l", "v", "n", "x", "q", "V", "Q")},
	"spot btcusdt@ticker":         {fields: Need("e", "E", "s", "p", "P", "w", "x", "c", "O", "C"), micro: true, times: "EOC"},
	"spot btcusdt@ticker_1h":      {fields: Need("e", "E", "s", "w", "O", "C"), micro: true, times: "EOC"},
	"spot btcusdt@miniTicker":     {fields: Need("e", "E", "s", "c", "o", "h", "l", "v", "q"), micro: true, times: "E"},
	"spot !miniTicker@arr":        {fields: Need("e", "E", "s", "c", "o", "h", "l", "v", "q"), micro: true, times: "E"},

	"linear btcusdt@trade":                        {fields: Need("e", "E", "T", "s", "t", "p", "q", "X", "m", "st"), times: "ET"},
	"linear btcusdt@aggTrade":                     {fields: Need("e", "E", "a", "s", "p", "q", "nq", "f", "l", "T", "m", "st"), times: "ET"},
	"linear btcusdt@depth@100ms":                  {fields: Need("e", "E", "T", "s", "U", "u", "pu", "b", "a", "st"), times: "ET"},
	"linear btcusdt@depth5@100ms":                 {fields: Need("e", "E", "T", "s", "U", "u", "pu", "b", "a", "st"), times: "ET"},
	"linear btcusdt@rpiDepth@500ms":               {fields: Need("e", "E", "T", "s", "U", "u", "pu", "b", "a", "st"), times: "ET"},
	"linear btcusdt@bookTicker":                   {fields: Need("e", "u", "s", "b", "B", "a", "A", "T", "E", "st"), times: "ET"},
	"linear btcusdt@markPrice@1s":                 {fields: Need("e", "E", "s", "p", "ap", "P", "i", "r", "T", "st"), times: "ET"},
	"linear !markPrice@arr@1s":                    {fields: Need("e", "E", "s", "p", "ap", "P", "i", "r", "T", "st"), times: "ET"},
	"linear btcusdt@kline_1m":                     {fields: Need("e", "E", "s", "k"), times: "EtT", inner: "k", within: Need("t", "T", "i", "o", "c", "h", "l", "v", "n", "x")},
	"linear btcusdt_perpetual@continuousKline_1m": {fields: Need("e", "E", "ps", "ct", "k"), times: "EtT", inner: "k", within: Need("t", "T", "i", "o", "c", "h", "l", "v", "n", "x")},
	"linear btcusdt@ticker":                       {fields: Need("e", "E", "s", "p", "P", "w", "c", "O", "C", "st"), times: "EOC"},
	"linear btcusdt@miniTicker":                   {fields: Need("e", "E", "s", "c", "o", "h", "l", "v", "q", "st"), times: "E"},
	"linear !miniTicker@arr":                      {fields: Need("e", "E", "s", "c", "o", "h", "l", "v", "q", "st"), times: "E"},
	"linear !assetIndex@arr":                      {fields: Need("e", "E", "s", "i", "b", "a", "B", "A"), times: "E"},
	"linear !forceOrder@arr":                      {fields: Need("e", "E", "o"), times: "ET", inner: "o", within: Need("s", "S", "o", "f", "q", "p", "ap", "X", "l", "z", "T", "st")},

	"inverse btcusd_perp@trade":                 {fields: Need("e", "E", "T", "s", "t", "p", "q", "X", "m", "st"), times: "ET"},
	"inverse btcusd_perp@aggTrade":              {fields: Need("e", "E", "a", "s", "p", "q", "f", "l", "T", "m", "st"), times: "ET"},
	"inverse btcusd_perp@depth@100ms":           {fields: Need("e", "E", "T", "s", "U", "u", "pu", "b", "a", "st"), times: "ET"},
	"inverse btcusd_perp@bookTicker":            {fields: Need("e", "u", "s", "b", "B", "a", "A", "T", "E", "st"), times: "ET"},
	"inverse btcusd_perp@markPrice@1s":          {fields: Need("e", "E", "s", "p", "P", "i", "r", "T", "st"), times: "ET"},
	"inverse btcusd@indexPrice":                 {fields: Need("e", "E", "s", "p"), times: "E"},
	"inverse btcusd_perp@kline_1m":              {fields: Need("e", "E", "s", "k"), times: "EtT", inner: "k", within: Need("t", "T", "i", "o", "c", "n", "x")},
	"inverse btcusd@indexPriceKline_1m":         {fields: Need("e", "E", "ps", "k"), times: "EtT", inner: "k", within: Need("t", "T", "i", "o", "c", "n", "x")},
	"inverse btcusd_perp@markPriceKline_1m":     {fields: Need("e", "E", "ps", "k"), times: "EtT", inner: "k", within: Need("t", "T", "i", "o", "c", "n", "x")},
	"inverse btcusd_perp@ticker":                {fields: Need("e", "E", "s", "p", "P", "w", "c", "O", "C", "st"), times: "EOC"},
	"inverse btcusd_perp@miniTicker":            {fields: Need("e", "E", "s", "c", "o", "h", "l", "v", "q", "st"), times: "E"},
	"inverse !forceOrder@arr":                   {fields: Need("e", "E", "o"), times: "ET", inner: "o", within: Need("s", "S", "q", "p", "ap", "T", "st")},
	"options btcusdt@optionMarkPrice":           {fields: Need("s", "mp", "E", "e", "i", "bo", "ao", "bq", "aq", "b", "a", "vo", "d", "t", "g", "v"), times: "E"},
	"options ethusdt@optionMarkPrice":           {fields: Need("s", "mp", "E", "e", "i", "bo", "ao", "bq", "aq", "b", "a", "vo", "d", "t", "g", "v"), times: "E"},
	"options btcusdt@optionOpenInterest@261225": {fields: Need("e", "E", "s", "o"), times: "E"}, // h is o times the index and does not fit in a Decimal
}

// words are the fields that hold words, on some streams at least: i is an
// interval in a candle and the price of the index in markPrice.
var words = []string{"e", "s", "ps", "S", "X", "i", "ct", "f", "o"}

// The samples were made between from and to, and so is any time in them.
var from, to = stamp.Time(time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC).UnixNano()), stamp.Time(time.Date(2026, 12, 24, 0, 0, 0, 0, time.UTC).UnixNano())

// TestStreams reads one event of every stream of every market.
func TestStreams(t *testing.T) {
	seen := map[string]bool{}
	for _, market := range []string{"spot", "linear", "inverse", "options"} {
		for _, line := range lines(t, market+".jsonl") {
			var r Reader
			m, err := r.Message(line)
			if err != nil {
				t.Fatalf("%s: %v in %s", market, err, line)
			}
			if m.Answer {
				continue
			}
			stream := string(m.Stream)
			if name, data, ok := Event(line); ok != (stream != "") || string(name) != stream || ok && string(data) != string(m.Data) {
				t.Errorf("%s: without parsing %q, %s", stream, name, data)
			}
			switch { // two streams were recorded on /ws/, without the envelope
			case stream == "" && line[0] == '[':
				stream = "!miniTicker@arr"
			case stream == "":
				stream = "btcusdt@trade"
			}
			key := market + " " + stream
			format, ok := formats[key]
			if !ok {
				t.Errorf("%s: not in the table", key)
				continue
			}
			seen[key] = true

			var read func(f *Fields)
			read = func(f *Fields) {
				for name := range r.Object(f) {
					switch {
					case name == format.inner && f == format.fields: // forceOrder has another o inside
						read(format.within)
					case strings.Contains(format.times, name):
						at := r.Milli
						if format.micro {
							at = r.Micro
						}
						if at := at(); r.err == nil && (at < from || at > to) {
							t.Errorf("%s: %s is %v", key, name, at.Time())
						}
					case r.dec.PeekKind() == '[':
						if levels := r.Levels(nil); len(levels) == 0 || levels[0].Price.Sign() <= 0 {
							t.Errorf("%s: %s is %v", key, name, levels)
						}
					case r.dec.PeekKind() == 't' || r.dec.PeekKind() == 'f':
						r.Bool()
					case r.dec.PeekKind() == '0':
						r.Int()
					default:
						text := r.Text()
						if slices.Contains(words, name) && bytes.ContainsFunc(text, unicode.IsLetter) {
							continue
						}
						var n Reader
						n.Reset(slices.Concat([]byte(`"`), text, []byte(`"`)))
						if n.Decimal(); n.End() != nil {
							t.Errorf("%s: %s: %v", key, name, n.End())
						}
					}
				}
			}
			r.Reset(m.Data)
			if m.Data[0] == '[' {
				for range r.Array() {
					read(format.fields)
				}
			} else {
				read(format.fields)
			}
			if err := r.End(); err != nil {
				t.Errorf("%s: %v", key, err)
			}
		}
	}
	for key := range formats {
		if !seen[key] {
			t.Errorf("%s: no sample", key)
		}
	}
}

// TestREST reads replies of REST that are unlike events: tuples of candles,
// open interest of options with its time in quotes.
func TestREST(t *testing.T) {
	data, err := os.ReadFile("testdata/rest.json")
	if err != nil {
		t.Fatal(err)
	}
	var replies map[string]jsontext.Value
	if err := json.Unmarshal(data, &replies); err != nil {
		t.Fatal(err)
	}
	var r Reader
	for _, name := range []string{"spot_klines", "fapi_klines", "dapi_klines", "eapi_klines", "fapi_indexPriceKlines"} {
		r.Reset(replies[name])
		n := 0
		for range r.Array() {
			for i := range r.Array() {
				switch i {
				case 0, 6:
					if at := r.Milli(); at < from || at > to {
						t.Errorf("%s: %d is %v", name, i, at.Time())
					}
				case 1, 2, 3, 4:
					if p := r.Decimal(); p.Sign() <= 0 {
						t.Errorf("%s: %d is %v", name, i, p)
					}
				case 8:
					r.Int()
					n++
				}
			}
		}
		if err := r.End(); err != nil || n != 2 {
			t.Errorf("%s: %d candles, %v", name, n, err)
		}
	}
	for name, fields := range map[string]*Fields{
		"spot_depth": Need("lastUpdateId", "bids", "asks"),
		"fapi_depth": Need("lastUpdateId", "E", "T", "bids", "asks"),
		"dapi_depth": Need("lastUpdateId", "symbol", "pair", "E", "T", "bids", "asks"),
		"eapi_depth": Need("lastUpdateId", "T", "bids", "asks"),
	} {
		r.Reset(replies[name])
		asks := 0
		for field := range r.Object(fields) {
			switch field {
			case "bids", "asks":
				if levels := r.Levels(nil); field == "asks" {
					asks = len(levels)
				}
			case "E", "T":
				r.Milli()
			}
		}
		if err := r.End(); err != nil || asks != 2 {
			t.Errorf("%s: %d asks, %v", name, asks, err)
		}
	}
}

func TestAnswers(t *testing.T) {
	unknown := "Invalid request: unknown variant `NOPE`, expected one of `SUBSCRIBE`, `UNSUBSCRIBE`, `LIST_SUBSCRIPTIONS`, `SET_PROPERTY`, `GET_PROPERTY`"
	for _, c := range []struct {
		text string
		want Message
	}{
		{`{"result":null,"id":1}`, Message{Answer: true, ID: 1, Result: []byte("null")}},
		{`{"result":["a@trade"],"id":4}`, Message{Answer: true, ID: 4, Result: []byte(`["a@trade"]`)}},
		{`{"error":{"code":2,"msg":"` + unknown + `"},"id":5}`, Message{Answer: true, ID: 5, Err: &Error{Code: 2, Msg: unknown}}},
		{`{"code":0,"msg":"Unknown property","id":6}`, Message{Answer: true, ID: 6, Err: &Error{Msg: "Unknown property"}}},
		{`{"id":null,"code":3,"msg":"Invalid JSON"}`, Message{Answer: true, Err: &Error{Code: 3, Msg: "Invalid JSON"}}},
		{`{"stream":"a","data":{"e":"x"}}`, Message{Stream: []byte("a"), Data: []byte(`{"e":"x"}`)}},
		{`{"data":[1],"stream":"a"}`, Message{Stream: []byte("a"), Data: []byte(`[1]`)}},
		{`{"stream":"!serverShutdown","data":{"e":"serverShutdown","E":1,"T":2}}`, Message{Stream: []byte("!serverShutdown"), Data: []byte(`{"e":"serverShutdown","E":1,"T":2}`)}},
		{`{"e":"trade","E":1}`, Message{Data: []byte(`{"e":"trade","E":1}`)}},
		{`[{"e":"trade"}]`, Message{Data: []byte(`[{"e":"trade"}]`)}},
	} {
		var r Reader
		if got, err := r.Message([]byte(c.text)); err != nil || !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: %+v, %v", c.text, got, err)
		}
	}
	for _, text := range []string{``, `{`, `7`, `null`, `{"stream":"a"}`, `{"stream":1,"data":{}}`, `{"result":null,"id":"x"}`, `{"error":{"code":2},"id":5}`, `{"stream":"a","data":{}} x`} {
		var r Reader
		if got, err := r.Message([]byte(text)); err == nil || !reflect.DeepEqual(got, Message{}) {
			t.Errorf("%s: %+v, %v", text, got, err)
		}
	}
}

func TestReplies(t *testing.T) {
	minute := func(limit int) []pool.Window {
		return []pool.Window{{Kind: pool.Weight, Every: time.Minute, Limit: limit}}
	}
	used := func(n int) []pool.Usage { return []pool.Usage{{Every: time.Minute, Count: n}} }
	for _, c := range []struct {
		file   string
		line   int
		id     int64
		status int
		used   []pool.Usage
		limits []pool.Window
		err    *Error
	}{
		{"wsapi.jsonl", 0, 1, 200, used(8), minute(6000), nil},
		{"wsapi.jsonl", 5, 6, 400, used(78), minute(6000), &Error{Status: 400, Code: -1121, Msg: "Invalid symbol."}},
		{"wsapi.jsonl", 7, 0, 400, used(82), minute(6000), &Error{Status: 400, Code: -1135, Msg: "Invalid JSON request."}},
		{"wsfapi.jsonl", 1, 2, 200, used(8), minute(2400), nil},
		{"wsfapi.jsonl", 5, 6, 404, nil, nil, &Error{Status: 404, Code: -5000, Msg: "Method /fapi/v1/nope is invalid"}},
	} {
		var r Reader
		p, err := r.Reply(lines(t, c.file)[c.line])
		if err != nil || p.ID != c.id || p.Pool.Status != c.status || !slices.Equal(p.Pool.Used, c.used) ||
			!slices.Equal(p.Limits, c.limits) || !reflect.DeepEqual(p.Err, c.err) || (p.Result == nil) != (c.err != nil) {
			t.Errorf("%s:%d: %+v, %v", c.file, c.line+1, p, err)
		}
	}

	// From the documentation: we have never been banned.
	const banned = `{"id":"x","status":418,"error":{"code":-1003,"msg":"Way too much request weight used; IP banned until 1659146400000.","data":{"serverTime":1659142907531,"retryAfter":1659146400000}},"rateLimits":[{"rateLimitType":"REQUEST_WEIGHT","interval":"MINUTE","intervalNum":1,"limit":6000,"count":2411}]}`
	var r Reader
	p, err := r.Reply([]byte(strings.Replace(banned, `"x"`, `7`, 1)))
	if err != nil || p.ID != 7 || p.Pool.Status != 418 || p.Pool.RetryAt != 1659146400000e6 || p.Pool.Server != 1659142907531e6 || p.Pool.Unit != time.Millisecond || !slices.Equal(p.Pool.Used, used(2411)) || p.Err.Code != -1003 {
		t.Errorf("a ban: %+v, %v", p, err)
	}

	// In microseconds, as Spot may tell it if asked for them.
	micro := strings.NewReplacer(`"x"`, `7`, `1659146400000`, `1659146400000000`, `1659142907531`, `1659142907531123`).Replace(banned)
	p, err = r.Reply([]byte(micro))
	if err != nil || p.Pool.RetryAt != 1659146400000e6 || p.Pool.Server != 1659142907531123e3 || p.Pool.Unit != time.Microsecond {
		t.Errorf("a ban in microseconds: %+v, %v", p, err)
	}

	// A ban is a ban even if the rest cannot be read.
	for _, broken := range []string{
		strings.Replace(banned, `1659146400000}`, `1659146400000000000}`, 1),
		strings.Replace(banned, `"interval"`, `"period"`, 1),
		banned[:120], // the id is not a number either
	} {
		broken = strings.Replace(broken, `"x"`, `7`, 1)
		if p, err := r.Reply([]byte(broken)); err == nil || p.Pool.Status != 418 {
			t.Errorf("%s: %+v, %v", broken, p, err)
		}
	}

	p, err = r.Reply([]byte(`{"event":{"e":"serverShutdown","E":1770123456789,"T":1770124000000}}`))
	if err != nil || !bytes.HasPrefix(p.Event, []byte(`{"e":"serverShutdown"`)) {
		t.Errorf("an event: %+v, %v", p, err)
	}
	for _, text := range []string{`{}`, `{"id":1,"result":{}}`, `[]`, ``, `{"id":1,"status":200,"result":{}`} {
		if _, err := r.Reply([]byte(text)); err == nil {
			t.Errorf("%s: no error", text)
		}
	}
}

func TestRateLimits(t *testing.T) {
	// Of exchangeInfo, REST and WS-API of Spot joined.
	const spot = `[{"rateLimitType":"REQUEST_WEIGHT","interval":"MINUTE","intervalNum":1,"limit":6000},{"rateLimitType":"ORDERS","interval":"SECOND","intervalNum":10,"limit":100},{"rateLimitType":"ORDERS","interval":"DAY","intervalNum":1,"limit":200000},{"rateLimitType":"RAW_REQUESTS","interval":"MINUTE","intervalNum":5,"limit":300000},{"rateLimitType":"CONNECTIONS","interval":"MINUTE","intervalNum":5,"limit":300}]`
	var r Reader
	r.Reset([]byte(spot))
	windows, used := r.RateLimits()
	want := []pool.Window{
		{Kind: pool.Weight, Every: time.Minute, Limit: 6000},
		{Kind: pool.Raw, Every: 5 * time.Minute, Limit: 300000},
		{Kind: pool.Connections, Every: 5 * time.Minute, Limit: 300},
	}
	if err := r.End(); err != nil || !slices.Equal(windows, want) || used != nil {
		t.Errorf("%v, %v, %v", windows, used, err)
	}
	for _, change := range [][2]string{{`"MINUTE"`, `"WEEK"`}, {`"intervalNum":1`, `"intervalNum":0`}, {`"intervalNum":1`, `"intervalNum":99999999`}} {
		r.Reset([]byte(strings.Replace(spot, change[0], change[1], 1)))
		if windows, _ := r.RateLimits(); r.End() != nil || len(windows) != 3 || windows[0].Every != 0 || windows[1] != want[1] {
			t.Errorf("an interval that we do not know, %v: %v", change, windows)
		}
	}
	for _, change := range [][2]string{
		{`"limit":6000`, `"cap":6000`}, {`"rateLimitType"`, `"type"`},
	} {
		r.Reset([]byte(strings.Replace(spot, change[0], change[1], 1)))
		if windows, _ := r.RateLimits(); r.End() == nil || windows != nil {
			t.Errorf("%v: %v", change, windows)
		}
	}
	r.Reset([]byte(strings.NewReplacer(`"MINUTE","intervalNum":1`, `"HOUR","intervalNum":2`, `"intervalNum":5`, `"intervalNum":3`).Replace(spot)))
	windows, _ = r.RateLimits()
	if r.End() != nil || len(windows) != 3 || windows[0].Every != 2*time.Hour || windows[1].Every != 3*time.Minute {
		t.Errorf("other intervals: %v", windows)
	}
	r.Reset([]byte(strings.Replace(spot, `RAW_REQUESTS`, `BYTES`, 1)))
	windows, _ = r.RateLimits()
	if r.End() != nil || len(windows) != 3 || windows[1].Kind != "BYTES" {
		t.Errorf("a new kind of limit: %v", windows)
	}
}

func TestLimitsOf(t *testing.T) {
	header := func(h map[string]string) func(string) (string, bool) {
		return func(name string) (string, bool) {
			for k, v := range h {
				if strings.EqualFold(k, name) {
					return v, true
				}
			}
			return "", false
		}
	}
	date := stamp.Time(time.Date(2026, 12, 23, 12, 9, 20, 0, time.UTC).UnixNano())
	for _, c := range []struct {
		name   string
		status int
		header map[string]string
		want   pool.Reply
	}{
		{"fapi", 200, map[string]string{"Date": "Wed, 23 Dec 2026 12:09:20 GMT", "x-mbx-used-weight-1m": "17", "x-mbx-used-weight": "17"},
			pool.Reply{Status: 200, Used: []pool.Usage{{Every: time.Minute, Count: 17}}, Server: date, Unit: time.Second}},
		{"three minutes", 200, map[string]string{"x-mbx-used-weight-3m": "5"},
			pool.Reply{Status: 200, Used: []pool.Usage{{Every: 3 * time.Minute, Count: 5}}}},
		{"does not tell", 200, map[string]string{"x-mbx-used-weight-1m": "-1"}, pool.Reply{Status: 200}},
		{"too many", 429, map[string]string{"Retry-After": "13"}, pool.Reply{Status: 429, RetryAfter: 13 * time.Second}},
		{"nonsense", 418, map[string]string{"Retry-After": "99999999999999", "Date": "yesterday", "x-mbx-used-weight-1m": "many"}, pool.Reply{Status: 418}},
		{"nothing", 502, nil, pool.Reply{Status: 502}},
	} {
		if got := limitsOf(c.status, header(c.header)); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: %+v, want %+v", c.name, got, c.want)
		}
	}
}

// TestBan: the end of a ban is found wherever the exchange tells it.
func TestBan(t *testing.T) {
	const until = stamp.Time(1659146400000e6)
	none := func(string) (string, bool) { return "", false }
	for _, c := range []struct {
		name, body string
		want       stamp.Time
	}{
		{"futures", `{"code":-1003,"msg":"Way too many requests; IP(1.2.3.4) banned until 1659146400000. Please use the websocket for live updates to avoid bans."}`, until},
		{"futures, briefly", `{"code":-1003,"msg":"Way too many requests; IP banned until 1659146400000"}`, until},
		{"Spot", `{"code":-1003,"msg":"Way too much request weight used; IP banned until 1659146400000. Please use WebSocket Streams for live updates to avoid bans."}`, until},
		{"in microseconds", `{"code":-1003,"msg":"IP banned until 1659146400000000."}`, until},
		{"data is more exact", `{"code":-1003,"msg":"IP banned until 1.","data":{"retryAfter":1659146400000}}`, until},
		{"data first", `{"data":{"retryAfter":1659146400000},"code":-1003,"msg":"IP banned until 1."}`, until},
		{"not a number", `{"code":-1003,"msg":"IP banned until tomorrow."}`, 0},
		{"too large", `{"code":-1003,"msg":"IP banned until 1659146400000000000."}`, 0},
		{"far too large", `{"code":-1003,"msg":"IP banned until 99999999999999999999."}`, 0},
		{"does not tell", `{"code":-1003,"msg":"Too many requests."}`, 0},
		{"a page", `<html>418</html>`, 0},
	} {
		p, e := Response(418, none, []byte(c.body))
		if p.Status != 418 || p.RetryAt != c.want || e == nil || e.Status != 418 || p.Code != e.Code || p.Text != e.Msg {
			t.Errorf("%s: %+v, %v", c.name, p, e)
		}
	}
	header := func(name string) (string, bool) { return "120", name == "Retry-After" }
	if p, e := Response(429, header, nil); p.RetryAfter != 2*time.Minute || e == nil || !e.Limited() || (&Error{Status: 400}).Limited() {
		t.Errorf("429: %+v, %v", p, e)
	}
	for _, status := range []int{101, 200, 204} {
		if p, e := Response(status, none, []byte(`{}`)); p.Status != status || e != nil {
			t.Errorf("%d: %+v, %v", status, p, e)
		}
	}
	// In WS-API as well, if data is not there.
	var r Reader
	p, err := r.Reply([]byte(`{"id":1,"status":418,"error":{"code":-1003,"msg":"Way too many requests; IP banned until 1659146400000."}}`))
	if err != nil || p.Pool.RetryAt != until || p.Pool.Code != -1003 || !strings.HasPrefix(p.Pool.Text, "Way too many") {
		t.Errorf("WS-API: %+v, %v", p, err)
	}
}

func TestError(t *testing.T) {
	for _, c := range []struct {
		status int
		body   string
		want   Error
		text   string
	}{
		{400, `{"code":-1121,"msg":"Invalid symbol."}`, Error{Status: 400, Code: -1121, Msg: "Invalid symbol."}, "binance: Invalid symbol. (code -1121, status 400)"},
		{400, `{"msg":"Invalid data sent for a parameter.","code":-1130}`, Error{Status: 400, Code: -1130, Msg: "Invalid data sent for a parameter."}, "binance: Invalid data sent for a parameter. (code -1130, status 400)"},
		{404, "<html>\n<head><title>404 Not Found</title></head>", Error{Status: 404}, "binance: status 404"},
		{502, ``, Error{Status: 502}, "binance: status 502"},
		{400, `{"code":-1,"msg":"x","data":"y"}`, Error{Status: 400, Code: -1, Msg: "x"}, "binance: x (code -1, status 400)"},
	} {
		if e := parseError(c.status, []byte(c.body)); *e != c.want || e.Error() != c.text {
			t.Errorf("%s: %+v, %q", c.body, *e, e.Error())
		}
	}
	if text := (&Error{Code: 2, Msg: "x"}).Error(); text != "binance: x (code 2)" {
		t.Error(text)
	}
	var e *FormatError
	if _, err := new(Reader).Message([]byte(`{"stream":1}`)); !errors.As(err, &e) || err.Error() != `wire: at "/stream": not the expected type` {
		t.Error(err)
	}
}

func TestRequest(t *testing.T) {
	for _, c := range []struct {
		method string
		params any
		want   string
	}{
		{"SUBSCRIBE", []string{"btcusdt@trade", "!miniTicker@arr"}, `{"id":3,"method":"SUBSCRIBE","params":["btcusdt@trade","!miniTicker@arr"]}`},
		{"time", nil, `{"id":3,"method":"time"}`},
		{"depth", struct {
			Symbol string `json:"symbol"`
			Limit  int    `json:"limit"`
		}{"BTCUSDT", 5}, `{"id":3,"method":"depth","params":{"symbol":"BTCUSDT","limit":5}}`},
	} {
		if got, err := Request(3, c.method, c.params); err != nil || string(got) != c.want {
			t.Errorf("%s, %v; want %s", got, err, c.want)
		}
	}
	if _, err := Request(1, "x", func() {}); err == nil {
		t.Error("parameters that are not JSON")
	}
}

// book is a reader of depth of USDⓈ-M, as its package will have it.
type book struct {
	event, trade      stamp.Time
	first, last, prev int64
	bids, asks        []market.Level
}

var bookFields = Need("E", "T", "U", "u", "pu", "b", "a")

func (b *book) read(r *Reader) {
	for name := range r.Object(bookFields) {
		switch name {
		case "E":
			b.event = r.Milli()
		case "T":
			b.trade = r.Milli()
		case "U":
			b.first = r.Int()
		case "u":
			b.last = r.Int()
		case "pu":
			b.prev = r.Int()
		case "b":
			b.bids = r.Levels(b.bids[:0])
		case "a":
			b.asks = r.Levels(b.asks[:0])
		}
	}
}

func depthMessage(t testing.TB) []byte {
	for _, line := range lines(t, "linear.jsonl") {
		if bytes.HasPrefix(line, []byte(`{"stream":"btcusdt@depth@100ms"`)) {
			// 30 levels a side, as in the middle of a quiet day.
			level := []byte(`"b":[`)
			return bytes.Replace(line, level, append(level, strings.Repeat(`["47247.40","2.409"],`, 58)...), 1)
		}
	}
	t.Fatal("no sample")
	return nil
}

func TestNoAllocations(t *testing.T) {
	msg := depthMessage(t)
	var r Reader
	var b book
	read := func() {
		m, err := r.Message(msg)
		if err != nil {
			t.Fatal(err)
		}
		r.Reset(m.Data)
		b.read(&r)
		if err := r.End(); err != nil {
			t.Fatal(err)
		}
	}
	read()
	if n := testing.AllocsPerRun(100, read); n > 0 {
		t.Errorf("%v allocations a message", n)
	}
	if len(b.bids) != 60 || b.first == 0 || b.last <= b.first || b.prev >= b.first || b.event < b.trade {
		t.Errorf("%+v", b)
	}
}

func BenchmarkDepth(b *testing.B) {
	msg := depthMessage(b)
	b.SetBytes(int64(len(msg)))
	b.ReportAllocs()
	var r Reader
	var d book
	for b.Loop() {
		m, err := r.Message(msg)
		if err != nil {
			b.Fatal(err)
		}
		r.Reset(m.Data)
		d.read(&r)
		if err := r.End(); err != nil {
			b.Fatal(err)
		}
	}
}

func FuzzEvent(f *testing.F) {
	for _, name := range []string{"spot.jsonl", "linear.jsonl"} {
		for _, line := range lines(f, name) {
			f.Add(line)
		}
	}
	for _, s := range []string{
		`{"stream":"a","data":1}`, `{"stream":"a","data":1,"more":2}`, `{"stream":"a\u0062","data":1}`, `{"stream":"a","data":}`,
		`{"stream":"a","data":1`, `{"stream":"`, `{"stream":"a"}`, `{"stream": "a","data":1}`, `{"data":1,"stream":"a"}`, `{"result":null,"id":1}`,
		`{"stream":"a","data":[1]}`, `{"stream":"a","data":1} `, `[]`, ``,
	} {
		f.Add([]byte(s))
	}
	var r Reader
	f.Fuzz(func(t *testing.T, msg []byte) {
		stream, data, ok := Event(msg)
		if !ok || !jsontext.Value(data).IsValid(jsontext.AllowDuplicateNames(true), jsontext.AllowInvalidUTF8(true)) {
			return
		}
		if m, err := r.Message(msg); err == nil && (m.Answer || string(m.Stream) != string(stream) || string(m.Data) != string(bytes.TrimSpace(data))) {
			t.Errorf("%s: %q and %q, want %+v", msg, stream, data, m)
		}
	})
}
