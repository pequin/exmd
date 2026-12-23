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

// Package feedtest is for the tests of the packages that tell what the streams
// of a market are.
package feedtest

import (
	"bytes"
	"encoding/json/v2"
	"fmt"
	"maps"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/pequin/dnum"

	"github.com/pequin/exmd/internal/binance/internal/fake"
	"github.com/pequin/exmd/internal/binance/internal/feed"
	"github.com/pequin/exmd/internal/binance/internal/wire"
	"github.com/pequin/exmd/internal/market"
)

// Num is a number of a test.
func Num(t testing.TB, s string) dnum.Decimal {
	t.Helper()
	d, err := dnum.Parse(s)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// Levels makes levels of a price, a size, a price, a size…
func Levels(t testing.TB, texts ...string) (l []market.Level) {
	t.Helper()
	for i := 0; i < len(texts); i += 2 {
		l = append(l, market.Level{Price: Num(t, texts[i]), Size: Num(t, texts[i+1])})
	}
	return l
}

// Samples reads a file of recorded messages: the events by the name of their
// stream, in order.
func Samples(t testing.TB, file string) map[string][]string {
	t.Helper()
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	all := map[string][]string{}
	for line := range bytes.Lines(data) {
		if name, event, ok := wire.Event(bytes.TrimSpace(line)); ok {
			all[string(name)] = append(all[string(name)], string(event))
		}
	}
	return all
}

// Check reads an event into a value that has been used before and compares it.
// It checks what the stream is called, the order, and that the number is found
// without parsing, if the kind has a Key.
func Check[E any](t *testing.T, kind feed.Kind[E], stream, symbol, text string, want E, order feed.Order) {
	t.Helper()
	if text == "" {
		t.Fatalf("no sample of %s", stream)
	}
	if name := strings.ToLower(symbol) + kind.Suffix; name != stream {
		t.Errorf("the stream is called %s, not %s", stream, name)
	}
	var r wire.Reader
	var e E
	for range 2 {
		r.Reset([]byte(text))
		kind.Read(&r, symbol, &e)
		if err := r.End(); err != nil {
			t.Fatalf("%s: %v", stream, err)
		}
		if !reflect.DeepEqual(e, want) {
			t.Errorf("%s:\n%+v, want\n%+v", stream, e, want)
		}
	}
	if o := kind.Order(&e); o != order {
		t.Errorf("%s: order %+v, want %+v", stream, o, order)
	}
	if kind.Key == nil {
		return
	}
	if n, ok := kind.Key([]byte(text)); !ok || n != order.Last || order.Lane != "" {
		t.Errorf("%s: number %d %v, want %d in one lane", stream, n, ok, order.Last)
	}
}

// Missing takes one field after another from an event: none may turn into 0 in
// silence.
func Missing[E any](t *testing.T, kind feed.Kind[E], text string, fields ...string) {
	t.Helper()
	for _, field := range fields {
		broken := strings.Replace(text, `"`+field+`":`, `"renamed":`, 1)
		if broken == text {
			t.Fatalf("%s has no %s", kind.Suffix, field)
		}
		var r wire.Reader
		var e E
		r.Reset([]byte(broken))
		kind.Read(&r, "BTCUSDT", &e)
		if err := r.End(); err == nil {
			t.Errorf("%s without %s: no error", kind.Suffix, field)
		}
	}
}

// Fast checks that reading an event allocates nothing.
func Fast[E any](t *testing.T, kind feed.Kind[E], text string) {
	t.Helper()
	var r wire.Reader
	var e E
	data := []byte(text)
	if n := testing.AllocsPerRun(100, func() {
		r.Reset(data)
		kind.Read(&r, "BTCUSDT", &e)
		if r.End() != nil {
			t.Error("an error")
		}
	}); n > 0 {
		t.Errorf("%s: %v allocations", kind.Suffix, n)
	}
}

// Exchange is a server that sends a few events of every stream it is asked for.
type Exchange struct {
	fake.WebSocket
	t      *testing.T
	events func(stream string, n int) []string

	mu    sync.Mutex
	asked map[string]int
	urls  map[string][]string
}

// NewExchange makes one. events returns what to send when a stream is asked for
// the n-th time, from 0 on; nothing is a mistake. That a connection carries more
// than one type of streams is another.
func NewExchange(t *testing.T, events func(stream string, n int) []string) *Exchange {
	x := &Exchange{t: t, events: events, asked: map[string]int{}, urls: map[string][]string{}}
	mixed := map[*fake.Conn]string{} // what a connection carries
	x.Message = func(c *fake.Conn, msg []byte) {
		var q struct {
			ID     int64    `json:"id"`
			Method string   `json:"method"`
			Params []string `json:"params"`
		}
		if err := json.Unmarshal(msg, &q); err != nil {
			t.Error(err)
		}
		c.Send(fmt.Sprintf(`{"result":null,"id":%d}`, q.ID))
		if q.Method != "SUBSCRIBE" {
			return
		}
		x.mu.Lock()
		defer x.mu.Unlock()
		for _, name := range q.Params {
			kind := name
			if i := strings.IndexByte(name, '@'); i > 0 && name[0] != '!' {
				kind = name[i:]
			}
			if mixed[c] != "" && mixed[c] != kind {
				t.Errorf("%s and %s on one connection", mixed[c], kind)
			}
			mixed[c] = kind
			list := events(name, x.asked[name])
			if len(list) == 0 {
				t.Errorf("a stream %q", name)
			}
			x.asked[name]++
			x.urls[name] = append(x.urls[name], c.URL)
			for _, event := range list {
				c.Send(fmt.Sprintf(`{"stream":%q,"data":%s}`, name, event))
			}
		}
	}
	return x
}

// Asked returns how many times every stream has been asked for.
func (x *Exchange) Asked() map[string]int {
	x.mu.Lock()
	defer x.mu.Unlock()
	return maps.Clone(x.asked)
}

// URLs returns where a stream was asked for, every time.
func (x *Exchange) URLs(stream string) []string {
	x.mu.Lock()
	defer x.mu.Unlock()
	return slices.Clone(x.urls[stream])
}
