// Copyright 2026 Vasiliy Vdovin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package venuetest checks a whole venue against an exchange that trades by
// itself. An Exchange has symbols; each has trades and an order book that change
// all the time. How it writes them down is up to the test of the venue. A Keeper
// goes by nothing but what the venue gives out, keeps the books and counts the
// trades, and compares them with those of the Exchange.
package venuetest

import (
	"bytes"
	"cmp"
	"encoding/json/v2"
	"fmt"
	"maps"
	"math/rand/v2"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pequin/dnum"

	"github.com/pequin/exmd/internal/binance/internal/fake"
	"github.com/pequin/exmd/internal/market"
	"github.com/pequin/exmd/internal/stamp"
)

// Log is a log that may be read while it is written.
type Log struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *Log) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *Log) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// Number is a decimal number of a test.
func Number(n int) dnum.Decimal {
	d, err := dnum.Parse(fmt.Sprint(n))
	if err != nil {
		panic(err) // there is no such number
	}
	return d
}

// Now is the time.
func Now() stamp.Time { return stamp.Time(time.Now().UnixNano()) }

// Style is how an exchange writes things down.
type Style struct {
	Prev bool // a Diff tells the last number of the one before it, and the numbers have holes

	Trade func(t *market.Trade) (stream, text string)
	Diff  func(d *market.Diff) (stream, text string)
	Agg   func(a *market.AggTrade) (stream, text string)       // nil: there are none
	Copy  func(d *market.Diff) (streams []string, text string) // the changes once more in other streams; nil: there are none
}

// Exchange is the exchange. Its fields are set before the first connection.
type Exchange struct {
	Style  Style
	Stream fake.WebSocket // of the streams
	API    fake.WebSocket // of WS-API
	REST   fake.HTTP

	// Answer answers a request of REST, "/api/v3/depth", or of WS-API, "depth". A
	// status of 0 is taken for 200. It is called under the lock.
	Answer func(path string, get func(name string) string) (status int, body string)
	Limits string // the rateLimits of a reply of WS-API

	t *testing.T

	mu        sync.Mutex
	r         *rand.Rand
	symbols   map[string]*Symbol
	listeners map[string]map[*fake.Conn]bool
	asked     map[string]int
	fails     func(path string) bool
	silent    map[string]bool // streams, by what follows the symbol
	halted    map[string]bool // symbols that are not in the list for now
}

// Symbol is a symbol of the exchange. Its fields are read under the lock.
type Symbol struct {
	Name   string
	Trades []market.Trade
	Aggs   []market.AggTrade
	Hidden map[int64]bool // trades that were not sent
	past   []state
	from   int64 // the first trade
	sent   int64 // the last change that was told of
}

// state is an order book at some moment.
type state struct {
	last int64
	bids map[dnum.Decimal]dnum.Decimal
	at   stamp.Time
}

// New makes an exchange without symbols.
func New(t *testing.T, seed uint64, style Style) *Exchange {
	x := &Exchange{Style: style, t: t, r: rand.New(rand.NewPCG(seed, 77)), symbols: map[string]*Symbol{}, listeners: map[string]map[*fake.Conn]bool{}, asked: map[string]int{}, silent: map[string]bool{}, halted: map[string]bool{}}
	x.Stream.Message = x.subscribe
	x.API.Message = x.ask
	x.REST.Handle = func(_, _ int, r *http.Request) fake.Answer {
		status, body := x.answer(r.URL.Path, r.URL.Query().Get)
		return fake.Answer{Status: status, Body: body, Delay: x.delay()}
	}
	return x
}

func (x *Exchange) delay() time.Duration {
	x.mu.Lock()
	defer x.mu.Unlock()
	return time.Duration(20+x.r.IntN(100)) * time.Millisecond
}

func (x *Exchange) answer(path string, get func(string) string) (status int, body string) {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.asked[path[strings.LastIndexByte(path, '/')+1:]]++
	if x.fails != nil && x.fails(path) {
		return 503, "no"
	}
	if status, body = x.Answer(path, get); status == 0 {
		status = 200
	}
	return status, body
}

func (x *Exchange) subscribe(c *fake.Conn, msg []byte) {
	var q struct {
		ID     int64    `json:"id"`
		Method string   `json:"method"`
		Params []string `json:"params"`
	}
	if err := json.Unmarshal(msg, &q); err != nil {
		x.t.Error(err)
	}
	x.mu.Lock()
	if q.Method == "LIST_SUBSCRIPTIONS" {
		names := []string{}
		for name, l := range x.listeners {
			if l[c] {
				names = append(names, name)
			}
		}
		x.mu.Unlock()
		c.Send(fmt.Sprintf(`{"result":%s,"id":%d}`, Join(names, func(s *string) string { return fmt.Sprintf("%q", *s) }), q.ID))
		return
	}
	for _, name := range q.Params {
		if x.listeners[name] == nil {
			x.listeners[name] = map[*fake.Conn]bool{}
		}
		if q.Method == "SUBSCRIBE" {
			x.listeners[name][c] = true
		} else {
			delete(x.listeners[name], c)
		}
	}
	x.mu.Unlock()
	c.Send(fmt.Sprintf(`{"result":null,"id":%d}`, q.ID))
}

func (x *Exchange) ask(c *fake.Conn, msg []byte) {
	var q struct {
		ID     int64          `json:"id"`
		Method string         `json:"method"`
		Params map[string]any `json:"params"`
	}
	if err := json.Unmarshal(msg, &q); err != nil {
		x.t.Error(err)
	}
	get := func(name string) string {
		switch v := q.Params[name].(type) {
		case nil:
			return ""
		case float64:
			return fmt.Sprintf("%.0f", v)
		default:
			return fmt.Sprint(v)
		}
	}
	status, body := x.answer(q.Method, get)
	time.AfterFunc(x.delay(), func() {
		if status != 200 {
			c.Send(fmt.Sprintf(`{"id":%d,"status":%d,"error":{"code":-1,"msg":"no"}%s}`, q.ID, status, x.Limits))
			return
		}
		c.Send(fmt.Sprintf(`{"id":%d,"status":200,"result":%s%s}`, q.ID, body, x.Limits))
	})
}

// Send sends an event to all who listen to a stream.
func (x *Exchange) Send(stream, text string) {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.send(stream, text)
}

func (x *Exchange) send(stream, text string) {
	if _, kind, _ := strings.Cut(stream, "@"); x.silent[kind] {
		return
	}
	for c := range x.listeners[stream] {
		if !c.Alive() {
			delete(x.listeners[stream], c)
			continue
		}
		c.Send(fmt.Sprintf(`{"stream":%q,"data":%s}`, stream, text))
	}
}

// Silence stops the streams of a kind, "trade", though the connections go on, or
// starts them again.
func (x *Exchange) Silence(kind string, on bool) {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.silent[kind] = on
}

// Fail sets which requests fail; nil: none.
func (x *Exchange) Fail(which func(path string) bool) {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.fails = which
}

// Asked returns how many requests there have been by the last part of the path,
// since the last call.
func (x *Exchange) Asked() map[string]int {
	x.mu.Lock()
	defer x.mu.Unlock()
	asked := x.asked
	x.asked = map[string]int{}
	return asked
}

// Listened returns whether somebody listens to a stream.
func (x *Exchange) Listened(stream string) bool {
	x.mu.Lock()
	defer x.mu.Unlock()
	for c := range x.listeners[stream] {
		if c.Alive() {
			return true
		}
	}
	return false
}

// Cut breaks all connections of the streams at once.
func (x *Exchange) Cut() {
	for _, c := range x.Stream.Conns() {
		if c.Alive() {
			c.Break()
		}
	}
}

// List adds a symbol whose next trade has this number.
func (x *Exchange) List(name string, first int64) *Symbol {
	x.mu.Lock()
	defer x.mu.Unlock()
	s := &Symbol{Name: name, from: first, Hidden: map[int64]bool{}, past: []state{{1000, map[dnum.Decimal]dnum.Decimal{}, Now()}}, sent: 1000}
	x.symbols[name] = s
	return s
}

// Delist takes a symbol away.
func (x *Exchange) Delist(name string) {
	x.mu.Lock()
	defer x.mu.Unlock()
	delete(x.symbols, name)
}

// Halt takes a symbol from the list for a while, or puts it back.
func (x *Exchange) Halt(name string, on bool) {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.halted[name] = on
}

// Names returns the symbols in the list. The lock must be held, as in Answer.
func (x *Exchange) Names() []string {
	names := slices.Sorted(maps.Keys(x.symbols))
	return slices.DeleteFunc(names, func(name string) bool { return x.halted[name] })
}

// Symbol returns a symbol. The lock must be held, as in Answer.
func (x *Exchange) Symbol(name string) *Symbol { return x.symbols[name] }

// Recent returns the last trades. The lock must be held.
func (s *Symbol) Recent(n int) []market.Trade { return s.Trades[max(0, len(s.Trades)-n):] }

// Since returns the trades from a number on. The lock must be held.
func (s *Symbol) Since(from int64, n int) []market.Trade {
	i := min(max(0, int(from-s.from)), len(s.Trades))
	return s.Trades[i:min(len(s.Trades), i+n)]
}

// Trade makes trades, all of one order. hidden: the stream does not tell.
func (x *Exchange) Trade(name string, n int, hidden bool) {
	x.mu.Lock()
	defer x.mu.Unlock()
	s := x.symbols[name]
	if s == nil {
		return
	}
	a := market.AggTrade{Symbol: name, ID: int64(len(s.Aggs)) + 1, Price: Number(500), Taker: market.Buy, Time: Now(), Event: Now()}
	for i := range n {
		t := market.Trade{Symbol: name, ID: s.from + int64(len(s.Trades)), Price: a.Price, Size: Number(1), Taker: market.Buy, Time: Now(), Event: Now()}
		if i == 0 {
			a.First = t.ID
		}
		a.Last = t.ID
		s.Trades = append(s.Trades, t)
		if hidden {
			s.Hidden[t.ID] = true
			continue
		}
		x.send(x.Style.Trade(&t))
	}
	a.Size = Number(n)
	a.Shown = a.Size
	s.Aggs = append(s.Aggs, a)
	if x.Style.Agg != nil && !hidden {
		x.send(x.Style.Agg(&a))
	}
}

// Change changes an order book.
func (x *Exchange) Change(name string) {
	x.mu.Lock()
	defer x.mu.Unlock()
	s := x.symbols[name]
	if s == nil {
		return
	}
	last := s.past[len(s.past)-1]
	d := &market.Diff{Symbol: name, First: last.last + 1, Time: Now(), Event: Now()}
	if x.Style.Prev {
		d.Prev = last.last
		d.First += x.r.Int64N(3)
	}
	d.Last = d.First + x.r.Int64N(4)
	next := state{d.Last, maps.Clone(last.bids), Now()}
	for _, p := range x.r.Perm(20)[:1+x.r.IntN(3)] {
		l := market.Level{Price: Number(100 + p), Size: Number(x.r.IntN(4))}
		d.Bids = append(d.Bids, l)
		if l.Size.Sign() == 0 {
			delete(next.bids, l.Price)
		} else {
			next.bids[l.Price] = l.Size
		}
	}
	s.past = append(s.past, next)
	x.send(x.Style.Diff(d))
	if x.Style.Copy != nil {
		names, text := x.Style.Copy(d)
		for _, name := range names {
			x.send(name, text)
		}
	}
}

// Book returns the order book, sometimes as it was a moment ago: that server is
// late. The lock must be held.
func (x *Exchange) Book(name string) *market.Book {
	s := x.symbols[name]
	i := len(s.past) - 1
	if x.r.IntN(4) == 0 {
		late := stamp.Time(x.r.IntN(800)) * stamp.Time(time.Millisecond)
		for i > 0 && s.past[i].at > Now()-late {
			i--
		}
	}
	b := &market.Book{Symbol: name, Last: s.past[i].last, Time: s.past[i].at, Event: Now()}
	for p, n := range s.past[i].bids {
		b.Bids = append(b.Bids, market.Level{Price: p, Size: n})
	}
	slices.SortFunc(b.Bids, func(a, b market.Level) int { return b.Price.Cmp(a.Price) })
	return b
}

// Inside calls f under the lock.
func (x *Exchange) Inside(f func()) {
	x.mu.Lock()
	defer x.mu.Unlock()
	f()
}

// Run trades for so long: on average every step there is a trade and a change of
// a book of every symbol.
func (x *Exchange) Run(d, step time.Duration) {
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(step) {
		x.mu.Lock()
		names := x.Names()
		x.mu.Unlock()
		for _, name := range names {
			x.mu.Lock()
			trade, change, n := x.r.IntN(2) == 0, x.r.IntN(2) == 0, 1+x.r.IntN(3)
			x.mu.Unlock()
			if trade {
				x.Trade(name, n, false)
			}
			if change {
				x.Change(name)
			}
		}
	}
}

// Levels writes levels as the exchange does.
func Levels(l []market.Level) string {
	var b strings.Builder
	b.WriteByte('[')
	for i := range l {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `["%v","%v"]`, l[i].Price, l[i].Size)
	}
	b.WriteByte(']')
	return b.String()
}

// Join writes a list, element by element.
func Join[T any](l []T, f func(x *T) string) string {
	all := make([]string, len(l))
	for i := range l {
		all[i] = f(&l[i])
	}
	return "[" + strings.Join(all, ",") + "]"
}

// Keeper is a user of a venue who goes by the rules. Its functions are for the
// Handler.
type Keeper struct {
	x    *Exchange
	mu   sync.Mutex
	from map[string]int64 // the first trade that is expected
	all  map[string]*kept
	n    struct{ books, checks, refills, gaps, unsent int }
}

type kept struct {
	count  map[int64]int
	lost   map[int64]bool
	agg    map[int64]bool // came in an AggTrade
	unsent map[int64]bool
	open   map[int64]int64 // gaps of trades
	good   bool
	last   int64
	bids   map[dnum.Decimal]dnum.Decimal
}

// Keep makes a Keeper.
func (x *Exchange) Keep() *Keeper { return &Keeper{x: x, all: map[string]*kept{}} }

func (k *Keeper) of(symbol string) *kept {
	n := k.all[symbol]
	if n == nil {
		n = &kept{count: map[int64]int{}, lost: map[int64]bool{}, agg: map[int64]bool{}, unsent: map[int64]bool{}, open: map[int64]int64{}}
		k.all[symbol] = n
	}
	return n
}

// Trade is for Handler.Trades.
func (k *Keeper) Trade(t *market.Trade) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.of(t.Symbol).count[t.ID]++
}

// Agg is for Handler.Agg.
func (k *Keeper) Agg(a *market.AggTrade) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.of(a.Symbol).take(a, a.First-1, a.Last+1)
}

func (n *kept) take(a *market.AggTrade, after, next int64) {
	for id := max(a.First, after+1); id <= a.Last && id < next; id++ {
		n.count[id]++
		n.agg[id] = true
	}
}

// Lost is for a Gap of trades.
func (k *Keeper) Lost(g market.Gap) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.n.gaps++
	if g.Next == 0 {
		k.x.t.Errorf("a Gap of trades that nobody can close: %+v", g)
	}
	k.of(g.Symbol).open[g.After] = g.Next
}

// Refill is for Handler.Refill.
func (k *Keeper) Refill(r *market.Refill) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.n.refills++
	n := k.of(r.Symbol)
	if next, ok := n.open[r.After]; !ok || r.Next > next {
		k.x.t.Errorf("%s: a Refill of %d to %d, the Gap ends at %d", r.Symbol, r.After, r.Next, next)
	} else if delete(n.open, r.After); r.Next < next {
		n.open[r.Next-1] = next
	}
	for i := range r.Agg {
		n.take(&r.Agg[i], r.After, r.Next)
	}
	for i := range r.Trades {
		n.count[r.Trades[i].ID]++
	}
	for id := r.After + 1; id < r.Next; id++ {
		if n.count[id] == 0 {
			n.lost[id] = true
			if !r.Lost {
				k.x.t.Errorf("%s: trade %d is not in the Refill of %d to %d", r.Symbol, id, r.After, r.Next)
			}
		}
		if r.Unsent {
			k.n.unsent++
			n.unsent[id] = true
		}
	}
}

// Diff is for Handler.Diffs.
func (k *Keeper) Diff(d *market.Diff) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if n := k.of(d.Symbol); n.good {
		n.change(k, d)
		k.check(d.Symbol, n)
	}
}

func (n *kept) change(k *Keeper, d *market.Diff) {
	if d.Last <= n.last {
		return
	}
	if d.Prev > n.last || d.Prev == 0 && d.First > n.last+1 {
		k.x.t.Errorf("%s: a change from %d after %d, and no Gap", d.Symbol, d.First, n.last)
	}
	apply(n.bids, d.Bids)
	n.last = d.Last
}

func apply(book map[dnum.Decimal]dnum.Decimal, l []market.Level) {
	for _, x := range l {
		if x.Size.Sign() == 0 {
			delete(book, x.Price)
		} else {
			book[x.Price] = x.Size
		}
	}
}

// Book is for Handler.Book.
func (k *Keeper) Book(b *market.Book, since []market.Diff) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.n.books++
	n := k.of(b.Symbol)
	n.good, n.last, n.bids = true, b.Last, map[dnum.Decimal]dnum.Decimal{}
	apply(n.bids, b.Bids)
	for i := range since {
		n.change(k, &since[i])
	}
	k.check(b.Symbol, n)
}

// Broken is for a Gap of the order book.
func (k *Keeper) Broken(g market.Gap) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.of(g.Symbol).good = false
}

func (k *Keeper) check(symbol string, n *kept) {
	k.x.mu.Lock()
	defer k.x.mu.Unlock()
	s := k.x.symbols[symbol]
	if s == nil {
		return
	}
	i, ok := slices.BinarySearchFunc(s.past, n.last, func(p state, last int64) int { return cmp.Compare(p.last, last) })
	if !ok {
		if n.last != 0 {
			k.x.t.Errorf("%s: a book up to %d, and there is no such", symbol, n.last)
		}
		return
	}
	k.n.checks++
	if !maps.Equal(s.past[i].bids, n.bids) {
		k.x.t.Errorf("%s: the book at %d is %v, want %v", symbol, n.last, n.bids, s.past[i].bids)
	}
}

// Report is what a Keeper has seen.
type Report struct {
	Books, Checks, Refills, Gaps int
	Lost, Agg, Unsent            int
}

// Books checks the order books alone.
func (k *Keeper) Books(what string, names ...string) {
	k.x.t.Helper()
	k.mu.Lock()
	defer k.mu.Unlock()
	k.x.mu.Lock()
	defer k.x.mu.Unlock()
	for _, name := range names {
		k.current(what, name)
	}
}

// current checks that a book is that of now. Both locks are held.
func (k *Keeper) current(what, name string) {
	k.x.t.Helper()
	n, s := k.of(name), k.x.symbols[name]
	if last := s.past[len(s.past)-1].last; !n.good || n.last < last {
		k.x.t.Errorf("%s: %s: the book is up to %d, good %v, want %d", what, name, n.last, n.good, last)
	}
}

// Check checks that nothing is missing: every trade from a number on has come
// once, all gaps are closed, and the book is that of now. from tells the first
// trade of a symbol; those that it does not have are not checked.
func (k *Keeper) Check(what string, from map[string]int64) (r Report) {
	k.x.t.Helper()
	k.mu.Lock()
	defer k.mu.Unlock()
	k.x.mu.Lock()
	defer k.x.mu.Unlock()
	for name, first := range from {
		n, s := k.of(name), k.x.symbols[name]
		bad := 0
		for i := range s.Trades {
			id := s.Trades[i].ID
			c := n.count[id]
			switch {
			case id < first && c > 0, id >= first && c != 1 && !(c == 0 && n.lost[id]):
				if bad++; bad < 5 {
					k.x.t.Errorf("%s: %s: trade %d of %d to %d has come %d times", what, name, id, first, s.Trades[len(s.Trades)-1].ID, c)
				}
			}
			if n.unsent[id] && !s.Hidden[id] {
				k.x.t.Errorf("%s: %s: trade %d was sent, and we say it was not", what, name, id)
			}
		}
		if len(n.open) > 0 {
			k.x.t.Errorf("%s: %s: open gaps %v", what, name, n.open)
		}
		k.current(what, name)
		r.Lost += len(n.lost)
		r.Agg += len(n.agg)
	}
	r.Books, r.Checks, r.Refills, r.Gaps, r.Unsent = k.n.books, k.n.checks, k.n.refills, k.n.gaps, k.n.unsent
	return r
}
