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

package futures

import (
	"context"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pequin/exmd/internal/binance/internal/poll"
	"github.com/pequin/exmd/internal/journal"
	"github.com/pequin/exmd/internal/market"
	"github.com/pequin/exmd/internal/stamp"
)

const (
	hour = stamp.Time(time.Hour)

	mostFundings = 1000

	// fewMissing is how many contracts are asked for one by one if the reply
	// for all has left them out.
	fewMissing = 20
)

// paid is when to ask for the payments of an hour, until all are there.
var paid = []time.Duration{time.Second, 5 * time.Second, 15 * time.Second, 60 * time.Second, 150 * time.Second, 10 * time.Minute, 30 * time.Minute}

const (
	// settling is how long after the hour more may come, although all have paid:
	// contracts about shares sometimes pay twice, the second time after a second.
	settling = stamp.Time(15 * time.Second)

	// alone is from when on contracts are asked for one by one.
	alone = stamp.Time(150 * time.Second)
)

// schedule is which contracts pay funding when, by their marks.
type schedule struct {
	mu   sync.Mutex
	next map[string]stamp.Time
	due  map[stamp.Time]map[string]bool
}

func (s *schedule) mark(x *market.Mark) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.due == nil {
		s.next, s.due = map[string]stamp.Time{}, map[stamp.Time]map[string]bool{}
	}
	before := s.next[x.Symbol]
	if x.NextFunding == before || x.NextFunding == 0 {
		return
	}
	if x.Event < before {
		delete(s.due[before], x.Symbol) // another interval, and not a payment
	}
	s.next[x.Symbol] = x.NextFunding
	if s.due[x.NextFunding] == nil {
		s.due[x.NextFunding] = map[string]bool{}
		for t := range s.due {
			if t < x.NextFunding-stamp.Time(day) {
				delete(s.due, t)
			}
		}
	}
	s.due[x.NextFunding][x.Symbol] = true
}

// at reports whether a contract is to pay at a time.
func (s *schedule) at(symbol string, t stamp.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.due[t][symbol]
}

// payment is what tells one from another: a contract may have two in an hour.
type payment struct {
	symbol, kind string
	at           stamp.Time
}

// special is the Type of a payment that comes on top of the regular one, so that
// the regular one is still to be waited for.
const special = "Special"

// payments is the funding of one market.
type payments struct {
	poll    *Poll
	inverse bool
	row     *poll.Row
	turns   poll.Turns
	listed  atomic.Pointer[[]Symbol] // all that are traded

	given map[payment]bool      // the payments that have been given out, as far back as may be asked for again
	begun map[string]bool       // the contracts of COIN-M that have been asked for
	paid  map[string]stamp.Time // the newest payment of a contract, special ones aside

	covered stamp.Time // the last hour that has been asked about
	done    stamp.Time // the last hour with nothing left to ask for
}

func newPayments(p *Poll, inverse bool) *payments {
	return &payments{poll: p, inverse: inverse, turns: p.turns(), given: map[payment]bool{}, begun: map[string]bool{}, paid: map[string]stamp.Time{}}
}

// fresh returns the contracts of COIN-M that have not been asked for yet: there,
// each has to be asked for by itself.
func (f *payments) fresh() (symbols []string) {
	if !f.inverse {
		return nil
	}
	for name, c := range *f.poll.contracts.Load() {
		if !f.begun[name] && c.inverse && c.perpetual {
			symbols = append(symbols, name)
		}
	}
	slices.Sort(symbols)
	return symbols
}

func (f *payments) plan() poll.Plan {
	now, _ := f.turns.Clock.Now()
	if f.turns.Asked() == 0 || len(f.fresh()) > 0 {
		return poll.Plan{At: time.Now(), Urgent: true}
	}
	at := poll.Round(now, time.Hour)
	if f.done < at {
		if turn := f.turns.After(at, paid...); turn != 0 {
			return poll.Plan{At: f.turns.At(turn), Urgent: true}
		}
	}
	return poll.Plan{At: f.turns.At(at + hour + stamp.Time(paid[0])), Urgent: true}
}

// missing returns the contracts whose payment at a time has not come. If the
// marks have not told of any, none is missing.
func (f *payments) missing(at stamp.Time) (symbols []string) {
	listed := f.listed.Load()
	if listed == nil {
		return nil
	}
	for _, s := range *listed {
		if s.Delivery <= at || f.paid[s.Symbol] >= at || !f.poll.due.at(s.Symbol, at) {
			continue
		}
		if f.inverse && (*f.poll.contracts.Load())[s.Symbol] == nil {
			continue
		}
		symbols = append(symbols, s.Symbol)
	}
	return symbols
}

func (f *payments) ask(ctx context.Context) (func(), error) {
	begin := f.turns.Begin()
	var news []market.Funding
	give := func() {
		if len(news) > 0 {
			f.poll.h.Fundings(news)
		}
	}
	// take keeps those that are new.
	take := func(list []market.Funding) (n int) {
		for _, x := range list {
			k := payment{x.Symbol, x.Type, x.Time}
			if f.given[k] {
				continue
			}
			f.given[k] = true
			if x.Type != special {
				f.paid[x.Symbol] = max(f.paid[x.Symbol], x.Time)
			}
			news = append(news, x)
			n++
		}
		return n
	}
	common := f.poll.common(f.inverse)
	one := func(symbol string, from stamp.Time) error {
		list, err := common.Fundings(ctx, symbol, from, 100)
		if err != nil && !poll.Refused(err) {
			return err
		}
		take(list)
		return nil
	}

	at := poll.Round(begin, time.Hour)
	if f.inverse {
		for _, symbol := range f.fresh() {
			if err := one(symbol, 0); err != nil {
				return give, err
			}
			f.begun[symbol] = true
		}
		if f.turns.Asked() != 0 {
			for _, symbol := range f.missing(at) {
				if err := one(symbol, at); err != nil {
					return give, err
				}
			}
		}
	} else {
		from := stamp.Time(0)
		if f.covered != 0 {
			from = min(at, f.covered) // the hour before once more, and all that was missed if we have slept
		}
		full, err := f.all(ctx, common, from, take)
		if err != nil {
			return give, err
		}
		if left := f.missing(at); f.covered != 0 && (full || begin >= at+alone && len(left) <= fewMissing) {
			for _, symbol := range left {
				if err := one(symbol, at); err != nil {
					return give, err
				}
			}
		}
	}
	if f.covered == 0 && begin >= at+alone {
		f.done = at // the last hour was in the first reply
	}
	if at > f.covered {
		// Nothing before this hour is asked for any more.
		maps.DeleteFunc(f.given, func(k payment, _ bool) bool { return k.at < at })
	}
	f.covered = at
	f.turns.Done(begin)
	left := f.missing(at)
	switch last := at + stamp.Time(paid[len(paid)-1]); {
	case begin >= last && len(left) > 0:
		f.poll.log.Warn(journal.Missing, "what", "fundings", "at", at.Time(), "count", len(left), "symbols", left[:min(len(left), 10)])
		f.done = at
	case begin >= last, begin >= at+settling && len(left) == 0 && f.told(at):
		f.done = at
	}
	return give, nil
}

// told reports whether the marks have told of any payment at a time.
func (f *payments) told(at stamp.Time) bool {
	f.poll.due.mu.Lock()
	defer f.poll.due.mu.Unlock()
	return len(f.poll.due.due[at]) > 0
}

// all asks for the payments of all contracts from a time on. full: there are
// more than a reply holds, and they have the same time, so that some can only be
// asked for one by one.
func (f *payments) all(ctx context.Context, c Common, from stamp.Time, take func([]market.Funding) int) (full bool, err error) {
	for {
		list, err := c.Fundings(ctx, "", from, mostFundings)
		if err != nil {
			return false, err
		}
		n := take(list)
		if from == 0 || len(list) < mostFundings {
			return false, nil
		}
		if n == 0 {
			return true, nil
		}
		from = list[len(list)-1].Time
	}
}

// delivery is one that is to come.
type delivery struct {
	pair key
	at   stamp.Time
}

const (
	settled      = stamp.Time(time.Minute)
	settledAgain = stamp.Time(30 * time.Second)
	settledNever = hour
)

// deliveries is the prices that quarterly contracts are settled at.
type deliveries struct {
	poll  *Poll
	row   *poll.Row
	turns poll.Turns

	mu      sync.Mutex
	waiting map[delivery]bool // true: its price has come
}

// expect tells which are to come. Those that are not among them any more are
// kept if their time is near or has come.
func (d *deliveries) expect(all []delivery) {
	now, _ := d.turns.Clock.Now()
	d.mu.Lock()
	for x := range d.waiting {
		if x.at > now+hour && !slices.Contains(all, x) || x.at < now-2*hour {
			delete(d.waiting, x)
		}
	}
	for _, x := range all {
		if _, ok := d.waiting[x]; !ok && x.at > now-2*hour {
			d.waiting[x] = false
		}
	}
	d.mu.Unlock()
	d.row.Wake()
}

// next returns when to ask for the price of a delivery.
func (d *deliveries) next(x delivery) stamp.Time {
	if at := d.turns.After(x.at, time.Duration(settled)); at != 0 {
		return at
	}
	return d.turns.Asked() + settledAgain
}

func (d *deliveries) plan() poll.Plan {
	d.mu.Lock()
	defer d.mu.Unlock()
	var first stamp.Time
	for x, done := range d.waiting {
		if !done {
			first = poll.First(first, d.next(x))
		}
	}
	return poll.Plan{At: d.turns.At(first), Urgent: true}
}

func (d *deliveries) ask(ctx context.Context) (func(), error) {
	begin := d.turns.Begin()
	var due []delivery
	d.mu.Lock()
	for x, done := range d.waiting {
		if !done && d.next(x) <= begin {
			due = append(due, x)
		}
	}
	d.mu.Unlock()
	var news []market.Delivery
	give := func() {
		if len(news) > 0 {
			d.poll.h.Deliveries(news)
		}
	}
	for _, x := range due {
		list, err := d.poll.common(x.pair.inverse).Deliveries(ctx, x.pair.name)
		if err != nil && !poll.Refused(err) {
			return give, err
		}
		i := slices.IndexFunc(list, func(p market.Delivery) bool { return p.Time == x.at })
		if i < 0 && begin < x.at+settledNever {
			continue
		}
		if i >= 0 {
			news = append(news, list[i])
		} else {
			d.poll.log.Warn(journal.Missing, "what", "delivery", "at", x.at.Time(), "symbols", x.pair.name)
		}
		d.mu.Lock()
		d.waiting[x] = true
		d.mu.Unlock()
	}
	d.turns.Done(begin)
	return give, nil
}
