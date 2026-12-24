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

// Package futures asks REST again and again for what the streams of futures do
package futures

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pequin/exmd/internal/binance/internal/wire"
	"github.com/pequin/exmd/internal/market"
	"github.com/pequin/exmd/internal/stamp"
)

// pay makes the contracts pay every hour, and lets the marks tell so until ctx
// of the test ends.
func (v *venue) pay(p *Poll, hours int, symbols ...string) {
	first := v.now() - v.now()%hour + hour
	v.mu.Lock()
	for h := range hours {
		for i, s := range symbols {
			v.paid = append(v.paid, market.Funding{Symbol: s, Time: first + stamp.Time(h)*hour + stamp.Time(1+i%2)*stamp.Time(time.Millisecond)})
		}
	}
	slices.SortStableFunc(v.paid, func(a, b market.Funding) int { return int(a.Time - b.Time) })
	v.mu.Unlock()
	go func() {
		for v.t.Context().Err() == nil && v.now() < first+stamp.Time(hours)*hour {
			m := &market.Marks{Event: v.now()}
			for _, s := range symbols {
				x := market.Mark{Symbol: s, Event: v.now(), NextFunding: v.now() - v.now()%hour + hour}
				if strings.HasSuffix(s, "_PERP") {
					p.Mark(&x)
				} else {
					m.List = append(m.List, x)
				}
			}
			p.Marks(m)
			select {
			case <-time.After(time.Second):
			case <-v.t.Context().Done():
			}
		}
	}()
}

func names(all [][]market.Funding) (s []string) {
	for _, list := range all {
		for _, f := range list {
			s = append(s, f.Symbol)
		}
	}
	slices.Sort(s)
	return s
}

// TestFundings: asked for until all are there, and those that stay away one by
// one.
func TestFundings(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := newVenue(t)
		v.contract[0], v.contract[1] = many(4), []Symbol{perpetual("BTCUSD_PERP", "BTCUSD"), perpetual("ETHUSD_PERP", "ETHUSD")}
		v.paid = []market.Funding{{Symbol: "C0USDT", Time: v.now() - 8*hour}, {Symbol: "BTCUSD_PERP", Time: v.now() - 8*hour}}
		time.Sleep(time.Second)
		var got box[[]market.Funding]
		p := v.open(Handler{Fundings: got.put})
		defer p.Close()
		time.Sleep(time.Second)
		p.Follow(nil, v.contract[1][:1]) // USDⓈ-M comes whether followed or not
		time.Sleep(time.Second)
		if all, _ := got.take(); !slices.Equal(names(all), []string{"BTCUSD_PERP", "C0USDT"}) {
			t.Error("at the beginning", all)
		}

		// C3 is delisted at this hour and gets nothing.
		v.with(func() { v.contract[0][3].Delivery = v.now() - v.now()%hour + hour })
		time.Sleep(6 * time.Minute)
		v.did("")
		v.pay(p, 5, "C0USDT", "C1USDT", "C2USDT", "C3USDT", "BTCUSD_PERP", "ETHUSD_PERP", "ENDEDUSDT")
		v.with(func() {
			v.paid = slices.DeleteFunc(v.paid, func(f market.Funding) bool { return f.Symbol == "C3USDT" })
		})
		at := v.until(time.Hour, 50*time.Minute)
		requests := v.did("fundingRate")
		if s := seconds(requests, at); !slices.Equal(s, []int{1, 1, 5, 15}) {
			t.Errorf("asked after %v s: %v", s, requests)
		}
		if all, _ := got.take(); !slices.Equal(names(all), []string{"BTCUSD_PERP", "C0USDT", "C1USDT", "C2USDT", "ENDEDUSDT"}) {
			t.Error(names(all))
		}

		// One comes late, and one after two minutes only for those who ask for
		// it by name.
		v.with(func() { v.paidLate["C1USDT"], v.paidLate["BTCUSD_PERP"] = 10*time.Second, 100*time.Second })
		at = v.until(time.Hour, 50*time.Minute)
		byName := map[string][]int{}
		for _, a := range v.did("fundingRate") {
			byName[a.name] = append(byName[a.name], seconds([]asked{a}, at)...)
		}
		if !slices.Equal(byName["fundingRate"], []int{1, 5, 15}) || !slices.Equal(byName["fundingRate BTCUSD_PERP"], []int{1, 5, 15, 60, 150}) || len(byName) != 2 {
			t.Error(byName)
		}
		if all, _ := got.take(); !slices.Equal(names(all), []string{"BTCUSD_PERP", "C0USDT", "C1USDT", "C2USDT", "ENDEDUSDT"}) {
			t.Error(names(all))
		}

		// It never comes.
		v.with(func() { v.paidLate["C1USDT"], v.paidLate["BTCUSD_PERP"] = 100*time.Hour, 0 })
		at = v.until(time.Hour, 50*time.Minute)
		if s := seconds(v.did("fundingRate C1USDT"), at); !slices.Equal(s, []int{150, 600, 1800}) {
			t.Errorf("asked for by name after %v s", s)
		}
		if n := strings.Count(v.log.String(), "data missing"); n != 1 || !strings.Contains(v.log.String(), "symbols=[C1USDT]") {
			t.Error(v.log.String())
		}
	})
}

// TestFundingsSpecial: a contract pays twice in an hour, and once more so late
// that it is found only in the next hour.
func TestFundingsSpecial(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := newVenue(t)
		v.contract[0] = many(2)
		var got box[[]market.Funding]
		p := v.open(Handler{Fundings: got.put})
		defer p.Close()
		time.Sleep(time.Second)
		v.pay(p, 4, "C0USDT", "C1USDT")
		at := v.until(time.Hour, -time.Minute)
		v.with(func() {
			v.paid = append(v.paid, market.Funding{Symbol: "C0USDT", Time: at + stamp.Time(1002*time.Millisecond), Type: "Special"},
				market.Funding{Symbol: "C1USDT", Time: at + stamp.Time(20*time.Minute), Type: "Special"})
			slices.SortStableFunc(v.paid, func(a, b market.Funding) int { return cmp.Compare(a.Time, b.Time) })
		})
		time.Sleep(2 * time.Minute)
		if all, _ := got.take(); !slices.Equal(names(all), []string{"C0USDT", "C0USDT", "C1USDT"}) {
			t.Error(all)
		}
		time.Sleep(time.Hour)
		if all, _ := got.take(); !slices.Equal(names(all), []string{"C0USDT", "C1USDT", "C1USDT"}) {
			t.Error(all)
		}

		// The special one is there first, and at the same time as a regular one.
		at = v.until(time.Hour, -time.Minute)
		v.with(func() {
			v.paid = slices.DeleteFunc(v.paid, func(f market.Funding) bool { return f.Time >= at })
			v.paid = append(v.paid, market.Funding{Symbol: "C0USDT", Time: at + 1e9, Type: "Special"}, market.Funding{Symbol: "C1USDT", Time: at + 1e6}, market.Funding{Symbol: "C1USDT", Time: at + 1e6, Type: "Special"})
		})
		time.Sleep(time.Minute + 100*time.Second)
		v.with(func() { v.paid = append(v.paid, market.Funding{Symbol: "C0USDT", Time: at + 1e6}) })
		time.Sleep(time.Minute)
		if all, _ := got.take(); !slices.Equal(names(all), []string{"C0USDT", "C0USDT", "C1USDT", "C1USDT"}) {
			t.Error(all)
		}
		if n := len(p.payments[0].given); n > 4 {
			t.Errorf("%d payments are remembered", n)
		}
	})
}

// TestFundingsUntold: without marks nobody knows who pays, so all is tried. But
// not for the hour that was there at the beginning.
func TestFundingsUntold(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := newVenue(t)
		v.contract[0] = many(1)
		time.Sleep(10 * time.Minute)
		p := v.open(Handler{Fundings: func([]market.Funding) {}})
		defer p.Close()
		at := v.until(time.Hour, -time.Minute)
		if n := len(v.did("fundingRate")); n != 1 {
			t.Errorf("%d requests at the beginning", n)
		}
		time.Sleep(50 * time.Minute)
		if s := seconds(v.did("fundingRate"), at); !slices.Equal(s, []int{1, 5, 15, 60, 150, 600, 1800}) {
			t.Errorf("asked after %v s", s)
		}
	})
}

// TestFundingsMany: more in an hour than a reply holds, all at the same time.
func TestFundingsMany(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := newVenue(t)
		v.contract[0] = many(1050)
		symbols := []string{}
		for _, s := range v.contract[0] {
			symbols = append(symbols, s.Symbol)
		}
		var got box[[]market.Funding]
		p := v.open(Handler{Fundings: got.put})
		defer p.Close()
		time.Sleep(time.Second)
		v.pay(p, 1, symbols...)
		for i := range v.paid {
			v.with(func() { v.paid[i].Time = v.paid[0].Time })
		}
		v.until(time.Hour, time.Minute)
		all, _ := got.take()
		if n := names(all); len(n) != 1050 || len(slices.Compact(n)) != 1050 {
			t.Errorf("%d payments, want 1050", len(n))
		}
		if n := len(v.did("fundingRate")); n > 7+1+3+50+2*3 { // the hour that we began in, the beginning, and this one
			t.Errorf("%d requests", n)
		}
	})
}

// TestFundingsSlept: what was paid while nothing worked is asked for later.
func TestFundingsSlept(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := newVenue(t)
		v.contract[0] = many(2)
		var got box[[]market.Funding]
		p := v.open(Handler{Fundings: got.put})
		defer p.Close()
		time.Sleep(time.Second)
		v.pay(p, 6, "C0USDT", "C1USDT")
		v.until(time.Hour, 10*time.Minute)
		got.take()
		v.with(func() { v.fail["fundingRate"] = &wire.Error{Status: 503} })
		time.Sleep(3 * time.Hour)
		v.with(func() { delete(v.fail, "fundingRate") })
		time.Sleep(2 * time.Minute)
		if all, _ := got.take(); len(names(all)) != 6 {
			t.Errorf("%v, want 3 hours of 2", names(all))
		}
	})
}

// TestSchedule: another interval of funding is no payment.
func TestSchedule(t *testing.T) {
	var s schedule
	mark := func(event, next stamp.Time) {
		s.mark(&market.Mark{Symbol: "A", Event: event, NextFunding: next})
		s.mark(&market.Mark{Symbol: "Q", Event: event})
	}
	mark(hour, 8*hour)
	mark(2*hour, 4*hour) // 8 hours have become 4
	mark(4*hour+1, 12*hour)
	mark(12*hour+1, 16*hour)
	for at, want := range map[stamp.Time]bool{4 * hour: true, 8 * hour: false, 12 * hour: true, 16 * hour: true, 20 * hour: false} {
		if s.at("A", at) != want {
			t.Errorf("at %v: %v", at.Time(), !want)
		}
	}
	mark(48*hour, 49*hour)
	if len(s.due) != 1 || s.at("Q", 0) {
		t.Error(slices.Collect(maps.Keys(s.due)))
	}
}

// TestDeliveries: the price of this delivery, not of the last one, also when the
// contract is not listed any more.
func TestDeliveries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := newVenue(t)
		at := v.now() + 10*hour
		quarterly := func(symbol, pair string, at stamp.Time) Symbol {
			return Symbol{Symbol: symbol, Pair: pair, Contract: "CURRENT_QUARTER", Delivery: at}
		}
		all := [2][]Symbol{
			{perpetual("BTCUSDT", "BTCUSDT"), quarterly("BTCUSDT_1", "BTCUSDT", at), quarterly("BTCUSDT_2", "BTCUSDT", at+2000*hour)},
			{quarterly("ETHUSD_1", "ETHUSD", at), quarterly("XRPUSD_1", "XRPUSD", at)},
		}
		v.prices = []market.Delivery{{Pair: "BTCUSDT", Time: at - 2000*hour}}
		var got box[[]market.Delivery]
		p := v.open(Handler{Deliveries: got.put})
		defer p.Close()
		time.Sleep(time.Second)
		p.Follow(all[0], all[1])
		time.Sleep(time.Hour)
		p.Follow(all[0], all[1][:1]) // XRP is not wanted, long before its delivery
		time.Sleep(time.Duration(at-v.now()) - 10*time.Second)
		if n := len(v.did("delivery")); n != 0 {
			t.Errorf("%d requests before it", n)
		}
		p.Follow(all[0][2:], nil) // delisted
		time.Sleep(3 * time.Minute)
		v.with(func() { v.prices = append([]market.Delivery{{Pair: "BTCUSDT", Time: at}}, v.prices...) })
		time.Sleep(20 * time.Minute)
		p.Follow(all[0], all[1][:1]) // an old list
		time.Sleep(100 * time.Minute)
		by := map[string][]int{}
		for _, a := range v.did("delivery") {
			by[a.name] = append(by[a.name], seconds([]asked{a}, at)...)
		}
		if s := by["delivery-price BTCUSDT"]; !slices.Equal(s, []int{60, 90, 120, 150, 180}) {
			t.Errorf("asked after %v s", s)
		}
		if s := by["delivery-price ETHUSD"]; len(s) < 100 || s[len(s)-1] < 3600 || s[len(s)-1] > 3630 {
			t.Errorf("a price that does not come: asked %d times, last after %v s", len(s), s)
		}
		if len(by) != 2 {
			t.Error(by)
		}
		if all, _ := got.take(); len(all) != 1 || len(all[0]) != 1 || all[0][0].Time != at {
			t.Error(all)
		}
		if s := v.log.String(); strings.Count(s, "data missing") != 1 || !strings.Contains(s, "symbols=ETHUSD") {
			t.Error(s)
		}
	})
}

// TestFollow: what is not followed any more is not asked for, and what stays
// keeps what it knows.
func TestFollow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := newVenue(t)
		v.always = true
		all := many(3)
		coins := []Symbol{perpetual("BTCUSD_PERP", "BTCUSD"), {Symbol: "BTCUSD_1", Pair: "BTCUSD", Contract: "NEXT_QUARTER", Delivery: v.now() + 5000*hour}}
		v.contract[0], v.contract[1] = all, coins
		var got box[string]
		p := v.open(Handler{
			Interest: func(o market.OpenInterest) { got.put(o.Symbol) },
			Ratios:   func(r []market.Ratio) { got.put(r[0].Symbol) },
			Index:    func(i *market.Index) { got.put(i.Symbol) },
		})
		defer p.Close()
		count := func() map[string]int {
			n := map[string]int{}
			for _, a := range v.did("") {
				if name := strings.Fields(a.name); len(name) > 1 {
					n[name[1]]++
				}
			}
			return n
		}
		time.Sleep(time.Second)
		p.Follow(all[:2], coins)
		time.Sleep(20 * time.Second)
		if n := count(); fmt.Sprint(n) != "map[BTCUSD:4 BTCUSD_1:1 BTCUSD_PERP:1 C0USDT:5 C1USDT:5]" && fmt.Sprint(n) != "map[BTCUSD:3 BTCUSD_1:1 BTCUSD_PERP:1 C0USDT:5 C1USDT:5]" {
			t.Error(n)
		}
		p.Follow(all[1:], coins[1:])
		time.Sleep(20 * time.Second)
		if n := count(); fmt.Sprint(n) != "map[C2USDT:5]" {
			t.Error(n)
		}
		p.Follow(nil, nil)
		got.take()
		time.Sleep(24 * time.Hour)
		if n := count(); len(n) != 0 {
			t.Error(n)
		}
		if s, _ := got.take(); len(s) != 0 {
			t.Error(s)
		}
		if n := len(p.points) + len(p.parts) + len(*p.contracts.Load()); n != 0 {
			t.Errorf("%d are kept", n)
		}
	})
}

// TestTogether: everything at the same time, for the race detector.
func TestTogether(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := newVenue(t)
		v.contract[0], v.contract[1] = many(20), []Symbol{perpetual("BTCUSD_PERP", "BTCUSD")}
		p := v.open(Handler{
			Linear: func([]Symbol) {}, Inverse: func([]Symbol) {}, Interest: func(market.OpenInterest) {}, Ratios: func([]market.Ratio) {},
			Fundings: func([]market.Funding) {}, Terms: func([]market.FundingTerms) {}, Index: func(*market.Index) {}, Risks: func([]market.Risk) {},
			Insurance: func([]market.InsuranceFund) {}, Sessions: func([]market.Session) {}, Deliveries: func([]market.Delivery) {},
		})
		v.pay(p, 1, "C0USDT", "BTCUSD_PERP")
		var group sync.WaitGroup
		for n := range 4 {
			group.Go(func() {
				for i := range 600 {
					s := v.contract[0][(i+n)%20].Symbol
					v.trade(p, s)
					switch i % 100 {
					case 10 * n:
						p.Follow(v.contract[0][n:], v.contract[1][n%2:])
					case 10*n + 5:
						p.Contract(nil)
						p.Gap(market.Gap{Symbol: s})
					}
					time.Sleep(200 * time.Millisecond)
				}
			})
		}
		group.Wait()
		p.Close()
		n := len(v.asked)
		time.Sleep(time.Hour)
		if len(v.asked) != n || n < 200 {
			t.Errorf("%d requests, then %d", n, len(v.asked)-n)
		}
	})
}
