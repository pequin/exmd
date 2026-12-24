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

package poll

import (
	"context"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/binance/internal/spot/internal/fetch"
	"github.com/pequin/exmd/internal/binance/internal/spot/internal/limiter"
	"github.com/pequin/exmd/internal/market"
	"github.com/pequin/exmd/internal/stamp"
)

type venue struct {
	set *pool.Set

	mu    sync.Mutex
	asked []time.Time
	pairs []string
}

func (v *venue) Symbols(ctx context.Context) (all []fetch.Symbol, err error) {
	ticket, err := v.set.Acquire(ctx, pool.Call{Host: limiter.REST, Name: "exchangeInfo"})
	if err != nil {
		return nil, err
	}
	v.mu.Lock()
	v.asked = append(v.asked, time.Now())
	for _, p := range v.pairs {
		all = append(all, fetch.Symbol{Symbol: p})
	}
	v.mu.Unlock()
	time.Sleep(200 * time.Millisecond)
	ticket.Done(pool.Reply{Status: 200, Server: stamp.Time(time.Now().UnixNano()), Unit: time.Millisecond})
	return all, nil
}

// with changes the venue while it works.
func (v *venue) with(f func()) {
	v.mu.Lock()
	defer v.mu.Unlock()
	f()
}

func (v *venue) did(from time.Time) (s []int) {
	v.mu.Lock()
	defer v.mu.Unlock()
	for _, at := range v.asked {
		s = append(s, int(at.Sub(from).Round(time.Second)/time.Second))
	}
	v.asked = nil
	return s
}

func TestPoll(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		set, err := limiter.Open(pool.Config{Log: slog.New(slog.DiscardHandler)})
		if err != nil {
			t.Fatal(err)
		}
		v := &venue{set: set, pairs: []string{"A", "B"}}
		var got [][]fetch.Symbol
		p := Open(Config{Set: set, Client: v, Log: slog.New(slog.DiscardHandler)}, func(all []fetch.Symbol) { got = append(got, all) })
		defer p.Close()
		tick := func(d time.Duration, pairs ...string) {
			for range int(d / time.Second) {
				list := &market.Tickers{}
				for _, s := range pairs {
					list.List = append(list.List, market.Ticker{Symbol: s})
				}
				p.Tickers(list)
				time.Sleep(time.Second)
			}
		}
		begun := time.Now()
		tick(22*time.Minute, "A", "B")
		if s := v.did(begun); !slices.Equal(s, []int{0, 300, 600, 900, 1200}) || len(got) != 1 {
			t.Errorf("asked after %v s, given out %d", s, len(got))
		}

		// A new one, which REST has after 15 seconds.
		at := time.Now()
		tick(15*time.Second, "A", "C")
		v.with(func() { v.pairs = append(v.pairs, "C") })
		tick(100*time.Second, "A", "C")
		if s := v.did(at); !slices.Equal(s, []int{0, 10, 20}) || len(got) != 2 || len(got[1]) != 3 {
			t.Errorf("asked after %v s, given out %d", s, len(got))
		}

		// One that REST never has: not asked for all the time.
		at = begun.Add(26 * time.Minute)
		time.Sleep(time.Until(at))
		v.did(at)
		tick(3*time.Minute+30*time.Second, "A", "X")
		if s := v.did(at); !slices.Equal(s, []int{0, 10, 20, 40}) {
			t.Errorf("asked after %v s", s)
		}
		// After the next turn once more.
		tick(5*time.Minute, "A", "X")
		if s := v.did(at); !slices.Equal(s, []int{240, 241, 251, 261, 281}) {
			t.Errorf("asked after %v s", s)
		}
		// Another one while that is so.
		at = time.Now()
		tick(5*time.Second, "X", "Y")
		if s := v.did(at); !slices.Equal(s, []int{0}) {
			t.Errorf("asked after %v s", s)
		}
	})
}
