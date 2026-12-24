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

package spot

import (
	"sync"
	"time"

	"github.com/pequin/exmd/internal/market"
)

// turnover is how much money each pair turns over in a day. It decides only who
// goes first at the beginning.
type turnover struct {
	ready chan struct{} // closed when enough is known, or it has taken too long

	mu     sync.Mutex
	came   int
	timer  *time.Timer
	quotes map[string]string // the currency of the price, by pair
	pairs  map[string]pair
}

type pair struct{ price, volume float64 } // volume in the currency of the price

func newTurnover() *turnover {
	t := &turnover{ready: make(chan struct{}), pairs: map[string]pair{}}
	t.timer = time.AfterFunc(patience, func() { close(t.ready) })
	return t
}

func (t *turnover) learn(all []Symbol) {
	quotes := make(map[string]string, len(all))
	for i := range all {
		quotes[all[i].Symbol] = all[i].Quote
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.quotes = quotes
}

func (t *turnover) take(m *market.Tickers) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := range m.List {
		x := &m.List[i]
		t.pairs[x.Symbol] = pair{x.Last.Float64(), x.QuoteVolume.Float64()}
	}
	if t.came++; t.came == ready && t.timer.Stop() {
		close(t.ready)
	}
}

// of returns the turnover of a pair in dollars, more or less; 0 if it is not
// known.
func (t *turnover) of(symbol string) int64 {
	const dollar = "USDT"
	t.mu.Lock()
	defer t.mu.Unlock()
	v, quote := t.pairs[symbol].volume, t.quotes[symbol]
	if quote == dollar {
		return int64(v)
	}
	if p := t.pairs[quote+dollar].price; p > 0 { // BTC
		return int64(v * p)
	}
	if p := t.pairs[dollar+quote].price; p > 0 { // JPY
		return int64(v / p)
	}
	return int64(v)
}
