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

// Package reply reads those replies of futures that REST and WS-API have in
// common: order books.
package reply

import (
	"fmt"
	"slices"

	"github.com/pequin/exmd/internal/binance/internal/wire"
	"github.com/pequin/exmd/internal/market"
)

// depths is how many levels of an order book the exchange gives.
var depths = []int{5, 10, 20, 50, 100, 500, 1000}

// Levels returns an error if the exchange does not give so many levels.
func Levels(n int) error {
	if !slices.Contains(depths, n) {
		return fmt.Errorf("%w: %d levels, may be %v", wire.ErrArgument, n, depths)
	}
	return nil
}

var bookFields = wire.Need("lastUpdateId", "E", "T", "bids", "asks")

// Book reads an order book of so many levels.
func Book(symbol string, levels int) func(r *wire.Reader) *market.Book {
	return func(r *wire.Reader) *market.Book {
		b := &market.Book{Symbol: symbol}
		for name := range r.Object(bookFields) {
			switch name {
			case "lastUpdateId":
				b.Last = r.Int()
			case "E":
				b.Event = r.Milli()
			case "T":
				b.Time = r.Milli()
			case "bids":
				b.Bids = r.Levels(make([]market.Level, 0, levels))
			case "asks":
				b.Asks = r.Levels(make([]market.Level, 0, levels))
			}
		}
		return b
	}
}
