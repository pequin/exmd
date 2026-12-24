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

// Package limiter is the rate limits of derivatives: USDⓈ-M and COIN-M futures
// and options. What the exchange counts, and what every request and connection
// costs, is here as data; how the limits are kept is in package pool.
//
// The pools do not depend on each other:
//
//   - request: weight of REST of both futures, which share one counter;
//   - options: weight of REST of options;
//   - query: weight of WS-API of USDⓈ-M, not shared with REST, so it can work
//     when request is used up;
//   - ticker, query_ticker: requests that do not count in the pools above. The
//     exchange counts them apart, on every node or connection anew, and does
//     not say what the limit is;
//   - funding, data: requests that have a limit of their number in 5 minutes;
//   - handshake: connections, to any host of streams. The exchange documents no
//     limit; this one is ours, the same as on Spot.
package limiter

import (
	_ "embed"

	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/journal"
)

// Hosts, as the files call them.
const (
	Linear        = "fapi"         // fapi.binance.com
	Inverse       = "dapi"         // dapi.binance.com
	Options       = "eapi"         // eapi.binance.com
	LinearQuery   = "ws-fapi"      // ws-fapi.binance.com
	LinearStream  = "fstream"      // fstream.binance.com, streams of options as well
	InverseStream = "dstream"      // dstream.binance.com
	OptionsStream = "fstream-info" // fstream.binance.info, the second address of the streams of options
)

var (
	//go:embed weights.json
	weights []byte

	//go:embed limits.json
	limits []byte
)

// Open makes the pools of derivatives. It fills in Weights and Limits of cfg.
//
// A pool that the exchange tells the limits of is closed until SetLimits of its
// host; until then only time, exchangeInfo and a dial to it go through.
func Open(cfg pool.Config) (*pool.Set, error) {
	cfg.Weights, cfg.Limits = weights, limits
	cfg.Log = journal.New(cfg.Log).With(journal.Venue, "derivatives")
	return pool.Open(cfg)
}
