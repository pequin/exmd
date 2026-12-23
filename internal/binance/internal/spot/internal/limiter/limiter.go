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

// Package limiter is the rate limits of Spot: what the exchange counts, and
// what every request and connection costs. How the limits are kept is in
// package pool; here is only what is different on this venue, as data.
//
// All requests, REST and WS-API, draw from one pool, request: weight a minute
// and requests in 5 minutes. All connections draw from handshake, and one to
// WS-API from both.
package limiter

import (
	_ "embed"

	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/journal"
)

// Hosts, as the files call them.
const (
	REST         = "data-api"    // data-api.binance.vision
	Query        = "ws-api"      // ws-api.binance.com
	Stream       = "data-stream" // data-stream.binance.vision
	SecondStream = "stream"      // stream.binance.com, the same streams
)

var (
	//go:embed weights.json
	weights []byte

	//go:embed limits.json
	limits []byte
)

// Open makes the pools of Spot. It fills in Weights and Limits of cfg.
//
// The pool request is closed until SetLimits(REST, …); until then only time and
// exchangeInfo go through.
func Open(cfg pool.Config) (*pool.Set, error) {
	cfg.Weights, cfg.Limits = weights, limits
	cfg.Log = journal.New(cfg.Log).With(journal.Venue, "spot")
	return pool.Open(cfg)
}
