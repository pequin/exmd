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

// Package pool keeps the requests of one venue within the rate limits of the
// exchange.
//
// A pool is one counter of the exchange, such as the weight that data-api and
// ws-api share on Spot. It has one or more windows: 6000 of weight a minute,
// 300 000 requests in 5 minutes. The pool lets requests through in order:
//
//  1. the request takes the pool, the others queue up behind it;
//  2. its weight is added to every window; if it does not fit, the request
//     waits for the window to start anew by the clock of the exchange;
//  3. the request goes out, and the next one takes the pool, unless as many are
//     on their way as the file allows: one, or up to ten;
//  4. the reply tells how much is really used.
//
// Replies may come in any order. What is on its way is counted as used on top
// of the highest count that the exchange has told, so the limit holds for any
// number of requests at a time.
//
// Different pools work at the same time. What pools there are, what windows
// they have and what every request costs is data, not code: two files that a
// Set corrects by itself when the exchange changes a weight or a limit.
package pool
