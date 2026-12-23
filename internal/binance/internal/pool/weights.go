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

package pool

import (
	"cmp"
	"encoding/json/v2"
	"fmt"
	"slices"
	"time"
)

// weights is the weights file: the record of every call by host and name.
type weights map[string]map[string]*record

// record is what a call costs. A request costs its weight in Pool and, if the
// pool counts requests, one request. A dial may draw from several pools and has
// Charges instead.
type record struct {
	Pool    string   `json:"pool,omitzero"`
	Weight  *int     `json:"weight,omitzero"` // whatever the size
	Tiers   [][2]int `json:"tiers,omitzero"`  // {size, weight}: up to and including the size
	Each    *int     `json:"each,omitzero"`   // for each symbol, Max at most
	Max     int      `json:"max,omitzero"`
	All     *int     `json:"all,omitzero"` // of a request for all symbols
	Charges []charge `json:"charges,omitzero"`
	Service bool     `json:"service,omitzero"` // goes through a closed pool

	trials map[int]*trial // by the place of the weight in the record
	checks map[int]*check // likewise
}

// check is when a weight is to be measured. That works only for a request that
// goes alone, and in a pool that lets several go at a time it holds up the
// others. So a weight is measured once an hour.
type check struct {
	next  time.Time
	tries int
}

const (
	checkEvery = time.Hour
	checkTries = 5 // some replies do not tell what is used
)

type charge struct {
	Pool        string `json:"pool"`
	Weight      int    `json:"weight,omitzero"`
	Raw         int    `json:"raw,omitzero"`
	Connections int    `json:"connections,omitzero"`
}

// trial is a weight that differs from the file and is not yet certain.
type trial struct {
	seen []int
}

// Places of a weight in a record; from 0 on they are tiers.
const (
	placeAll    = -1
	placeWeight = -2
	placeEach   = -3
	placeMax    = -4
	placeNone   = -5
)

func decodeWeights(data []byte, l limits) (weights, error) {
	var w weights
	if err := json.Unmarshal(data, &w, json.RejectUnknownMembers(true)); err != nil {
		return nil, err
	}
	for host, records := range w {
		for name, r := range records {
			if r == nil {
				return nil, fmt.Errorf("%s/%s: no record", host, name)
			}
			if err := r.prepare(l); err != nil {
				return nil, fmt.Errorf("%s/%s: %w", host, name, err)
			}
		}
	}
	return w, nil
}

// prepare checks a record and puts it in order.
func (r *record) prepare(l limits) error {
	r.trials, r.checks = map[int]*trial{}, map[int]*check{}
	if len(r.Charges) > 0 {
		if r.Pool != "" || r.Weight != nil || r.Tiers != nil || r.Each != nil || r.All != nil {
			return fmt.Errorf("charges with anything else")
		}
		slices.SortFunc(r.Charges, func(a, b charge) int { return cmp.Compare(a.Pool, b.Pool) })
		for i, c := range r.Charges {
			if _, ok := l.Pools[c.Pool]; !ok {
				return fmt.Errorf("no pool %q", c.Pool)
			}
			if i > 0 && r.Charges[i-1].Pool == c.Pool {
				return fmt.Errorf("pool %q twice", c.Pool)
			}
			if min(c.Weight, c.Raw, c.Connections) < 0 {
				return fmt.Errorf("a negative charge")
			}
		}
		return nil
	}

	pool, ok := l.Pools[r.Pool]
	if !ok {
		return fmt.Errorf("no pool %q", r.Pool)
	}
	ways := 0
	for _, way := range []bool{r.Weight != nil, len(r.Tiers) > 0, r.Each != nil} {
		if way {
			ways++
		}
	}
	if ways > 1 || ways == 0 && (r.All != nil || pool.counts(Weight)) {
		return fmt.Errorf("want one of weight, tiers and each")
	}
	for _, n := range []*int{r.Weight, r.Each, r.All, &r.Max} {
		if n != nil && *n < 0 {
			return fmt.Errorf("a negative weight")
		}
	}
	for i, t := range r.Tiers {
		if t[0] <= 0 || t[1] < 0 || i > 0 && t[0] <= r.Tiers[i-1][0] {
			return fmt.Errorf("tiers out of order")
		}
	}
	return nil
}

// charges returns what a call takes from which pools.
func (w weights) charges(call Call) (charges []charge, service bool, err error) {
	r := w[call.Host][call.Name]
	if r == nil {
		return nil, false, fmt.Errorf("pool: the weight of %v is not known", call)
	}
	if len(r.Charges) > 0 {
		return r.Charges, r.Service, nil
	}
	weight, place, ok := r.weight(call.Size)
	if !ok {
		return nil, false, fmt.Errorf("pool: the weight of %v is not known for this size", call)
	}
	if t := r.trials[place]; t != nil {
		// Until it is certain, believe the higher one.
		weight = max(weight, r.scale(place, call.Size, slices.Max(t.seen)))
	}
	return []charge{{Pool: r.Pool, Weight: weight, Raw: 1}}, r.Service, nil
}

// due reports whether the call should go alone, so that its weight can be
// measured.
func (w weights) due(call Call, now time.Time) bool {
	r := w[call.Host][call.Name]
	if len(r.Charges) > 0 {
		return false
	}
	_, place, ok := r.weight(call.Size)
	if !ok || place == placeNone {
		return false
	}
	c := r.checks[place]
	if c == nil {
		c = &check{}
		r.checks[place] = c
	}
	if now.Before(c.next) {
		return false
	}
	if c.tries++; c.tries >= checkTries {
		*c = check{next: now.Add(checkEvery)}
	}
	return true
}

// weight returns the weight for the size and its place in the record.
func (r *record) weight(size int) (weight, place int, ok bool) {
	switch {
	case size == All && r.All != nil:
		return *r.All, placeAll, true
	case size < 0:
		return 0, placeNone, false
	case r.Weight != nil:
		return *r.Weight, placeWeight, true
	case r.Each != nil:
		weight = *r.Each * size
		if r.Max > 0 && weight >= r.Max {
			return r.Max, placeMax, true
		}
		return weight, placeEach, size > 0
	case len(r.Tiers) > 0:
		i := slices.IndexFunc(r.Tiers, func(t [2]int) bool { return size <= t[0] })
		if i < 0 || size == 0 {
			return 0, placeNone, false
		}
		return r.Tiers[i][1], i, true
	default:
		return 0, placeNone, true // the pool does not count weight
	}
}

// scale turns a number of the record into the weight of a request.
func (r *record) scale(place, size, n int) int {
	if place == placeEach {
		return n * size
	}
	return n
}

// measured learns from the weight that the exchange has charged for a call. It
// returns the number in the file before and after; they differ if the file has
// changed.
//
// Requests of other processes can only add to the measured weight. So a lower
// weight than in the file is a fact, and the second equal one is enough, while
// a higher one may be somebody else's: the lowest of three in a row is taken.
func (w weights) measured(call Call, weight int, now time.Time) (before, after int) {
	r := w[call.Host][call.Name]
	if r == nil || len(r.Charges) > 0 {
		return 0, 0
	}
	_, place, ok := r.weight(call.Size)
	if !ok || place == placeNone {
		return 0, 0
	}
	if place == placeEach {
		if weight%call.Size != 0 {
			return 0, 0
		}
		weight /= call.Size
	}
	p := r.at(place)
	old := *p
	r.checks[place] = &check{next: now.Add(checkEvery)}
	if weight == old {
		delete(r.trials, place)
		return old, old
	}
	t := r.trials[place]
	if t == nil || (t.seen[0] < old) != (weight < old) {
		t = &trial{}
		r.trials[place] = t
	}
	t.seen = append(t.seen, weight)
	n := len(t.seen)
	switch {
	case weight < old && n >= 2 && t.seen[n-2] == weight:
		*p = weight
	case weight > old && n >= 3:
		*p = slices.Min(t.seen[n-3:])
	default:
		r.checks[place] = &check{} // look again at once
		return old, old
	}
	delete(r.trials, place)
	return old, *p
}

func (r *record) at(place int) *int {
	switch place {
	case placeAll:
		return r.All
	case placeWeight:
		return r.Weight
	case placeEach:
		return r.Each
	case placeMax:
		return &r.Max
	default:
		return &r.Tiers[place][1]
	}
}
