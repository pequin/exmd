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

// Package wire reads what Binance sends.
//
// The formats differ by market and by stream: other fields, another meaning or
// type of the same letter, milliseconds here and microseconds there. So wire
// knows no event. It has what is the same everywhere: how to read a value
// (Reader), what an event or a reply is wrapped in (Message, Reply), and how
// the exchange reports errors and rate limits. What the fields of an event are,
// which of them must be there and in what unit its time is, the package of the
// stream or request tells.
package wire

import (
	"bytes"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"iter"
	"log"
	"slices"
	"strconv"

	"github.com/pequin/dnum"

	"github.com/pequin/exmd/internal/market"
	"github.com/pequin/exmd/internal/stamp"
)

var (
	errKind    = errors.New("not the expected type")
	errMissing = errors.New("missing")
	errTwice   = errors.New("twice in one object")
	errMore    = errors.New("data after the end")
	errRead    = errors.New("no value to read here")
)

// FormatError: the message is not what the reader of it expects. Either it is
// damaged, or the exchange has changed the format.
type FormatError struct {
	Path string // where, as a JSON pointer: "/data/b/3/0"
	Err  error
}

func (e *FormatError) Error() string { return fmt.Sprintf("wire: at %q: %v", e.Path, e.Err) }
func (e *FormatError) Unwrap() error { return e.Err }

// Fields is the fields of an object that its reader wants. Make it once, as a
// package variable, with the names in the order the exchange sends them: that
// is the fastest, though any order is read.
type Fields struct {
	names    []string
	required uint64 // a bit for each name
}

const maxFields = 64

// Need returns fields that must be in the object. An object without any of them
// is an error: when the exchange renames a field, it must not turn into 0.
//
// More than 64 names, or a name given twice, is a mistake in the program:
// log.Fatal.
func Need(names ...string) *Fields {
	f := new(Fields).add(names)
	f.required = 1<<len(names) - 1
	return f
}

// May returns f with more fields, which may be absent.
func (f *Fields) May(names ...string) *Fields {
	return f.add(names)
}

func (f *Fields) add(names []string) *Fields {
	all := slices.Concat(f.names, names)
	if len(all) > maxFields {
		log.Fatalf("wire: %d fields, at most %d are possible", len(all), maxFields)
	}
	for i, name := range all {
		if slices.Contains(all[:i], name) {
			log.Fatalf("wire: field %q is given twice", name)
		}
	}
	return &Fields{names: all, required: f.required}
}

// find returns the index of a name, or -1. next is the likely one.
func (f *Fields) find(name []byte, next int) int {
	if next < len(f.names) && f.names[next] == string(name) {
		return next
	}
	for i := range f.names {
		if f.names[i] == string(name) {
			return i
		}
	}
	return -1
}

// Reader reads one JSON message from the beginning to the end. The zero value
// is ready for Reset. One Reader serves any number of messages, one after
// another, and does not allocate memory for them.
//
// After the first error all methods return zero values and all loops end, so
// the error is checked once, with End.
type Reader struct {
	data  []byte
	src   bytes.Reader
	dec   jsontext.Decoder
	err   error
	ready bool // there is a value to read; each is read once
}

// Reset starts reading data. The Reader does not change it, and it must not
// change while it is being read.
func (r *Reader) Reset(data []byte) {
	r.data = data
	r.src.Reset(data)
	// Repeated names are checked by Object, only those that matter.
	r.dec.Reset(&r.src, jsontext.AllowDuplicateNames(true), jsontext.AllowInvalidUTF8(true))
	r.err, r.ready = nil, true
}

// End returns the first error. It is an error if anything follows the value.
func (r *Reader) End() error {
	if r.err == nil {
		if _, err := r.dec.ReadToken(); err != io.EOF {
			r.fail(errMore)
		}
	}
	return r.err
}

func (r *Reader) fail(err error) {
	r.failAt(r.dec.StackPointer(), err)
}

func (r *Reader) failAt(at jsontext.Pointer, err error) {
	if r.err == nil {
		r.err = &FormatError{string(at), err}
	}
	r.ready = false
}

// take marks the value as read.
func (r *Reader) take() bool {
	if r.err == nil && !r.ready {
		r.fail(errRead)
	}
	r.ready = false
	return r.err == nil
}

// value reads the next value as it is: a part of data.
func (r *Reader) value() ([]byte, bool) {
	if !r.take() {
		return nil, false
	}
	return r.next()
}

func (r *Reader) next() ([]byte, bool) {
	v, err := r.dec.ReadValue()
	if err != nil {
		r.fail(err)
		return nil, false
	}
	end := r.dec.InputOffset()
	return r.data[end-int64(len(v)) : end], true
}

// enter reads the bracket that opens an object or an array.
func (r *Reader) enter(bracket jsontext.Kind) bool {
	if !r.take() {
		return false
	}
	if kind := r.dec.PeekKind(); kind != bracket && kind != jsontext.KindInvalid {
		r.fail(errKind)
		return false
	}
	return r.token()
}

// token reads a bracket.
func (r *Reader) token() bool {
	if _, err := r.dec.ReadToken(); err != nil {
		r.fail(err)
	}
	return r.err == nil
}

// skip passes over the value if nobody has read it.
func (r *Reader) skip() {
	if r.err == nil && r.ready {
		if err := r.dec.SkipValue(); err != nil {
			r.fail(err)
		}
	}
	r.ready = false
}

// Object goes over the fields of an object that are in f, in the order of the
// message. The value of the field is read by the body of the loop; if it is
// not, it is skipped, and so are all other fields. The loop may be left early:
// the rest of the object is skipped, but not checked for the fields it needs.
func (r *Reader) Object(f *Fields) iter.Seq[string] {
	return func(yield func(string) bool) { r.object(f, yield) }
}

func (r *Reader) object(f *Fields, yield func(string) bool) {
	if !r.enter(jsontext.KindBeginObject) {
		return
	}
	at := 0
	var seen uint64
	left := false
	for r.err == nil && r.dec.PeekKind() != jsontext.KindEndObject {
		name, ok := r.name()
		if !ok {
			return
		}
		r.ready = true
		if i := f.find(name, at); i >= 0 && !left {
			if seen&(1<<i) != 0 {
				r.fail(errTwice)
				return
			}
			seen |= 1 << i
			at = i + 1
			left = !yield(f.names[i])
		}
		r.skip()
	}
	if r.err != nil {
		return
	}
	if missing := f.required &^ seen; missing != 0 && !left {
		at := r.dec.StackPointer()
		if _, n := r.dec.StackIndex(r.dec.StackDepth()); n > 0 { // at is the last field
			at = at.Parent()
		}
		for i, name := range f.names {
			if missing&(1<<i) != 0 {
				r.failAt(at.AppendToken(name), errMissing)
				return
			}
		}
	}
	r.token()
}

// Array goes over the elements of an array by number. As in Object, the body
// of the loop reads the element or leaves it to be skipped.
func (r *Reader) Array() iter.Seq[int] {
	return func(yield func(int) bool) { r.array(yield) }
}

func (r *Reader) array(yield func(int) bool) {
	if !r.enter(jsontext.KindBeginArray) {
		return
	}
	left := false
	for i := 0; r.err == nil && r.dec.PeekKind() != jsontext.KindEndArray; i++ {
		r.ready = true
		if !left {
			left = !yield(i)
		}
		r.skip()
	}
	if r.err == nil {
		r.token()
	}
}

// Names goes over all fields of an object, whatever they are called: where the
// names are data, such as symbols. As in Object, the body of the loop reads the
// value or leaves it to be skipped.
func (r *Reader) Names() iter.Seq[string] {
	return func(yield func(string) bool) {
		if !r.enter(jsontext.KindBeginObject) {
			return
		}
		left := false
		for r.err == nil && r.dec.PeekKind() != jsontext.KindEndObject {
			name, ok := r.name()
			if !ok {
				return
			}
			r.ready = true
			if !left {
				left = !yield(string(name))
			}
			r.skip()
		}
		if r.err == nil {
			r.token()
		}
	}
}

// name reads the name of a field.
func (r *Reader) name() ([]byte, bool) {
	v, ok := r.next()
	if !ok {
		return nil, false
	}
	return unquote(v), true
}

// unquote returns the contents of a JSON string: a part of data, unless the
// string has escapes.
func unquote(v []byte) []byte {
	if bytes.IndexByte(v, '\\') < 0 {
		return v[1 : len(v)-1]
	}
	// The decoder has checked the string. The only error left is about invalid
	// UTF-8, and that has been replaced.
	s, _ := jsontext.AppendUnquote(nil, v)
	return s
}

// Text reads a string. It is valid as long as the message is.
func (r *Reader) Text() []byte {
	v, ok := r.value()
	if !ok {
		return nil
	}
	if v[0] != '"' {
		r.fail(errKind)
		return nil
	}
	return unquote(v)
}

// OneOf reads a string that is one of names and returns which. Any other is an
// error: it must not be taken for one of them.
func (r *Reader) OneOf(names ...string) int {
	v := r.Text()
	if r.err != nil {
		return 0
	}
	i := slices.Index(names, string(v))
	if i < 0 {
		r.fail(fmt.Errorf("%q is none of %q", v, names))
		return 0
	}
	return i
}

// number reads a number, in quotes or without: Binance sends both.
func (r *Reader) number() ([]byte, bool) {
	v, ok := r.value()
	if ok && v[0] == '"' {
		v = v[1 : len(v)-1]
	}
	return v, ok
}

// Decimal reads a number exactly.
func (r *Reader) Decimal() dnum.Decimal {
	v, ok := r.number()
	return r.decimal(v, ok)
}

// MayDecimal is Decimal for a number that the exchange leaves empty, "", if it
// has none. Then it is 0.
func (r *Reader) MayDecimal() dnum.Decimal {
	v, ok := r.number()
	return r.decimal(v, ok && len(v) > 0)
}

// Rounded reads a number that the exchange has added up in binary, such as
// 0.47000000000000003, and rounds it to so many decimal places. It may be
// written as 1.25E7.
func (r *Reader) Rounded(places int) dnum.Decimal {
	v, ok := r.number()
	if !ok {
		return dnum.Decimal{}
	}
	f, err := strconv.ParseFloat(string(v), 64)
	if err != nil {
		r.fail(errKind)
		return dnum.Decimal{}
	}
	return r.decimal(strconv.AppendFloat(nil, f, 'f', places, 64), true)
}

func (r *Reader) decimal(v []byte, ok bool) dnum.Decimal {
	if !ok {
		return dnum.Decimal{}
	}
	d, err := dnum.Parse(v)
	if err != nil {
		r.fail(err)
	}
	return d
}

// Int reads a whole number.
func (r *Reader) Int() int64 {
	v, ok := r.number()
	if !ok {
		return 0
	}
	n, err := strconv.ParseInt(string(v), 10, 64)
	if err != nil {
		r.fail(errKind)
		return 0
	}
	return n
}

// Milli reads a time in milliseconds.
func (r *Reader) Milli() stamp.Time { return r.time(stamp.Milli) }

// Micro reads a time in microseconds.
func (r *Reader) Micro() stamp.Time { return r.time(stamp.Micro) }

func (r *Reader) time(convert func(int64) (stamp.Time, error)) stamp.Time {
	n := r.Int()
	if r.err != nil {
		return 0
	}
	t, err := convert(n)
	if err != nil {
		r.fail(err)
	}
	return t
}

// Bool reads true or false.
func (r *Reader) Bool() bool {
	v, ok := r.value()
	if !ok {
		return false
	}
	if v[0] != 't' && v[0] != 'f' {
		r.fail(errKind)
		return false
	}
	return v[0] == 't'
}

// Null reports whether the value is null, and if it is, reads it. If it is not,
// the value is still to be read.
func (r *Reader) Null() bool {
	if r.err != nil || !r.ready || r.dec.PeekKind() != jsontext.KindNull {
		return false
	}
	r.value()
	return r.err == nil
}

// Raw reads any value as it is. It is valid as long as the message is.
func (r *Reader) Raw() []byte {
	v, _ := r.value()
	return v
}

// Levels reads one side of an order book, [["price","size"], …], and appends it
// to dst. It looks the same on every market.
func (r *Reader) Levels(dst []market.Level) []market.Level {
	for range r.Array() {
		var level market.Level
		n := 0
		for i := range r.Array() {
			switch n++; i {
			case 0:
				level.Price = r.Decimal()
			case 1:
				level.Size = r.Decimal()
			}
		}
		if n < 2 {
			r.fail(errMissing)
		}
		if r.err != nil {
			break
		}
		dst = append(dst, level)
	}
	return dst
}

// Texts reads an array of strings.
func (r *Reader) Texts() (all []string) {
	for range r.Array() {
		all = append(all, string(r.Text()))
	}
	return all
}

var filterFields = Need("filterType").May("tickSize", "stepSize")

// Steps reads the array filters of a symbol in exchangeInfo and finds there of
// what prices and sizes are multiples. Both must be there.
func (r *Reader) Steps() (price, size dnum.Decimal) {
	at := r.dec.StackPointer()
	for range r.Array() {
		var kind string
		var tick, step dnum.Decimal
		for name := range r.Object(filterFields) {
			switch name {
			case "filterType":
				kind = string(r.Text())
			case "tickSize":
				tick = r.Decimal()
			case "stepSize":
				step = r.Decimal()
			}
		}
		switch kind {
		case "PRICE_FILTER":
			price = tick
		case "LOT_SIZE": // there is a MARKET_LOT_SIZE too
			size = step
		}
	}
	switch {
	case price.Sign() <= 0:
		r.failAt(at.AppendToken("PRICE_FILTER"), errMissing)
	case size.Sign() <= 0:
		r.failAt(at.AppendToken("LOT_SIZE"), errMissing)
	}
	return price, size
}
