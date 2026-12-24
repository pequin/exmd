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

package wire

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/pequin/dnum"

	"github.com/pequin/exmd/internal/stamp"
)

func decimal(t testing.TB, text string) dnum.Decimal {
	t.Helper()
	d, err := dnum.Parse(text)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestValues(t *testing.T) {
	var r Reader
	r.Reset([]byte(` [ "1.50" , 1.5 , -7 , "42", 1798027811427, "1798028640000", 1798027811427261, true, false, null,
		"text", "\u0041\n", {"a": [1, 2]}, [ ], 9223372036854775807, 0 ] `))
	for i := range r.Array() {
		switch i {
		case 0, 1:
			if d := r.Decimal(); d != decimal(t, "1.5") {
				t.Errorf("%d: %v", i, d)
			}
		case 2:
			if n := r.Int(); n != -7 {
				t.Errorf("%d: %v", i, n)
			}
		case 3:
			if n := r.Int(); n != 42 {
				t.Errorf("%d: %v", i, n)
			}
		case 4:
			if at := r.Milli(); at != 1798027811427e6 {
				t.Errorf("%d: %v", i, at)
			}
		case 5: // the time of open interest of options is in quotes
			if at := r.Milli(); at != 1798028640000e6 {
				t.Errorf("%d: %v", i, at)
			}
		case 6:
			if at := r.Micro(); at != 1798027811427261e3 {
				t.Errorf("%d: %v", i, at)
			}
		case 7, 8:
			if b := r.Bool(); b != (i == 7) {
				t.Errorf("%d: %v", i, b)
			}
		case 9:
			if !r.Null() {
				t.Errorf("%d: not null", i)
			}
		case 10:
			if r.Null() {
				t.Errorf("%d: null", i)
			}
			if s := r.Text(); string(s) != "text" {
				t.Errorf("%d: %q", i, s)
			}
		case 11:
			if s := r.Text(); string(s) != "A\n" {
				t.Errorf("%d: %q", i, s)
			}
		case 12:
			if s := r.Raw(); string(s) != `{"a": [1, 2]}` {
				t.Errorf("%d: %q", i, s)
			}
		case 13:
			for range r.Array() {
				t.Errorf("%d: not empty", i)
			}
		case 14:
			if n := r.Int(); n != 9223372036854775807 {
				t.Errorf("%d: %v", i, n)
			}
		case 15:
			if at := r.Milli(); !at.IsZero() {
				t.Errorf("%d: %v", i, at)
			}
		default:
			t.Errorf("%d elements", i+1)
		}
	}
	if err := r.End(); err != nil {
		t.Error(err)
	}
}

// TestObject: any order, unknown fields, e and E, nested objects.
func TestObject(t *testing.T) {
	inner := Need("p", "q")
	outer := Need("e", "E", "o").May("x")
	for _, text := range []string{
		`{"e":"a","E":1,"o":{"p":"2","q":"3"}}`,
		`{"o":{"q":"3","new":{"p":[9]},"p":"2"},"E":1,"new":[{"e":7}],"e":"a"}`,
		`{"\u0065":"a","E":1,"o":{"p":"2","q":"3"},"y":"\""}`,
	} {
		var e string
		var at stamp.Time
		var p, q dnum.Decimal
		var r Reader
		r.Reset([]byte(text))
		for name := range r.Object(outer) {
			switch name {
			case "e":
				e = string(r.Text())
			case "E":
				at = r.Milli()
			case "o":
				for name := range r.Object(inner) {
					switch name {
					case "p":
						p = r.Decimal()
					case "q":
						q = r.Decimal()
					}
				}
			default:
				t.Errorf("%s: field %q", text, name)
			}
		}
		if err := r.End(); err != nil || e != "a" || at != 1e6 || p != decimal(t, "2") || q != decimal(t, "3") {
			t.Errorf("%s: %q %v %v %v, %v", text, e, at, p, q, err)
		}
	}
}

// TestLeave: a loop may be left at any point, the reading goes on after it.
func TestLeave(t *testing.T) {
	f := Need("a", "b", "z")
	var r Reader
	r.Reset([]byte(`[{"a":1,"b":[1,2,3],"c":2},{"a":1,"b":[1,2,3]},[5,[6,7],8],9]`))
	last := int64(0)
	for i := range r.Array() {
		switch i {
		case 0: // before the value is read
			for range r.Object(f) {
				break
			}
		case 1: // in a loop in a loop
			for name := range r.Object(f) {
				if name == "b" {
					for range r.Array() {
						r.Int()
						break
					}
					break
				}
			}
		case 2:
			for i := range r.Array() {
				if i == 1 {
					break
				}
			}
		case 3:
			last = r.Int()
		}
	}
	if err := r.End(); err != nil || last != 9 {
		t.Errorf("last %d, %v", last, err)
	}
}

// TestErrors: whatever is wrong, it is an error that says where.
func TestErrors(t *testing.T) {
	f := Need("E", "s", "p").May("b")
	for _, c := range []struct {
		name, text, path string
		err              error // nil: any
	}{
		{"renamed", `{"E":1,"i":"BTCUSD","p":"5"}`, "/s", errMissing},
		{"empty object", `{}`, "/E", errMissing},
		{"string for time", `{"E":"x","s":"B","p":"5"}`, "/E", errKind},
		{"fraction for time", `{"E":1.5,"s":"B","p":"5"}`, "/E", errKind},
		{"time out of range", `{"E":9223372036854775807,"s":"B","p":"5"}`, "/E", stamp.ErrRange},
		{"number for string", `{"E":1,"s":7,"p":"5"}`, "/s", errKind},
		{"null for number", `{"E":1,"s":"B","p":null}`, "/p", dnum.ErrSyntax},
		{"empty number", `{"E":1,"s":"B","p":""}`, "/p", dnum.ErrSyntax},
		{"too long number", `{"E":1,"s":"B","p":"18496198.5572618912188190869566"}`, "/p", dnum.ErrRange},
		{"twice", `{"E":1,"s":"B","p":"5","p":"6"}`, "/p", errTwice},
		{"array for object", `[]`, "", errKind},
		{"object for array", `{"E":1,"s":"B","p":"5","b":{}}`, "/b", errKind},
		{"level without size", `{"E":1,"s":"B","p":"5","b":[["1","2"],["3"]]}`, "/b/1", errMissing},
		{"level with a word", `{"E":1,"s":"B","p":"5","b":[["1","2"],["3","x"]]}`, "/b/1/1", dnum.ErrSyntax},
		{"more data", `{"E":1,"s":"B","p":"5"} {}`, "", errMore},
		{"cut off", `{"E":1,"s":"B","p":"5"`, "/p", nil},
		{"cut off in a string", `{"E":1,"s":"B`, "/s", nil},
		{"broken", `{"E":1,"s":"B","p":5.5.5}`, "/p", nil},
		{"broken in a field that nobody reads", `{"E":1,"s":"B","p":"5","new":[1,,2]}`, "/new/0", nil},
		{"nothing", ``, "", nil},
	} {
		var r Reader
		r.Reset([]byte(c.text))
		for name := range r.Object(f) {
			switch name {
			case "E":
				r.Milli()
			case "s":
				r.Text()
			case "p":
				r.Decimal()
			case "b":
				r.Levels(nil)
			}
		}
		// After an error everything is zero and nothing goes on.
		err := r.End()
		if err != nil && (r.Int() != 0 || r.Text() != nil || r.Raw() != nil || r.Bool() || r.Null() || r.Milli() != 0 || r.Decimal() != dnum.Decimal{}) {
			t.Errorf("%s: values after an error", c.name)
		}
		for range r.Object(f) {
			t.Errorf("%s: a field after an error", c.name)
		}
		for range r.Array() {
			t.Errorf("%s: an element after an error", c.name)
		}
		e, ok := errors.AsType[*FormatError](err)
		if !ok || e.Path != c.path || c.err != nil && !errors.Is(err, c.err) {
			t.Errorf("%s: %v; want %v at %q", c.name, err, c.err, c.path)
		}
		if again := r.End(); again != err {
			t.Errorf("%s: then %v", c.name, again)
		}
	}
}

// TestReadOnce: a value is read once. The second read is not the next value.
func TestReadOnce(t *testing.T) {
	for name, read := range map[string]func(r *Reader){
		"twice in an array":  func(r *Reader) { r.Int(); r.Int() },
		"a value and a loop": func(r *Reader) { r.Raw(); r.array(func(int) bool { return true }) },
	} {
		var r Reader
		r.Reset([]byte(`[1,2,3]`))
		for range r.Array() {
			read(&r)
		}
		if err := r.End(); !errors.Is(err, errRead) {
			t.Errorf("%s: %v", name, err)
		}
	}
	var r Reader
	if r.Int(); !errors.Is(r.err, errRead) {
		t.Errorf("before Reset: %v", r.err)
	}
}

func TestFieldsMistakes(t *testing.T) {
	names := make([]string, maxFields+1)
	for i := range names {
		names[i] = strings.Repeat("x", i+1)
	}
	switch os.Getenv("WIRE_MISTAKE") {
	case "many":
		Need(names...)
		return
	case "twice":
		Need("a", "b").May("a")
		return
	}
	for _, mistake := range []string{"many", "twice"} {
		cmd := exec.Command(os.Args[0], "-test.run=^TestFieldsMistakes$")
		cmd.Env = append(os.Environ(), "WIRE_MISTAKE="+mistake)
		if out, err := cmd.CombinedOutput(); err == nil || !strings.Contains(string(out), "wire: field") && !strings.Contains(string(out), "wire: 65 fields") {
			t.Errorf("%s: %v, %s", mistake, err, out)
		}
	}

	// All of them are looked for, up to the last.
	f := Need(names[:maxFields]...)
	var r Reader
	r.Reset([]byte(`{}`))
	n := 0
	for range r.Object(f) {
		n++
	}
	if r.End() == nil || n > 0 {
		t.Error("no error without 64 fields")
	}
	// May does not change the fields it is called on.
	base := Need("a")
	base.May("b")
	c := base.May("c")
	if !slices.Equal(base.names, []string{"a"}) || !slices.Equal(c.names, []string{"a", "c"}) {
		t.Errorf("%q, %q", base.names, c.names)
	}
}

// walk reads a value of any shape by the methods of Reader.
func walk(r *Reader, f *Fields) any {
	switch r.dec.PeekKind() {
	case '{':
		m := map[string]any{}
		for name := range r.Object(f) {
			m[name] = walk(r, f)
		}
		return m
	case '[':
		a := []any{}
		for range r.Array() {
			a = append(a, walk(r, f))
		}
		return a
	case '"':
		return string(r.Text())
	case 't', 'f':
		return r.Bool()
	case 'n':
		r.Null()
		return nil
	default:
		return jsontext.Value(r.Raw())
	}
}

// same compares what walk read with what encoding/json did, which has all
// fields of the objects.
func same(got, want any) bool {
	switch want := want.(type) {
	case map[string]any:
		got, ok := got.(map[string]any)
		if !ok {
			return false
		}
		for _, name := range []string{"a", "b", "E", "e"} {
			g, has := got[name]
			w, had := want[name]
			if has != had || has && !same(g, w) {
				return false
			}
		}
		return true
	case []any:
		got, ok := got.([]any)
		return ok && slices.EqualFunc(got, want, same)
	case float64:
		v, ok := got.(jsontext.Value)
		var f float64
		return ok && json.Unmarshal(v, &f) == nil && f == want
	default:
		return got == want
	}
}

// FuzzReader compares Reader with encoding/json on any input.
func FuzzReader(f *testing.F) {
	for _, s := range []string{
		`{"a":1,"b":[true,null,"x\n"],"E":{"e":-1.5e3},"e":[]}`, `[[[]],{},""]`, `{"a":1,"a":2}`, `{"a":1,"x":1,"x":2}`,
		`{"\u0061":"\ud83d\ude00"}`, `{"a":"\ud800"}`, `1`, ` "x" `, `[1,]`, `{"a"}`, `{} {}`, "\"\xff\"", ``,
	} {
		f.Add([]byte(s))
	}
	fields := new(Fields).May("a", "b", "E", "e")
	f.Fuzz(func(t *testing.T, data []byte) {
		if !utf8.Valid(data) {
			var r Reader // encoding/json refuses it; here only see that it ends
			r.Reset(data)
			walk(&r, fields)
			return
		}
		var r Reader
		r.Reset(data)
		got := walk(&r, fields)
		err := r.End()

		var want any
		wantErr := json.Unmarshal(data, &want, jsontext.AllowDuplicateNames(true), jsontext.AllowInvalidUTF8(true))
		if errors.Is(err, errTwice) {
			return // encoding/json has been told not to mind
		}
		if (err == nil) != (wantErr == nil) {
			if s, ok := errors.AsType[*json.SemanticError](wantErr); ok && err == nil {
				t.Skip(s) // a number that is too large for float64
			}
			t.Fatalf("%q: %v, encoding/json: %v", data, err, wantErr)
		}
		if err == nil && !same(got, want) {
			t.Errorf("%q: %v, encoding/json: %v", data, got, want)
		}
	})
}

func TestNames(t *testing.T) {
	var r Reader
	var got []string
	r.Reset([]byte(`{"FX":{"a":1},"KR_EQUITY":{"a":2},"EQUITY":{"a":3},"x":4}`))
	fields := Need("a")
	for name := range r.Names() {
		if name == "KR_EQUITY" {
			continue // skipped
		}
		if name == "x" {
			got = append(got, name)
			break
		}
		for range r.Object(fields) {
			got = append(got, name+string(r.Raw()))
		}
	}
	if err := r.End(); err != nil || !slices.Equal(got, []string{"FX1", "EQUITY3", "x"}) {
		t.Errorf("%q, %v", got, err)
	}
	for _, text := range []string{`[]`, `{"a":1`, `{"a"}`, `{"a":{"b":}}`} {
		r.Reset([]byte(text))
		for range r.Names() {
		}
		if r.End() == nil {
			t.Errorf("%s: no error", text)
		}
	}
}

func TestMayDecimal(t *testing.T) {
	for text, want := range map[string]string{`""`: "0", `"1.5"`: "1.5", `2`: "2"} {
		var r Reader
		r.Reset([]byte(text))
		if d := r.MayDecimal(); d != decimal(t, want) || r.End() != nil {
			t.Errorf("%s: %v, %v", text, d, r.End())
		}
	}
	for _, text := range []string{`"x"`, `null`, `[]`, `" "`} {
		var r Reader
		r.Reset([]byte(text))
		r.MayDecimal()
		if r.End() == nil {
			t.Errorf("%s: no error", text)
		}
	}
	var r Reader
	r.Reset([]byte(`""`))
	if r.Decimal(); r.End() == nil {
		t.Error("a number that must be there is empty")
	}
}

func TestSteps(t *testing.T) {
	for text, want := range map[string]string{
		`[{"tickSize":"0.1","filterType":"PRICE_FILTER"},{"filterType":"MARKET_LOT_SIZE","stepSize":"0"},{"filterType":"LOT_SIZE","stepSize":"0.01"}]`: "",
		`[{"filterType":"PRICE_FILTER","tickSize":"0.1"},{"filterType":"MARKET_LOT_SIZE","stepSize":"0.01"}]`:                                          "/LOT_SIZE",
		`[{"filterType":"LOT_SIZE","stepSize":"0.01"}]`:                                              "/PRICE_FILTER",
		`[{"filterType":"PRICE_FILTER","tickSize":"0"},{"filterType":"LOT_SIZE","stepSize":"0.01"}]`: "/PRICE_FILTER",
		`[]`: "/PRICE_FILTER",
	} {
		var r Reader
		r.Reset([]byte(text))
		price, size := r.Steps()
		err := r.End()
		if want == "" {
			if err != nil || price != decimal(t, "0.1") || size != decimal(t, "0.01") {
				t.Errorf("%s: %v %v, %v", text, price, size, err)
			}
			continue
		}
		if e, ok := errors.AsType[*FormatError](err); !ok || !strings.HasSuffix(e.Path, want) {
			t.Errorf("%s: %v, want %s", text, err, want)
		}
	}
}

func TestRounded(t *testing.T) {
	for text, want := range map[string]string{
		`"0.47000000000000003"`: "0.47", `"0.8999999999999999"`: "0.9", `"8277.210000000001"`: "8277.21", `"1364170.0"`: "1364170", `"0"`: "0",
		`"1.2500000000000002E7"`: "12500000", `1.0E-4`: "0.0001", `"67108864.01"`: "67108864.01", `"-2.0000005"`: "-2.000001", `"0.0000004"`: "0",
		`"18496198.5572618912188190869566"`: "18496198.557262", // more digits than a Decimal has
	} {
		var r Reader
		r.Reset([]byte(text))
		if d := r.Rounded(6); d != decimal(t, want) || r.End() != nil {
			t.Errorf("%s: %v, %v; want %s", text, d, r.End(), want)
		}
	}
	for _, text := range []string{`""`, `"x"`, `"NaN"`, `"Inf"`, `"1e400"`, `"1e30"`, `null`, `true`, `[]`} {
		var r Reader
		r.Reset([]byte(text))
		r.Rounded(6)
		if r.End() == nil {
			t.Errorf("%s: no error", text)
		}
	}
}

func TestOneOf(t *testing.T) {
	for text, want := range map[string]int{`"PUT"`: 0, `"CALL"`: 1} {
		var r Reader
		r.Reset([]byte(text))
		if n := r.OneOf("PUT", "CALL"); n != want || r.End() != nil {
			t.Errorf("%s: %d, %v", text, n, r.End())
		}
	}
	for _, text := range []string{`"call"`, `""`, `1`, `null`} {
		var r Reader
		r.Reset([]byte(text))
		if n := r.OneOf("PUT", "CALL"); n != 0 || r.End() == nil {
			t.Errorf("%s: %d, no error", text, n)
		}
	}
}
