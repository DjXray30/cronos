package workflow

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

// nested returns a JSON array nested depth levels deep.
func nested(depth int) string {
	return strings.Repeat("[", depth) + strings.Repeat("]", depth)
}

func TestCheckPayload(t *testing.T) {
	tests := []struct {
		name    string
		payload string
		wantErr error // nil means accepted
	}{
		// Rejected.
		{name: "NUL escape", payload: `"\u0000"`, wantErr: errNULEscape},
		{name: "NUL escape in key", payload: `{"a\u0000":1}`, wantErr: errNULEscape},
		{name: "lone high surrogate", payload: `"\ud800"`, wantErr: errUnpairedSurrogate},
		{name: "high surrogate then text", payload: `"\ud800x"`, wantErr: errUnpairedSurrogate},
		{name: "high surrogate then high surrogate", payload: `"\ud800\ud800"`, wantErr: errUnpairedSurrogate},
		{name: "lone low surrogate", payload: `"\udc00"`, wantErr: errUnpairedSurrogate},
		{name: "raw 0xff byte", payload: "\"\xff\"", wantErr: errInvalidUTF8},
		{name: "1e131072", payload: `1e131072`, wantErr: errNumberOutOfRange},
		{name: "10e131071", payload: `10e131071`, wantErr: errNumberOutOfRange},
		{name: "0.05e131074", payload: `0.05e131074`, wantErr: errNumberOutOfRange},
		{name: "1e-16384", payload: `1e-16384`, wantErr: errNumberOutOfRange},
		{name: "10e-16384", payload: `10e-16384`, wantErr: errNumberOutOfRange},
		{name: "1.0e-16383", payload: `1.0e-16383`, wantErr: errNumberOutOfRange},
		{name: "0e-999999", payload: `0e-999999`, wantErr: errNumberOutOfRange},
		{name: "0e1073741824", payload: `0e1073741824`, wantErr: errNumberOutOfRange},
		{name: "huge exponent", payload: `1e99999999999999999999`, wantErr: errNumberOutOfRange},
		{name: "negative out of range in object", payload: `{"n":[-1e131072]}`, wantErr: errNumberOutOfRange},
		{name: "depth 10001", payload: nested(10_001), wantErr: errInvalidJSON},
		{name: "depth 131072", payload: nested(131_072), wantErr: errInvalidJSON},
		{name: "not JSON", payload: `not json`, wantErr: errInvalidJSON},
		{name: "truncated JSON", payload: `{"a":`, wantErr: errInvalidJSON},

		// Accepted.
		{name: "1e131071", payload: `1e131071`},
		{name: "9.9e131071", payload: `9.9e131071`},
		{name: "0.5e131072", payload: `0.5e131072`},
		{name: "1e-16383", payload: `1e-16383`},
		{name: "0e1073741823", payload: `0e1073741823`},
		{name: "-0.0", payload: `-0.0`},
		{name: "E+ exponent", payload: `1.5E+3`},
		{name: "valid surrogate pair", payload: `"\ud83d\ude00"`},
		{name: "valid surrogate pair, mixed case", payload: `"\uD83D\uDe00"`},
		{name: "non-surrogate escape", payload: `"\u00e9"`},
		{name: "raw emoji", payload: `"😀"`},
		{name: "escaped backslash before u", payload: `"\\u0000"`},
		{name: "depth 10000", payload: nested(10_000)},
		{name: "null", payload: `null`},
		{name: "array", payload: `[1,"two",true,null,{"x":-3.5e2}]`},
		{name: "scalar", payload: `42`},
		{name: "string scalar", payload: `"hello"`},
		{name: "object with whitespace", payload: " { \"k\" : [ 1 , 2 ] } "},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := checkPayload(json.RawMessage(tt.payload))
			if tt.wantErr == nil {
				if err != nil {
					t.Fatalf("checkPayload() = %v, want nil", err)
				}
				return
			}
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("checkPayload() = %v, want %v", err, tt.wantErr)
			}
		})
	}
}

func TestCheckIdentifier(t *testing.T) {
	tests := []struct {
		name    string
		id      string
		wantErr error
	}{
		{name: "empty", id: ""},
		{name: "ascii", id: "task-1"},
		{name: "255 multibyte code points", id: strings.Repeat("é", 255)},
		{name: "255 four-byte code points", id: strings.Repeat("😀", 255)},
		{name: "256 multibyte code points", id: strings.Repeat("é", 256), wantErr: errIdentifierTooLong},
		{name: "256 ascii", id: strings.Repeat("a", 256), wantErr: errIdentifierTooLong},
		{name: "contains NUL", id: "a\x00b", wantErr: errContainsNUL},
		{name: "invalid UTF-8", id: "a\xffb", wantErr: errInvalidUTF8},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := checkIdentifier(tt.id)
			if tt.wantErr == nil {
				if err != nil {
					t.Fatalf("checkIdentifier() = %v, want nil", err)
				}
				return
			}
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("checkIdentifier() = %v, want %v", err, tt.wantErr)
			}
		})
	}
}
