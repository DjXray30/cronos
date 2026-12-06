package workflow

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"unicode/utf8"
)

const (
	// unicodeEscapeLen is the length in bytes of a JSON \uXXXX escape,
	// including the \u prefix. A surrogate pair is two consecutive escapes.
	unicodeEscapeLen = 6
	// hexBase is the radix for parsing XXXX as a UTF-16 code unit.
	hexBase = 16
)

// maxIdentifierLength mirrors the tasks.name column, VARCHAR(255).
// Under UTF8 encoding, PostgreSQL counts code points, not bytes,
// so measure identifiers with utf8.RuneCountInString rather than len.
const maxIdentifierLength = 255

// Limits of the Datastore's numeric type, which jsonb uses for every JSON number.
// A number can pass json.Valid yet exceed them, so check before querying.
const (
	// maxNumericExponent is the largest |exponent| that numeric input accepts, even for zero.
	maxNumericExponent = 1_073_741_823
	// maxNumericScale is the largest display scale (digits after the decimal
	// point once the exponent is applied).
	// Trailing zeros count, so 1.0e-16383 exceeds it. It also applies to zero.
	maxNumericScale = 16_383
	// maxNumericLeadDigits is the largest count of digits before the decimal point
	// once the exponent is applied, ignoring leading zeros:
	// 0.5e131072 fits, but 1e131072 does not. Zero is exempt.
	maxNumericLeadDigits = 131_072
)

var (
	errInvalidUTF8         = errors.New("not valid UTF-8")
	errContainsNUL         = errors.New("contains a NUL character")
	errIdentifierTooLong   = errors.New("longer than 255 characters")
	errInvalidJSON         = errors.New("not valid JSON")
	errNULEscape           = errors.New(`contains a \u0000 escape`)
	errUnpairedSurrogate   = errors.New("contains an unpaired UTF-16 surrogate escape")
	errNumberOutOfRange    = errors.New("contains a number outside the Datastore's numeric range")
	errUnterminatedPayload = errors.New("ends inside a token")
)

// checkIdentifier returns an error if a Task identifier cannot be stored in
// tasks.name. NUL needs its own check because it is valid UTF-8, but PostgreSQL
// text cannot hold it. An empty identifier is allowed.
func checkIdentifier(id string) error {
	if !utf8.ValidString(id) {
		return fmt.Errorf("identifier %w", errInvalidUTF8)
	}
	for i := range len(id) {
		if id[i] == 0 {
			return fmt.Errorf("identifier %w", errContainsNUL)
		}
	}
	if n := utf8.RuneCountInString(id); n > maxIdentifierLength {
		return fmt.Errorf("identifier has %d characters, %w", n, errIdentifierTooLong)
	}
	return nil
}

// checkPayload returns an error if p cannot be stored as jsonb.
// p must be present, since an empty payload fails as invalid JSON.

// json.Valid alone is not enough because it accepts invalid UTF-8, \u0000
// escapes, unpaired surrogate escapes and numbers outside numeric's limits.
// It also rejects nesting deeper than 10,000 levels. That limit is Go's, so
// checkPayload may refuse deeply nested input that jsonb would accept.
func checkPayload(p json.RawMessage) error {
	if !utf8.Valid(p) {
		return fmt.Errorf("payload %w", errInvalidUTF8)
	}
	if !json.Valid(p) {
		return fmt.Errorf("payload %w", errInvalidJSON)
	}
	for i := 0; i < len(p); {
		var err error
		switch c := p[i]; {
		case c == '"':
			i, err = scanString(p, i+1)
		case c == '-' || (c >= '0' && c <= '9'):
			i, err = scanNumber(p, i)
		default:
			i++
		}
		if err != nil {
			return fmt.Errorf("payload %w", err)
		}
	}
	return nil
}

// scanString checks the string whose contents start at p[i] (after the opening quote)
// for \u0000 and unpaired surrogate escapes, which jsonb rejects.
// It returns the index just past the closing quote. p must be valid JSON.
func scanString(p []byte, i int) (int, error) {
	for i < len(p) {
		switch p[i] {
		case '"':
			return i + 1, nil
		case '\\':
			if i+1 < len(p) && p[i+1] == 'u' {
				next, err := checkUnicodeEscape(p, i)
				if err != nil {
					return 0, err
				}
				i = next
				continue
			}
			i += 2
		default:
			i++
		}
	}
	return 0, errUnterminatedPayload
}

// checkUnicodeEscape checks the \uXXXX escape at p[i] for the cases jsonb rejects:
// \u0000 and unpaired UTF-16 surrogates.
// A high surrogate is paired only if a low surrogate escape immediately follows it.
// It returns the index just past the escape or surrogate pair.
func checkUnicodeEscape(p []byte, i int) (int, error) {
	r, ok := parseUnicodeEscape(p, i)
	if !ok {
		return 0, errUnterminatedPayload
	}
	switch {
	case r == 0:
		return 0, errNULEscape
	case r >= 0xDC00 && r <= 0xDFFF:
		return 0, errUnpairedSurrogate
	case r >= 0xD800 && r <= 0xDBFF:
		low, ok := parseUnicodeEscape(p, i+unicodeEscapeLen)
		if !ok || low < 0xDC00 || low > 0xDFFF {
			return 0, errUnpairedSurrogate
		}
		return i + 2*unicodeEscapeLen, nil
	default:
		return i + unicodeEscapeLen, nil
	}
}

// parseUnicodeEscape returns the UTF-16 code unit of the \uXXXX escape at p[i].
// It does not combine surrogate pairs. It reports false if no complete, valid escape starts at p[i].
func parseUnicodeEscape(p []byte, i int) (rune, bool) {
	if i+unicodeEscapeLen > len(p) || p[i] != '\\' || p[i+1] != 'u' {
		return 0, false
	}
	var r rune
	for _, c := range p[i+2 : i+unicodeEscapeLen] {
		var d byte
		switch {
		case c >= '0' && c <= '9':
			d = c - '0'
		case c >= 'a' && c <= 'f':
			d = c - 'a' + 10
		case c >= 'A' && c <= 'F':
			d = c - 'A' + 10
		default:
			return 0, false
		}
		r = r*hexBase + rune(d)
	}
	return r, true
}

// scanNumber returns the index just past the number starting at p[i], or an
// error if the number exceeds jsonb's numeric limits. p must be valid JSON.
func scanNumber(p []byte, i int) (int, error) {
	start := i
	for i < len(p) && isNumberByte(p[i]) {
		i++
	}
	if !numberFitsNumeric(string(p[start:i])) {
		return 0, errNumberOutOfRange
	}
	return i, nil
}

func isNumberByte(c byte) bool {
	return (c >= '0' && c <= '9') || c == '-' || c == '+' || c == '.' || c == 'e' || c == 'E'
}

// numberFitsNumeric reports whether tok, a valid JSON number, is within the
// Datastore's numeric limits (see the maxNumeric constants).
// It does not compute the value, so even a huge exponent is cheap to check.
func numberFitsNumeric(tok string) bool {
	intPart, fracPart, expPart := splitNumber(tok)

	var exp int64
	if expPart != "" {
		e, err := strconv.ParseInt(expPart, 10, 64)
		if err != nil {
			return false
		}
		exp = e
	}
	if exp > maxNumericExponent || exp < -maxNumericExponent {
		return false
	}
	if int64(len(fracPart))-exp > maxNumericScale {
		return false
	}

	if intPart != "0" {
		return int64(len(intPart))+exp <= maxNumericLeadDigits
	}
	leadingZeros := 0
	for leadingZeros < len(fracPart) && fracPart[leadingZeros] == '0' {
		leadingZeros++
	}
	if leadingZeros == len(fracPart) {
		return true // zero is exempt from the leading-digit limit
	}
	return int64(-leadingZeros)+exp <= maxNumericLeadDigits
}

// splitNumber splits a valid JSON number into its integer digits, fraction digits and exponent.
// For example, "-12.50e+3" gives "12", "50" and "+3".
// The leading sign is dropped because the numeric limits don't depend on it.
// A missing fraction or exponent is returned as "".
func splitNumber(tok string) (intPart, fracPart, expPart string) {
	if tok != "" && tok[0] == '-' {
		tok = tok[1:]
	}
	i := 0
	for i < len(tok) && tok[i] >= '0' && tok[i] <= '9' {
		i++
	}
	intPart, tok = tok[:i], tok[i:]
	if tok != "" && tok[0] == '.' {
		j := 1
		for j < len(tok) && tok[j] >= '0' && tok[j] <= '9' {
			j++
		}
		fracPart, tok = tok[1:j], tok[j:]
	}
	if tok != "" && (tok[0] == 'e' || tok[0] == 'E') {
		expPart = tok[1:]
	}
	return intPart, fracPart, expPart
}
