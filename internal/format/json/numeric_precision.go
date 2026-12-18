package json

import (
	"bytes"
	"strconv"
)

// jsonWholeNumberPreserved distinguishes whole-valued JSON lexemes from
// ordinary approximate fractional values. For a whole number it compares
// decimal digits with the exact integer represented by the parsed float.
// This covers exponent and decimal spellings without expanding attacker-sized
// exponents or allocating an arbitrary-precision number.
func jsonWholeNumberPreserved(raw []byte, value float64) bool {
	exponentAt := bytes.IndexAny(raw, "eE")
	if exponentAt < 0 {
		exponentAt = len(raw)
	}
	mantissa := raw[:exponentAt]
	negative := len(mantissa) > 0 && mantissa[0] == '-'
	if negative {
		mantissa = mantissa[1:]
	}
	exponent := 0
	if exponentAt < len(raw) {
		rest := raw[exponentAt+1:]
		minus := len(rest) > 0 && rest[0] == '-'
		if len(rest) > 0 && (rest[0] == '+' || rest[0] == '-') {
			rest = rest[1:]
		}
		// A larger exponent cannot alter whether any finite whole value
		// in this token fits the at-most-309-digit DOUBLE range.
		limit := len(raw) + 400
		for _, b := range rest {
			if exponent > (limit-int(b-'0'))/10 {
				exponent = limit
				break
			}
			exponent = exponent*10 + int(b-'0')
		}
		if minus {
			exponent = -exponent
		}
	}
	digits, leading, trailing, fraction := 0, 0, 0, 0
	decimal, nonzero := false, false
	for _, b := range mantissa {
		if b == '.' {
			decimal = true
			continue
		}
		digits++
		if decimal {
			fraction++
		}
		if b == '0' {
			if !nonzero {
				leading++
			}
			trailing++
		} else {
			nonzero = true
			trailing = 0
		}
	}
	if !nonzero {
		return value == 0
	}
	zeros := exponent - fraction + trailing
	if zeros < 0 {
		return true
	} // Fractional; the caller's chosen float type applies.
	var buf [324]byte
	exact := strconv.AppendFloat(buf[:0], value, 'f', 0, 64)
	if negative {
		if len(exact) == 0 || exact[0] != '-' {
			return false
		}
		exact = exact[1:]
	}
	width := digits - leading - trailing
	if len(exact) != width+zeros {
		return false
	}
	ordinal, compared := 0, 0
	for _, b := range mantissa {
		if b == '.' {
			continue
		}
		ordinal++
		if ordinal <= leading {
			continue
		}
		if compared == width {
			break
		}
		if exact[compared] != b {
			return false
		}
		compared++
	}
	for _, b := range exact[width:] {
		if b != '0' {
			return false
		}
	}
	return compared == width
}
