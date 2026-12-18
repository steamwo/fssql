package json

import (
	"strconv"
	"testing"
)

func TestJSONWholeNumberPrecisionSpelling(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		okay bool
	}{
		{"9007199254740993", false}, {"9007199254740992", true}, {"-9007199254740993", false},
		{"9007199254740993.00000", false}, {"9.007199254740993e15", false}, {"900719925474099300e-2", false},
		{"9007199254740992.0", true}, {"9.007199254740992E+15", true}, {"0e99999999", true},
		{"-0.0e-99", true}, {"9007199254740992.1", true}, {"0.00000000001", true},
		{"10000000000000000000000001", false}, {"18446744073709551616", true},
	} {
		v, err := strconv.ParseFloat(tc.raw, 64)
		if err != nil {
			t.Fatalf("parse %s: %v", tc.raw, err)
		}
		if got := jsonWholeNumberPreserved([]byte(tc.raw), v); got != tc.okay {
			t.Errorf("%s: exact=%v, want %v", tc.raw, got, tc.okay)
		}
	}
}
