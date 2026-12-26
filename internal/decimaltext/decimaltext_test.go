package decimaltext

import "testing"

func TestEqual(t *testing.T) {
	for _, tc := range []struct {
		a, b string
		want bool
	}{
		{"100", "100.00", true},
		{"1.50", " 1.5 ", true},
		{"-0", "0", true},
		{"1e2", "100", true},
		{"100", "100.01", false},
		{"", "", true},
		{"", "0", false},
		{"NaN", "NaN", true},
		{"NaN", "1", false},
		{"n/a", "N/A", false},
	} {
		if got := Equal(tc.a, tc.b); got != tc.want {
			t.Errorf("Equal(%q, %q) = %t, want %t", tc.a, tc.b, got, tc.want)
		}
		if got := EqualPtr(&tc.a, &tc.b); got != tc.want {
			t.Errorf("EqualPtr(%q, %q) = %t, want %t", tc.a, tc.b, got, tc.want)
		}
	}
	one := "1"
	if !EqualPtr(nil, nil) || EqualPtr(&one, nil) || EqualPtr(nil, &one) {
		t.Error("nil must equal only nil")
	}
}
