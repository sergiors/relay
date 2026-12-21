package retry

import (
	"math"
	"strings"
	"testing"
	"time"
)

func TestPolicyConstants(t *testing.T) {
	if MinRetries != 0 {
		t.Fatalf("MinRetries = %d, want 0", MinRetries)
	}
	if DefaultRetries != 4 {
		t.Fatalf("DefaultRetries = %d, want 4", DefaultRetries)
	}
	if MaxRetries != 100 {
		t.Fatalf("MaxRetries = %d, want 100", MaxRetries)
	}
}

// TestResolveRetries covers the omitted default, the inclusive minimum and
// maximum, explicit zero, and the invalid negative, over-max, and non-integer
// inputs shared by event rules and schedules.
func TestResolveRetries(t *testing.T) {
	cases := []struct {
		name    string
		raw     any
		want    int
		wantErr string
	}{
		{name: "omitted", raw: nil, want: DefaultRetries},
		{name: "explicit zero", raw: 0, want: 0},
		{name: "minimum", raw: MinRetries, want: MinRetries},
		{name: "default", raw: DefaultRetries, want: DefaultRetries},
		{name: "below max", raw: MaxRetries - 1, want: MaxRetries - 1},
		{name: "maximum", raw: MaxRetries, want: MaxRetries},
		{name: "negative", raw: -1, wantErr: "non-negative"},
		{name: "minimum int", raw: math.MinInt, wantErr: "non-negative"},
		{name: "over max", raw: MaxRetries + 1, wantErr: "between 0 and 100"},
		{name: "maximum int", raw: math.MaxInt, wantErr: "between 0 and 100"},
		{name: "string", raw: "5", wantErr: "non-negative integer"},
		{name: "float", raw: 1.5, wantErr: "non-negative integer"},
		{name: "bool", raw: true, wantErr: "non-negative integer"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ResolveRetries(tc.raw)
			if tc.wantErr != "" {
				if err == nil {
					t.Fatalf("ResolveRetries(%v) = %d, want error", tc.raw, got)
				}
				if !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("ResolveRetries(%v) error = %q, want it to contain %q",
						tc.raw, err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("ResolveRetries(%v) error = %v, want nil", tc.raw, err)
			}
			if got != tc.want {
				t.Fatalf("ResolveRetries(%v) = %d, want %d", tc.raw, got, tc.want)
			}
		})
	}
}

// TestMaxAttempts covers the initial-plus-retries budget at both boundaries
// plus the defensive negative and above-max normalization.
func TestMaxAttempts(t *testing.T) {
	cases := []struct {
		retries int
		want    int
	}{
		{retries: -1, want: 1},
		{retries: MinRetries, want: 1},
		{retries: 1, want: 2},
		{retries: DefaultRetries, want: DefaultRetries + 1},
		{retries: MaxRetries, want: MaxRetries + 1},
		{retries: MaxRetries + 1, want: MaxRetries + 1},
		{retries: math.MaxInt, want: MaxRetries + 1},
	}
	for _, tc := range cases {
		if got := MaxAttempts(tc.retries); got != tc.want {
			t.Errorf("MaxAttempts(%d) = %d, want %d",
				tc.retries, got, tc.want)
		}
	}
}

// TestBackoff covers the fixed handler schedule from before the first attempt
// through the ten-minute cap.
func TestBackoff(t *testing.T) {
	cases := []struct {
		attempt int
		want    time.Duration
	}{
		{attempt: -1, want: time.Minute},
		{attempt: 0, want: time.Minute},
		{attempt: 1, want: time.Minute},
		{attempt: 2, want: 2 * time.Minute},
		{attempt: 3, want: 5 * time.Minute},
		{attempt: 4, want: 10 * time.Minute},
		{attempt: 5, want: 10 * time.Minute},
		{attempt: MaxRetries, want: 10 * time.Minute},
		{attempt: 1000, want: 10 * time.Minute},
	}
	for _, tc := range cases {
		if got := Backoff(tc.attempt); got != tc.want {
			t.Errorf("Backoff(%d) = %s, want %s", tc.attempt, got, tc.want)
		}
	}
}
