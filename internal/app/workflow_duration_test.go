package app

import (
	"testing"
	"time"
)

func TestParseWorkflowDuration(t *testing.T) {
	tests := []struct {
		input string
		want  time.Duration
	}{
		{"1s", time.Second},
		{"5m", 5 * time.Minute},
		{"2h", 2 * time.Hour},
		{"1d", 24 * time.Hour},
		{"90d", 90 * 24 * time.Hour},
		{"91d", 91 * 24 * time.Hour},
		{"1d2h", 26 * time.Hour},
		{"1h30m", 90 * time.Minute},
	}
	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			got, err := parseWorkflowDuration(tt.input)
			if err != nil || got != tt.want {
				t.Fatalf("parseWorkflowDuration(%q) = %s, %v; want %s", tt.input, got, err, tt.want)
			}
		})
	}
	for _, input := range []string{"nonsense", "999999999999999999999999999999999999d", "9223372036854775808h"} {
		t.Run(input, func(t *testing.T) {
			got, err := parseWorkflowDuration(input)
			if err == nil {
				t.Fatalf("parseWorkflowDuration(%q) = %s; want error", input, got)
			}
		})
	}
	for _, input := range []string{"0s", "-1s", "500ms", "91d"} {
		t.Run(input+"_outside_bounds", func(t *testing.T) {
			got, err := parseWorkflowDuration(input)
			if err != nil {
				t.Fatalf("parseWorkflowDuration(%q): %v", input, err)
			}
			if got >= MinWorkflowTimeout && got <= MaxWorkflowTimeout {
				t.Fatalf("duration %s is within workflow bounds", got)
			}
		})
	}
}
