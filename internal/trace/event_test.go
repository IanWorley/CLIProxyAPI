package trace

import (
	"strings"
	"testing"
	"unicode/utf8"
)

func TestCapToolArgumentsKeepsArgumentsWithinCap(t *testing.T) {
	arguments := strings.Repeat("a", maxToolArgumentBytes)
	got := capToolArguments(ToolCall{Arguments: arguments})
	if got.Arguments != arguments || got.Truncated {
		t.Fatalf("arguments at the cap changed: len=%d truncated=%v", len(got.Arguments), got.Truncated)
	}
}

func TestCapToolArgumentsTruncatesOnRuneBoundary(t *testing.T) {
	// A 3-byte rune straddles the cap, so a byte cut would split it.
	arguments := strings.Repeat("a", maxToolArgumentBytes-1) + "€" + "tail"
	got := capToolArguments(ToolCall{Arguments: arguments})
	if !got.Truncated {
		t.Fatal("oversized arguments were not marked truncated")
	}
	if want := strings.Repeat("a", maxToolArgumentBytes-1); got.Arguments != want {
		t.Fatalf("truncated arguments len=%d, want the %d bytes before the split rune", len(got.Arguments), len(want))
	}
	if !utf8.ValidString(got.Arguments) {
		t.Fatal("truncated arguments are not valid UTF-8")
	}
}
