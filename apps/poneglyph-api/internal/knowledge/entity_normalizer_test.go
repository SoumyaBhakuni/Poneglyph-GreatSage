package knowledge

import (
	"reflect"
	"testing"
)

func TestNormalizeEntityName(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  string
	}{
		{name: "empty", input: "", want: ""},
		{name: "whitespace only", input: "   \t\n  ", want: ""},
		{name: "trim and collapse spaces", input: "  Acme   Global   Ltd  ", want: "acme global ltd"},
		{name: "punctuation stripping", input: "A.B.C., Inc.", want: "abc inc"},
		{name: "hyphen preserved", input: "Smith-Jones", want: "smith-jones"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := NormalizeEntityName(tc.input)
			if got != tc.want {
				t.Fatalf("NormalizeEntityName(%q) = %q, want %q", tc.input, got, tc.want)
			}
		})
	}
}

func TestNormalizeAliases(t *testing.T) {
	clean, norm := NormalizeAliases([]string{
		"  Acme Corp. ",
		"acme corp",
		"",
		"  A.C.M.E. ",
	})

	wantClean := []string{"Acme Corp.", "A.C.M.E."}
	wantNorm := []string{"acme corp", "acme"}

	if !reflect.DeepEqual(clean, wantClean) {
		t.Fatalf("clean = %#v, want %#v", clean, wantClean)
	}
	if !reflect.DeepEqual(norm, wantNorm) {
		t.Fatalf("norm = %#v, want %#v", norm, wantNorm)
	}
}

func TestNormalizeIdentifier(t *testing.T) {
	got := NormalizeIdentifier("  reg- 123 45a ")
	if got != "REG-12345A" {
		t.Fatalf("NormalizeIdentifier = %q, want %q", got, "REG-12345A")
	}
}
