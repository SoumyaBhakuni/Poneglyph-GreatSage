package knowledge

import (
	"strings"
	"unicode"
)

func NormalizeEntityName(name string) string {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return ""
	}

	var b strings.Builder
	b.Grow(len(trimmed))
	prevSpace := false

	for _, r := range trimmed {
		switch {
		case unicode.IsSpace(r):
			if !prevSpace {
				b.WriteByte(' ')
				prevSpace = true
			}
		case r == '.' || r == ',':
			// Drop trailing/inline period or comma in abbreviations while preserving hyphens/slashes.
			continue
		default:
			b.WriteRune(unicode.ToLower(r))
			prevSpace = false
		}
	}

	return strings.TrimSpace(b.String())
}

func NormalizeAliases(aliases []string) ([]string, []string) {
	if len(aliases) == 0 {
		return []string{}, []string{}
	}

	clean := make([]string, 0, len(aliases))
	normalized := make([]string, 0, len(aliases))
	seen := make(map[string]struct{}, len(aliases))

	for _, alias := range aliases {
		trimmed := strings.TrimSpace(alias)
		if trimmed == "" {
			continue
		}
		norm := NormalizeEntityName(trimmed)
		if norm == "" {
			continue
		}
		if _, exists := seen[norm]; exists {
			continue
		}
		seen[norm] = struct{}{}
		clean = append(clean, trimmed)
		normalized = append(normalized, norm)
	}

	return clean, normalized
}

func NormalizeIdentifier(value string) string {
	return strings.ToUpper(strings.Join(strings.Fields(strings.TrimSpace(value)), ""))
}
