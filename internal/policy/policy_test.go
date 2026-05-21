package policy

import "testing"

func TestPolicy_Matches(t *testing.T) {
	tests := []struct {
		name    string
		pattern string
		key     string
		want    bool
	}{
		{"prefix match", "user:*", "user:alice", true},
		{"prefix non-match", "user:*", "org:acme", false},
		{"exact match", "user:alice", "user:alice", true},
		{"exact non-match", "user:alice", "user:bob", false},
		{"catchall", "*", "anything", true},
		// path.Match's '*' does not cross ':' — wait, it actually does. The
		// only separator it respects is '/'. Verify that explicit behavior:
		{"star crosses colon", "user:*", "user:alice:bob", true},
		// path.Match treats '/' as a separator; a single '*' should NOT match
		// across '/'.
		{"star does not cross slash", "a/*", "a/b/c", false},
		{"empty pattern matches empty key", "", "", true},
		{"empty pattern does not match non-empty", "", "x", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := Policy{Match: tt.pattern}
			if got := p.Matches(tt.key); got != tt.want {
				t.Errorf("Matches(pattern=%q, key=%q): want %v, got %v", tt.pattern, tt.key, tt.want, got)
			}
		})
	}
}

func TestPolicy_Matches_InvalidPatternReturnsFalse(t *testing.T) {
	// path.Match returns an error on a malformed pattern (e.g. unclosed bracket).
	// Matches swallows the error and returns false — verify that contract.
	p := Policy{Match: "[unclosed"}
	if p.Matches("anything") {
		t.Errorf("expected false for malformed pattern, got true")
	}
}
