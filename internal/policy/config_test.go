package policy

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

func writeTempYAML(t *testing.T, body string) string {
	t.Helper()
	dir := t.TempDir()
	p := filepath.Join(dir, "policies.yaml")
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatalf("writing temp file: %v", err)
	}
	return p
}

func TestDuration_UnmarshalYAML(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		want    time.Duration
		wantErr bool
	}{
		{"seconds", "5s", 5 * time.Second, false},
		{"minutes", "2m", 2 * time.Minute, false},
		{"hours", "1h", time.Hour, false},
		{"milliseconds", "250ms", 250 * time.Millisecond, false},
		{"compound", "1h30m", 90 * time.Minute, false},
		{"invalid syntax", "not-a-duration", 0, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var d Duration
			err := yaml.Unmarshal([]byte(tt.input), &d)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected error, got nil (parsed as %v)", time.Duration(d))
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if time.Duration(d) != tt.want {
				t.Errorf("want %v, got %v", tt.want, time.Duration(d))
			}
		})
	}
}

func TestLoadFromFile_ValidConfig(t *testing.T) {
	body := `
policies:
  - name: users
    match: "user:*"
    algorithm: fixed_window
    fixed_window:
      limit: 100
      window: 1m
  - name: orgs
    match: "org:*"
    algorithm: token_bucket
    token_bucket:
      limit: 50
      refill_rate: 1.5
  - name: api-logs
    match: "api:*"
    algorithm: sliding_log
    sliding_log:
      limit: 10
      window: 30s
  - name: api-counter
    match: "ctr:*"
    algorithm: sliding_counter
    sliding_counter:
      limit: 200
      window: 5m
`
	path := writeTempYAML(t, body)

	policies, err := LoadFromFile(path)
	if err != nil {
		t.Fatalf("LoadFromFile: %v", err)
	}
	if len(policies) != 4 {
		t.Fatalf("want 4 policies, got %d", len(policies))
	}

	users := policies[0]
	if users.Name != "users" || users.Match != "user:*" || users.Algorithm != "fixed_window" {
		t.Errorf("users policy header wrong: %+v", users)
	}
	if users.FixedWindow == nil {
		t.Fatalf("users.FixedWindow is nil")
	}
	if users.FixedWindow.Limit != 100 {
		t.Errorf("users.FixedWindow.Limit: want 100, got %d", users.FixedWindow.Limit)
	}
	if time.Duration(users.FixedWindow.Window) != time.Minute {
		t.Errorf("users.FixedWindow.Window: want 1m, got %v", time.Duration(users.FixedWindow.Window))
	}

	orgs := policies[1]
	if orgs.TokenBucket == nil {
		t.Fatalf("orgs.TokenBucket is nil")
	}
	if orgs.TokenBucket.Limit != 50 || orgs.TokenBucket.RefillRate != 1.5 {
		t.Errorf("orgs.TokenBucket: want {50, 1.5}, got {%d, %v}", orgs.TokenBucket.Limit, orgs.TokenBucket.RefillRate)
	}

	if policies[2].SlidingLog == nil || policies[2].SlidingLog.Limit != 10 {
		t.Errorf("sliding_log not parsed correctly: %+v", policies[2].SlidingLog)
	}
	if time.Duration(policies[2].SlidingLog.Window) != 30*time.Second {
		t.Errorf("sliding_log window wrong: %v", time.Duration(policies[2].SlidingLog.Window))
	}

	if policies[3].SlidingCounter == nil || policies[3].SlidingCounter.Limit != 200 {
		t.Errorf("sliding_counter not parsed correctly: %+v", policies[3].SlidingCounter)
	}
}

func TestLoadFromFile_FileNotFound(t *testing.T) {
	_, err := LoadFromFile("/nonexistent/path/policies.yaml")
	if err == nil {
		t.Fatalf("expected error for missing file")
	}
}

func TestLoadFromFile_MalformedYAML(t *testing.T) {
	path := writeTempYAML(t, "policies: [not, properly: closed")
	_, err := LoadFromFile(path)
	if err == nil {
		t.Fatalf("expected error for malformed yaml")
	}
}

func TestLoadFromFile_InvalidMatchPattern(t *testing.T) {
	// path.Match rejects an unclosed character class.
	body := `
policies:
  - name: broken
    match: "[unclosed"
    algorithm: fixed_window
    fixed_window:
      limit: 1
      window: 1s
`
	path := writeTempYAML(t, body)
	_, err := LoadFromFile(path)
	if err == nil {
		t.Fatalf("expected error for invalid match pattern")
	}
}

func TestLoadFromFile_EmptyDocument(t *testing.T) {
	// An empty file (or one without a 'policies' key) should yield zero
	// policies but not an error — validation of "at least one policy"
	// belongs to whatever consumes the result.
	path := writeTempYAML(t, "")
	policies, err := LoadFromFile(path)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(policies) != 0 {
		t.Errorf("want 0 policies, got %d", len(policies))
	}
}

func TestLoadFromFile_InvalidDurationInPolicy(t *testing.T) {
	body := `
policies:
  - name: bad
    match: "*"
    algorithm: fixed_window
    fixed_window:
      limit: 5
      window: not-a-duration
`
	path := writeTempYAML(t, body)
	_, err := LoadFromFile(path)
	if err == nil {
		t.Fatalf("expected error for invalid duration")
	}
}
