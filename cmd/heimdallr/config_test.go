package main

import (
	"strings"
	"testing"
	"time"
)

func TestValidatePort(t *testing.T) {
	tests := []struct {
		name    string
		port    string
		wantErr bool
	}{
		{"valid low", "1", false},
		{"valid high", "65535", false},
		{"valid typical", "50051", false},
		{"zero", "0", true},
		{"negative", "-1", true},
		{"too large", "65536", true},
		{"non-numeric", "abc", true},
		{"empty", "", true},
		{"with spaces", " 8080", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validatePort(tt.port)
			if tt.wantErr && err == nil {
				t.Errorf("expected error for %q, got nil", tt.port)
			}
			if !tt.wantErr && err != nil {
				t.Errorf("unexpected error for %q: %v", tt.port, err)
			}
		})
	}
}

func TestResolveString_PrecedenceCliOverEnvOverDefault(t *testing.T) {
	const envKey = "HEIMDALLR_TEST_RESOLVE_STRING"
	t.Setenv(envKey, "from-env")

	got := resolveString("from-cli", envKey, "from-default")
	if got != "from-cli" {
		t.Errorf("CLI value should win: want from-cli, got %q", got)
	}
}

func TestResolveString_FallsBackToEnv(t *testing.T) {
	const envKey = "HEIMDALLR_TEST_RESOLVE_STRING_ENV"
	t.Setenv(envKey, "from-env")

	got := resolveString("", envKey, "from-default")
	if got != "from-env" {
		t.Errorf("env value should win when CLI empty: want from-env, got %q", got)
	}
}

func TestResolveString_FallsBackToDefault(t *testing.T) {
	const envKey = "HEIMDALLR_TEST_RESOLVE_STRING_DEFAULT"
	// Don't set the env var at all.
	got := resolveString("", envKey, "from-default")
	if got != "from-default" {
		t.Errorf("default should win when CLI and env empty: got %q", got)
	}
}

func TestResolveDuration_PrecedenceCliOverEnvOverDefault(t *testing.T) {
	const envKey = "HEIMDALLR_TEST_RESOLVE_DURATION"
	t.Setenv(envKey, "5s")

	got, err := resolveDuration(2*time.Second, envKey, time.Minute)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != 2*time.Second {
		t.Errorf("CLI value should win: want 2s, got %v", got)
	}
}

func TestResolveDuration_FallsBackToEnv(t *testing.T) {
	const envKey = "HEIMDALLR_TEST_RESOLVE_DURATION_ENV"
	t.Setenv(envKey, "5s")

	got, err := resolveDuration(0, envKey, time.Minute)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != 5*time.Second {
		t.Errorf("env should win: want 5s, got %v", got)
	}
}

func TestResolveDuration_FallsBackToDefault(t *testing.T) {
	const envKey = "HEIMDALLR_TEST_RESOLVE_DURATION_DEFAULT"
	got, err := resolveDuration(0, envKey, time.Minute)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != time.Minute {
		t.Errorf("default should win: want 1m, got %v", got)
	}
}

func TestResolveDuration_InvalidEnvReturnsError(t *testing.T) {
	const envKey = "HEIMDALLR_TEST_RESOLVE_DURATION_BAD"
	t.Setenv(envKey, "not-a-duration")

	_, err := resolveDuration(0, envKey, time.Minute)
	if err == nil {
		t.Errorf("expected error for invalid env duration")
	}
}

func TestResolveDuration_InvalidEnvIgnoredWhenCliSet(t *testing.T) {
	// If CLI is set, the env var is never consulted — even an invalid one
	// should not surface as an error.
	const envKey = "HEIMDALLR_TEST_RESOLVE_DURATION_BAD_BUT_CLI_WINS"
	t.Setenv(envKey, "garbage")

	got, err := resolveDuration(time.Second, envKey, time.Minute)
	if err != nil {
		t.Errorf("unexpected error: %v (CLI should short-circuit env parsing)", err)
	}
	if got != time.Second {
		t.Errorf("CLI value: want 1s, got %v", got)
	}
}

// errorContains is a small helper for substring assertions on error messages.
func errorContains(t *testing.T, err error, substr string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error containing %q, got nil", substr)
	}
	if !strings.Contains(err.Error(), substr) {
		t.Errorf("error %q does not contain %q", err.Error(), substr)
	}
}
