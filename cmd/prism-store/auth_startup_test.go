package main

import (
	"strings"
	"testing"
)

func TestValidateOpenAuthRejectsUnsetNone(t *testing.T) {
	t.Setenv("AUTH_MODE", "")
	t.Setenv("PRISM_DEV_PROFILE", "")
	err := validateOpenAuth(&serverConfig{authMode: "none"})
	if err == nil {
		t.Fatal("expected error when AUTH_MODE is unset and resolved to none")
	}
	if !strings.Contains(err.Error(), "AUTH_MODE") {
		t.Fatalf("err = %v, want AUTH_MODE guidance", err)
	}
}

func TestValidateOpenAuthAllowsExplicitNone(t *testing.T) {
	t.Setenv("AUTH_MODE", "none")
	t.Setenv("PRISM_DEV_PROFILE", "")
	if err := validateOpenAuth(&serverConfig{authMode: "none"}); err != nil {
		t.Fatalf("explicit AUTH_MODE=none must stay valid for tests/dev: %v", err)
	}
}

func TestValidateOpenAuthAllowsDevProfile(t *testing.T) {
	for _, profile := range []string{"dev", "test", "local", "true", "1"} {
		t.Run(profile, func(t *testing.T) {
			t.Setenv("AUTH_MODE", "")
			t.Setenv("PRISM_DEV_PROFILE", profile)
			if err := validateOpenAuth(&serverConfig{authMode: "none"}); err != nil {
				t.Fatalf("PRISM_DEV_PROFILE=%s: %v", profile, err)
			}
		})
	}
}

func TestValidateOpenAuthRejectsUnknownDevProfile(t *testing.T) {
	t.Setenv("AUTH_MODE", "")
	t.Setenv("PRISM_DEV_PROFILE", "prod")
	err := validateOpenAuth(&serverConfig{authMode: "none"})
	if err == nil {
		t.Fatal("PRISM_DEV_PROFILE=prod must not allow AUTH_MODE=none")
	}
}

func TestValidateOpenAuthAllowsNonNone(t *testing.T) {
	t.Setenv("AUTH_MODE", "")
	t.Setenv("PRISM_DEV_PROFILE", "")
	for _, mode := range []string{"bearer", "mtls", "trusted-header"} {
		if err := validateOpenAuth(&serverConfig{authMode: mode}); err != nil {
			t.Fatalf("mode %s: %v", mode, err)
		}
	}
}

func TestValidateOpenAuthRejectsInvalidMode(t *testing.T) {
	t.Setenv("AUTH_MODE", "garbage")
	err := validateOpenAuth(&serverConfig{authMode: "garbage"})
	if err == nil {
		t.Fatal("expected invalid auth mode error")
	}
}
