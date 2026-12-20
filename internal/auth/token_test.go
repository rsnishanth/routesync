package auth

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func testSecret() []byte {
	return []byte("0123456789abcdef0123456789abcdef")
}

func TestNewHMACSigner_RejectsShortSecret(t *testing.T) {
	if _, err := NewHMACSigner([]byte("too-short"), DefaultTokenTTL); !errors.Is(err, ErrInvalidSecret) {
		t.Fatalf("expected ErrInvalidSecret, got %v", err)
	}
}

func TestSignAndVerify_RoundTrip(t *testing.T) {
	fixedNow := time.Date(2026, 12, 20, 4, 0, 0, 0, time.UTC)
	signer, err := NewHMACSigner(testSecret(), 15*time.Minute)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	signer.now = func() time.Time { return fixedNow }

	tok, err := signer.Sign("driver-123", RoleDriver)
	if err != nil {
		t.Fatalf("sign failed: %v", err)
	}

	claims, err := signer.Verify(tok)
	if err != nil {
		t.Fatalf("verify failed: %v", err)
	}
	if claims.Subject != "driver-123" || claims.Role != RoleDriver {
		t.Fatalf("unexpected claims: %+v", claims)
	}
	if claims.ExpiresAt-claims.IssuedAt != int64((15 * time.Minute).Seconds()) {
		t.Fatalf("expected 15m TTL, got %ds", claims.ExpiresAt-claims.IssuedAt)
	}
}

func TestSign_Validation(t *testing.T) {
	signer, err := NewHMACSigner(testSecret(), DefaultTokenTTL)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if _, err := signer.Sign("", RoleDriver); !errors.Is(err, ErrEmptySubject) {
		t.Errorf("expected ErrEmptySubject, got %v", err)
	}
	if _, err := signer.Sign("u1", Role("superadmin")); !errors.Is(err, ErrInvalidRole) {
		t.Errorf("expected ErrInvalidRole, got %v", err)
	}
}

func TestVerify_Errors(t *testing.T) {
	fixedNow := time.Date(2026, 12, 20, 4, 0, 0, 0, time.UTC)
	signer, err := NewHMACSigner(testSecret(), 15*time.Minute)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	signer.now = func() time.Time { return fixedNow }

	tok, err := signer.Sign("rider-1", RoleRider)
	if err != nil {
		t.Fatalf("sign failed: %v", err)
	}

	otherSigner, _ := NewHMACSigner([]byte("fedcba9876543210fedcba9876543210"), 15*time.Minute)
	otherSigner.now = func() time.Time { return fixedNow }

	t.Run("wrong secret", func(t *testing.T) {
		if _, err := otherSigner.Verify(tok); !errors.Is(err, ErrInvalidToken) {
			t.Fatalf("expected ErrInvalidToken, got %v", err)
		}
	})

	t.Run("tampered payload", func(t *testing.T) {
		parts := strings.Split(tok, ".")
		tampered := parts[0] + "A." + parts[1]
		if _, err := signer.Verify(tampered); !errors.Is(err, ErrInvalidToken) {
			t.Fatalf("expected ErrInvalidToken, got %v", err)
		}
	})

	t.Run("malformed format", func(t *testing.T) {
		for _, bad := range []string{"", "not-a-token", "a.b.c", ".sig", "payload."} {
			if _, err := signer.Verify(bad); !errors.Is(err, ErrInvalidToken) {
				t.Fatalf("for %q expected ErrInvalidToken, got %v", bad, err)
			}
		}
	})

	t.Run("expired token", func(t *testing.T) {
		signer.now = func() time.Time { return fixedNow.Add(15 * time.Minute) }
		if _, err := signer.Verify(tok); !errors.Is(err, ErrExpiredToken) {
			t.Fatalf("expected ErrExpiredToken, got %v", err)
		}
	})
}
