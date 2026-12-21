package auth_test

import (
	"testing"
	"time"

	"github.com/rsnishanth/routesync/internal/auth"
)

func TestHMACSigner_KeyRotationWithPreviousSecret(t *testing.T) {
	oldSecret := []byte("old-secret-key-at-least-32-bytes-long!")
	newSecret := []byte("new-secret-key-at-least-32-bytes-long!")
	badSecret := []byte("unrelated-secret-key-at-least-32-bytes")

	oldSigner, err := auth.NewHMACSigner(oldSecret, 15*time.Minute)
	if err != nil {
		t.Fatalf("new oldSigner: %v", err)
	}
	oldToken, err := oldSigner.Sign("driver-1", auth.RoleDriver)
	if err != nil {
		t.Fatalf("sign with oldSigner: %v", err)
	}

	rotatedSigner, err := auth.NewHMACSigner(newSecret, 15*time.Minute)
	if err != nil {
		t.Fatalf("new rotatedSigner: %v", err)
	}
	if _, err := rotatedSigner.WithPreviousSecret(oldSecret); err != nil {
		t.Fatalf("WithPreviousSecret: %v", err)
	}

	// Token signed by previous secret must verify during rotation window.
	claims, err := rotatedSigner.Verify(oldToken)
	if err != nil {
		t.Fatalf("expected old token to verify with previous secret, got %v", err)
	}
	if claims.Subject != "driver-1" || claims.Role != auth.RoleDriver {
		t.Fatalf("unexpected claims: %+v", claims)
	}

	// Newly signed tokens must verify with newSecret alone (not oldSecret).
	newToken, err := rotatedSigner.Sign("rider-1", auth.RoleRider)
	if err != nil {
		t.Fatalf("sign with rotatedSigner: %v", err)
	}
	if _, err := oldSigner.Verify(newToken); err == nil {
		t.Fatal("expected new token to fail verification against oldSigner")
	}

	// Token signed by unrelated secret must fail.
	badSigner, _ := auth.NewHMACSigner(badSecret, 15*time.Minute)
	badToken, _ := badSigner.Sign("admin-1", auth.RoleAdmin)
	if _, err := rotatedSigner.Verify(badToken); err == nil {
		t.Fatal("expected unrelated token to fail verification")
	}
}
