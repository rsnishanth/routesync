package auth

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

const (
	// DefaultTokenTTL is the standard v1 validity window for role tokens.
	DefaultTokenTTL = 15 * time.Minute
	minSecretBytes  = 32
)

// Role identifies the authorization role carried in a token.
type Role string

const (
	RoleRider  Role = "rider"
	RoleDriver Role = "driver"
	RoleAdmin  Role = "admin"
)

var (
	ErrInvalidSecret = errors.New("hmac secret must be at least 32 bytes")
	ErrInvalidToken  = errors.New("invalid token")
	ErrExpiredToken  = errors.New("token expired")
	ErrInvalidRole   = errors.New("invalid role")
	ErrEmptySubject  = errors.New("subject is required")
)

// Claims contains the signed token identity and expiration metadata.
type Claims struct {
	Subject   string `json:"sub"`
	Role      Role   `json:"role"`
	IssuedAt  int64  `json:"iat"`
	ExpiresAt int64  `json:"exp"`
}

// TokenVerifier verifies a bearer token and returns its claims.
// Keeping this interface allows replacing HMAC tokens with JWT later.
type TokenVerifier interface {
	Verify(token string) (Claims, error)
}

// HMACSigner signs and verifies short-lived HMAC-SHA256 role tokens.
// It optionally accepts a previous secret to allow zero-downtime key rotation.
type HMACSigner struct {
	secret         []byte
	previousSecret []byte
	ttl            time.Duration
	now            func() time.Time
}

// NewHMACSigner constructs an HMACSigner using the given secret (>= 32 bytes).
func NewHMACSigner(secret []byte, ttl time.Duration) (*HMACSigner, error) {
	if len(secret) < minSecretBytes {
		return nil, ErrInvalidSecret
	}
	if ttl <= 0 {
		ttl = DefaultTokenTTL
	}
	secretCopy := make([]byte, len(secret))
	copy(secretCopy, secret)
	return &HMACSigner{
		secret: secretCopy,
		ttl:    ttl,
		now:    time.Now,
	}, nil
}

// WithPreviousSecret configures a secondary secret accepted during Verify for zero-downtime key rotation.
// Sign always uses the primary secret.
func (s *HMACSigner) WithPreviousSecret(prev []byte) (*HMACSigner, error) {
	if len(prev) == 0 {
		s.previousSecret = nil
		return s, nil
	}
	if len(prev) < minSecretBytes {
		return nil, ErrInvalidSecret
	}
	prevCopy := make([]byte, len(prev))
	copy(prevCopy, prev)
	s.previousSecret = prevCopy
	return s, nil
}

// Sign creates a signed token for the given subject and role.
func (s *HMACSigner) Sign(subject string, role Role) (string, error) {
	if strings.TrimSpace(subject) == "" {
		return "", ErrEmptySubject
	}
	if !isValidRole(role) {
		return "", fmt.Errorf("%w: %q", ErrInvalidRole, role)
	}

	now := s.now().UTC()
	claims := Claims{
		Subject:   subject,
		Role:      role,
		IssuedAt:  now.Unix(),
		ExpiresAt: now.Add(s.ttl).Unix(),
	}

	payload, err := json.Marshal(claims)
	if err != nil {
		return "", fmt.Errorf("marshal claims: %w", err)
	}

	encodedPayload := base64.RawURLEncoding.EncodeToString(payload)
	sig := s.computeMAC(encodedPayload)
	encodedSig := base64.RawURLEncoding.EncodeToString(sig)

	return encodedPayload + "." + encodedSig, nil
}

// Verify checks token structure, HMAC signature, role validity, and expiration.
func (s *HMACSigner) Verify(token string) (Claims, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return Claims{}, ErrInvalidToken
	}

	gotSig, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return Claims{}, ErrInvalidToken
	}

	wantSig := computeMAC(s.secret, parts[0])
	valid := hmac.Equal(gotSig, wantSig)
	if !valid && len(s.previousSecret) > 0 {
		valid = hmac.Equal(gotSig, computeMAC(s.previousSecret, parts[0]))
	}
	if !valid {
		return Claims{}, ErrInvalidToken
	}

	payload, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return Claims{}, ErrInvalidToken
	}

	var claims Claims
	if err := json.Unmarshal(payload, &claims); err != nil {
		return Claims{}, ErrInvalidToken
	}

	if strings.TrimSpace(claims.Subject) == "" || !isValidRole(claims.Role) || claims.ExpiresAt <= 0 {
		return Claims{}, ErrInvalidToken
	}

	if s.now().UTC().Unix() >= claims.ExpiresAt {
		return Claims{}, ErrExpiredToken
	}

	return claims, nil
}

func (s *HMACSigner) computeMAC(encodedPayload string) []byte {
	return computeMAC(s.secret, encodedPayload)
}

func computeMAC(secret []byte, encodedPayload string) []byte {
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write([]byte(encodedPayload))
	return mac.Sum(nil)
}

func isValidRole(r Role) bool {
	return r == RoleRider || r == RoleDriver || r == RoleAdmin
}
