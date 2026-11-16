package auth

import (
	"context"
	"errors"
	"github.com/golang-jwt/jwt/v5"
	"testing"
	"time"
)

func TestAuthorizationAndRateLimit(t *testing.T) {
	policy := New([]Key{{Token: "secret", Namespaces: []string{"tenant"}, ReadOnly: true, Rate: .001, Burst: 1}})
	ctx, err := policy.Authenticate(context.Background(), "Bearer secret")
	if err != nil {
		t.Fatal(err)
	}
	if err := Authorize(ctx, "tenant", false, false); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		ns            string
		write, global bool
	}{{"tenant", true, false}, {"other", false, false}, {"", false, false}, {"tenant", false, true}} {
		if err := Authorize(ctx, test.ns, test.write, test.global); !errors.Is(err, ErrPermissionDenied) {
			t.Fatal("scope bypass", err)
		}
	}
	if _, err := policy.Authenticate(context.Background(), "Bearer secret"); !errors.Is(err, ErrRateLimited) {
		t.Fatal("rate limit bypass", err)
	}
	if _, err := policy.Authenticate(context.Background(), "Bearer wrong"); !errors.Is(err, ErrUnauthenticated) {
		t.Fatal("invalid token accepted", err)
	}
}

func TestJWTValidation(t *testing.T) {
	secret := "01234567890123456789012345678901"
	policy := New(nil)
	policy.EnableJWT(secret, "issuer", "vectordb", 100, 100)
	claims := jwtClaims{RegisteredClaims: jwt.RegisteredClaims{Issuer: "issuer", Subject: "worker", Audience: jwt.ClaimStrings{"vectordb"}, ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour))}, Namespaces: []string{"a"}}
	token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(secret))
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := policy.Authenticate(context.Background(), "Bearer "+token)
	if err != nil {
		t.Fatal(err)
	}
	if err := Authorize(ctx, "a", true, false); err != nil {
		t.Fatal(err)
	}
	if err := Authorize(ctx, "b", false, false); !errors.Is(err, ErrPermissionDenied) {
		t.Fatal("JWT namespace bypass")
	}
	claims.ExpiresAt = jwt.NewNumericDate(time.Now().Add(-time.Hour))
	expired, _ := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(secret))
	if _, err := policy.Authenticate(context.Background(), "Bearer "+expired); err == nil {
		t.Fatal("expired JWT accepted")
	}
	if _, err := policy.Authenticate(context.Background(), ""); err == nil {
		t.Fatal("JWT-only mode allowed anonymous access")
	}
}
