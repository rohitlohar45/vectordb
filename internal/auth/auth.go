package auth

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"github.com/golang-jwt/jwt/v5"
	"math"
	"strings"
	"sync"
	"time"
)

var (
	ErrUnauthenticated  = errors.New("unauthenticated")
	ErrPermissionDenied = errors.New("permission denied")
	ErrRateLimited      = errors.New("rate limit exceeded")
)

type Key struct {
	Name       string   `yaml:"name"`
	Token      string   `yaml:"token" json:"-"`
	Namespaces []string `yaml:"namespaces"`
	ReadOnly   bool     `yaml:"read_only"`
	Rate       float64  `yaml:"rate"`
	Burst      int      `yaml:"burst"`
}

type bucket struct {
	tokens  float64
	updated time.Time
}
type Policy struct {
	jwtSecret   []byte
	jwtIssuer   string
	jwtAudience string
	jwtRate     float64
	jwtBurst    int
	keys        []Key
	mu          sync.Mutex
	buckets     map[string]*bucket
}
type principalKey struct{}

func New(keys []Key) *Policy {
	return &Policy{keys: append([]Key(nil), keys...), buckets: map[string]*bucket{}}
}
func (p *Policy) Authenticate(ctx context.Context, token string) (context.Context, error) {
	if len(p.keys) == 0 && len(p.jwtSecret) == 0 {
		return context.WithValue(ctx, principalKey{}, Key{Name: "local"}), nil
	}
	actual := sha256.Sum256([]byte(token))
	var found *Key
	for _, key := range p.keys {
		hash := sha256.Sum256([]byte("Bearer " + key.Token))
		if subtle.ConstantTimeCompare(actual[:], hash[:]) == 1 {
			copy := key
			found = &copy
		}
	}
	if found == nil && len(p.jwtSecret) > 0 && strings.HasPrefix(token, "Bearer ") {
		claims := &jwtClaims{}
		parsed, err := jwt.ParseWithClaims(strings.TrimPrefix(token, "Bearer "), claims, func(token *jwt.Token) (interface{}, error) { return p.jwtSecret, nil }, jwt.WithValidMethods([]string{"HS256"}), jwt.WithIssuer(p.jwtIssuer), jwt.WithAudience(p.jwtAudience), jwt.WithExpirationRequired(), jwt.WithLeeway(30*time.Second))
		if err == nil && parsed.Valid && claims.Subject != "" && (claims.Admin || len(claims.Namespaces) > 0) {
			found = &Key{Name: claims.Subject, Token: "jwt:" + claims.Subject, Namespaces: claims.Namespaces, ReadOnly: claims.ReadOnly, Rate: p.jwtRate, Burst: p.jwtBurst}
			if claims.Admin {
				found.Namespaces = nil
			}
		}
	}
	if found == nil {
		return ctx, ErrUnauthenticated
	}
	if err := p.Charge(*found); err != nil {
		return ctx, err
	}
	return context.WithValue(ctx, principalKey{}, *found), nil
}
func (p *Policy) Charge(key Key) error {
	if key.Rate <= 0 {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	b := p.buckets[key.Token]
	burst := key.Burst
	if burst <= 0 {
		burst = 1
	}
	if b == nil {
		if len(p.buckets) >= 10000 {
			return ErrRateLimited
		}
		b = &bucket{tokens: float64(burst), updated: now}
		p.buckets[key.Token] = b
	}
	b.tokens = min(float64(burst), b.tokens+now.Sub(b.updated).Seconds()*key.Rate)
	b.updated = now
	if b.tokens < 1 {
		return ErrRateLimited
	}
	b.tokens--
	return nil
}
func Authorize(ctx context.Context, namespace string, write, global bool) error {
	key, ok := ctx.Value(principalKey{}).(Key)
	if !ok {
		return ErrUnauthenticated
	}
	if write && key.ReadOnly {
		return ErrPermissionDenied
	}
	if len(key.Namespaces) == 0 {
		return nil
	}
	if global || namespace == "" {
		return ErrPermissionDenied
	}
	for _, ns := range key.Namespaces {
		if ns == namespace {
			return nil
		}
	}
	return ErrPermissionDenied
}
func Validate(keys []Key) error {
	seen := map[string]bool{}
	for _, k := range keys {
		if k.Token == "" || seen[k.Token] {
			return fmt.Errorf("API keys must be nonempty and unique")
		}
		if k.Rate < 0 || k.Burst < 0 || math.IsNaN(k.Rate) || math.IsInf(k.Rate, 0) {
			return fmt.Errorf("rate and burst cannot be negative")
		}
		seen[k.Token] = true
	}
	return nil
}

type jwtClaims struct {
	jwt.RegisteredClaims
	Namespaces []string `json:"namespaces"`
	ReadOnly   bool     `json:"read_only"`
	Admin      bool     `json:"admin"`
}

func (p *Policy) EnableJWT(secret, issuer, audience string, rate float64, burst int) {
	p.jwtSecret = []byte(secret)
	p.jwtIssuer = issuer
	p.jwtAudience = audience
	p.jwtRate = rate
	p.jwtBurst = burst
}
func (p *Policy) ChargeContext(ctx context.Context) error {
	key, ok := ctx.Value(principalKey{}).(Key)
	if !ok {
		return ErrUnauthenticated
	}
	return p.Charge(key)
}
