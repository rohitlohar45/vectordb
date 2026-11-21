package server

import (
	"errors"
	"math"
	"net"
	"rohitlohar45/vectordb/internal/auth"
	"time"
)

type ServerConfig struct {
	MaxInFlight  int           `json:"max_in_flight" yaml:"max_in_flight"`
	JWTSecret    string        `json:"-" yaml:"-"`
	JWTIssuer    string        `json:"jwt_issuer" yaml:"jwt_issuer"`
	JWTAudience  string        `json:"jwt_audience" yaml:"jwt_audience"`
	Keys         []auth.Key    `json:"-" yaml:"api_keys"`
	RateLimit    float64       `json:"rate_limit" yaml:"rate_limit"`
	RateBurst    int           `json:"rate_burst" yaml:"rate_burst"`
	GRPCAddr     string        `json:"grpc_addr" yaml:"grpc_addr"`
	HTTPAddr     string        `json:"http_addr" yaml:"http_addr"`
	TLSCertFile  string        `json:"tls_cert_file" yaml:"tls_cert_file"`
	TLSCAFile    string        `json:"tls_ca_file" yaml:"tls_ca_file"`
	TLSKeyFile   string        `json:"tls_key_file" yaml:"tls_key_file"`
	APIToken     string        `json:"-" yaml:"-"`
	ReadTimeout  time.Duration `json:"read_timeout" yaml:"read_timeout"`
	WriteTimeout time.Duration `json:"write_timeout" yaml:"write_timeout"`
	IdleTimeout  time.Duration `json:"idle_timeout" yaml:"idle_timeout"`
	MaxBodyBytes int64         `json:"max_body_bytes" yaml:"max_body_bytes"`
}

func DefaultServerConfig() *ServerConfig {
	return &ServerConfig{MaxInFlight: 128, HTTPAddr: "127.0.0.1:8080", ReadTimeout: 15 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: 60 * time.Second, MaxBodyBytes: 1 << 20, RateLimit: 10000, RateBurst: 20000}
}
func (c *ServerConfig) Validate() error {
	if c.MaxInFlight < 0 || c.MaxInFlight > 65536 {
		return errors.New("max_in_flight must be between 1 and 65536, or zero for the default")
	}
	if c.GRPCAddr != "" {
		return errors.New("gRPC shares HTTPAddr; remove grpc_addr")
	}
	if err := auth.Validate(c.Keys); err != nil {
		return err
	}
	if c.JWTSecret != "" && (len(c.JWTSecret) < 32 || c.JWTIssuer == "" || c.JWTAudience == "") {
		return errors.New("JWT needs a 32-byte secret, issuer and audience")
	}
	if c.TLSCAFile != "" && c.TLSCertFile == "" {
		return errors.New("client CA requires server TLS")
	}
	if c.RateLimit < 0 || c.RateBurst < 0 || math.IsNaN(c.RateLimit) || math.IsInf(c.RateLimit, 0) {
		return errors.New("rate limits cannot be negative")
	}
	host, _, err := net.SplitHostPort(c.HTTPAddr)
	if err != nil {
		return errors.New("HTTPAddr must be a host:port address")
	}
	ip := net.ParseIP(host)
	if c.APIToken == "" && len(c.Keys) == 0 && c.JWTSecret == "" && !(host == "localhost" || ip != nil && ip.IsLoopback()) {
		return errors.New("API token is required for non-loopback HTTP addresses")
	}
	if (c.TLSCertFile == "") != (c.TLSKeyFile == "") {
		return errors.New("both TLSCertFile and TLSKeyFile are required")
	}
	if c.ReadTimeout < 0 || c.WriteTimeout < 0 || c.IdleTimeout < 0 || c.MaxBodyBytes < 0 {
		return errors.New("timeouts and request limit cannot be negative")
	}
	return nil
}
