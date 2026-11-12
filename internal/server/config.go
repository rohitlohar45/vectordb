package server

import (
	"errors"
	"net"
	"time"
)

type ServerConfig struct {
	GRPCAddr     string        `json:"grpc_addr,omitempty"`
	HTTPAddr     string        `json:"http_addr"`
	TLSCertFile  string        `json:"tls_cert_file,omitempty"`
	TLSKeyFile   string        `json:"tls_key_file,omitempty"`
	APIToken     string        `json:"-"`
	ReadTimeout  time.Duration `json:"read_timeout"`
	WriteTimeout time.Duration `json:"write_timeout"`
	IdleTimeout  time.Duration `json:"idle_timeout"`
	MaxBodyBytes int64         `json:"max_body_bytes"`
}

func DefaultServerConfig() *ServerConfig {
	return &ServerConfig{HTTPAddr: "127.0.0.1:8080", ReadTimeout: 15 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: 60 * time.Second, MaxBodyBytes: 1 << 20}
}
func (c *ServerConfig) Validate() error {
	if c.GRPCAddr != "" {
		return errors.New("gRPC is not implemented; use the HTTP API")
	}
	host, _, err := net.SplitHostPort(c.HTTPAddr)
	if err != nil {
		return errors.New("HTTPAddr must be a host:port address")
	}
	ip := net.ParseIP(host)
	if c.APIToken == "" && !(host == "localhost" || ip != nil && ip.IsLoopback()) {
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
