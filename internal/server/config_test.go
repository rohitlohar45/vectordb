package server

import (
	"testing"
)

func TestServerConfig_Validate(t *testing.T) {
	tests := []struct {
		name    string
		cfg     *ServerConfig
		wantErr bool
	}{
		{
			name:    "default config valid",
			cfg:     DefaultServerConfig(),
			wantErr: false,
		},
		{
			name: "only HTTP addr is valid",
			cfg: &ServerConfig{
				HTTPAddr: ":8080", APIToken: "test",
			},
			wantErr: false,
		},
		{
			name: "gRPC is rejected",
			cfg: &ServerConfig{
				GRPCAddr: ":50051",
			},
			wantErr: true,
		},
		{
			name: "empty addrs invalid",
			cfg: &ServerConfig{
				HTTPAddr: "",
				GRPCAddr: "",
			},
			wantErr: true,
		},
		{
			name: "TLS cert provided without key",
			cfg: &ServerConfig{
				HTTPAddr: ":8080", APIToken: "test",
				TLSCertFile: "cert.pem",
			},
			wantErr: true,
		},
		{
			name: "TLS key provided without cert",
			cfg: &ServerConfig{
				HTTPAddr: ":8080", APIToken: "test",
				TLSKeyFile: "key.pem",
			},
			wantErr: true,
		},
		{
			name: "both TLS cert and key provided",
			cfg: &ServerConfig{
				HTTPAddr: ":8080", APIToken: "test",
				TLSCertFile: "cert.pem",
				TLSKeyFile:  "key.pem",
			},
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.cfg.Validate()
			if (err != nil) != tt.wantErr {
				t.Errorf("Validate() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestDebugServerRequiresLoopback(t *testing.T) {
	for _, addr := range []string{":6060", "0.0.0.0:6060", "example.com:6060", "bad"} {
		if _, err := NewDebugServer(addr); err == nil {
			t.Fatal("public debug address accepted", addr)
		}
	}
	if _, err := NewDebugServer("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
}
