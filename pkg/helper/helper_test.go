package helper

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestReadFileLocalPath(t *testing.T) {
	path := filepath.Join(t.TempDir(), "input.txt")
	if err := os.WriteFile(path, []byte("contents"), 0600); err != nil {
		t.Fatal(err)
	}
	got, err := ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "contents" {
		t.Fatalf("ReadFile() = %q, want contents", got)
	}
}

func TestReadFileRejectsEmptyName(t *testing.T) {
	if _, err := ReadFile(""); err == nil {
		t.Fatal("ReadFile(\"\") error = nil, want error")
	}
}

func TestParseTLSVersion(t *testing.T) {
	tests := []struct {
		input string
		want  uint16
	}{
		{"TLS1.2", tls.VersionTLS12},
		{"TLSv1.3", tls.VersionTLS13},
		{"1.1", tls.VersionTLS11},
	}
	for _, test := range tests {
		t.Run(test.input, func(t *testing.T) {
			got, err := ParseTLSVersion(test.input)
			if err != nil {
				t.Fatal(err)
			}
			if got != test.want {
				t.Fatalf("ParseTLSVersion(%q) = %d, want %d", test.input, got, test.want)
			}
		})
	}
	if _, err := ParseTLSVersion("TLS9.9"); err == nil {
		t.Fatal("ParseTLSVersion() error = nil for unsupported version")
	}
}

func TestBuildTLSConfigUsesConfiguredMinimum(t *testing.T) {
	cfg, err := BuildTLSConfigForDownstream(true, "", "", "", "", "", "TLS1.3")
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.InsecureSkipVerify || cfg.MinVersion != tls.VersionTLS13 {
		t.Fatalf("unexpected TLS config: insecure=%v minimum=%d", cfg.InsecureSkipVerify, cfg.MinVersion)
	}
}

func TestBuildTLSConfigForHTTPLoadsCAAndClientCertificate(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer server.Close()
	directory := t.TempDir()
	certificate := server.TLS.Certificates[0]
	certificatePEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certificate.Certificate[0]})
	keyDER, err := x509.MarshalPKCS8PrivateKey(certificate.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	caPath := filepath.Join(directory, "ca.pem")
	certPath := filepath.Join(directory, "client.pem")
	keyPath := filepath.Join(directory, "client-key.pem")
	for path, data := range map[string][]byte{
		caPath: certificatePEM, certPath: certificatePEM, keyPath: keyPEM,
	} {
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
	}

	cfg, err := BuildTLSConfigForHTTP(false, "localhost", caPath, certPath, keyPath, "", "", "TLS1.3")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.RootCAs == nil || len(cfg.Certificates) != 1 || cfg.MinVersion != tls.VersionTLS13 {
		t.Fatalf("unexpected outbound TLS configuration: roots=%v certificates=%d min_version=%d",
			cfg.RootCAs != nil, len(cfg.Certificates), cfg.MinVersion)
	}
}

func TestBuildTLSConfigForHTTPValidatesRevocationAndKeyOptions(t *testing.T) {
	if _, err := BuildTLSConfigForHTTP(false, "", "", "cert.pem", "", "", "", ""); err == nil {
		t.Fatal("BuildTLSConfigForHTTP() accepted a certificate without a key")
	}
	if _, err := BuildTLSConfigForHTTP(true, "", "", "", "", "crl.pem", "", ""); err == nil {
		t.Fatal("BuildTLSConfigForHTTP() accepted insecure TLS with CRL verification")
	}
}
