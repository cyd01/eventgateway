package helper

import (
	"crypto/tls"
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
