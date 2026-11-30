package eventgateway

import (
	"os"
	"path/filepath"
	"testing"
)

func TestInitFromEnvUsesFirstConfiguredVariable(t *testing.T) {
	t.Setenv("EVENTGATEWAY_TEST_FIRST", "first")
	t.Setenv("EVENTGATEWAY_TEST_SECOND", "second")
	got := initFromEnv("default", "EVENTGATEWAY_TEST_FIRST", "EVENTGATEWAY_TEST_SECOND")
	if got != "first" {
		t.Fatalf("initFromEnv() = %q, want first configured value", got)
	}
}

func TestInitFromEnvUsesDefault(t *testing.T) {
	t.Setenv("EVENTGATEWAY_TEST_EMPTY", "")
	if got := initFromEnv("default", "EVENTGATEWAY_TEST_EMPTY"); got != "default" {
		t.Fatalf("initFromEnv() = %q, want default", got)
	}
}

func TestExistsfileOnlyAcceptsRegularFiles(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte("config"), 0600); err != nil {
		t.Fatal(err)
	}
	if !existsfile(path) {
		t.Fatal("existsfile() = false for regular file")
	}
	if existsfile(dir) {
		t.Fatal("existsfile() = true for directory")
	}
	if existsfile(filepath.Join(dir, "missing")) {
		t.Fatal("existsfile() = true for missing path")
	}
}
