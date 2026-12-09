package main

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestOldReleaseImages(t *testing.T) {
	list := "" +
		"rusty_trader/backend:20261120-1200-aaaaaaa\n" +
		"rusty_trader/backend:20261121-1200-bbbbbbb\n" +
		"rusty_trader/backend:20261122-1200-ccccccc\n" +
		"rusty_trader/trading-bot:20261121-1200-ddddddd\n" +
		"rusty_trader/trading-bot:latest\n" +
		"other/image:20261121-1200-eeeeeee\n"

	got := oldReleaseImages(list, 2)
	want := []string{"rusty_trader/backend:20261120-1200-aaaaaaa"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("oldReleaseImages = %v, want %v", got, want)
	}
}

func TestHashPathsIgnoresBuildDirs(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	mustWrite := func(path, content string) {
		t.Helper()
		full := filepath.Join(dir, path)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	mustWrite("src/main.rs", "fn main() {}\n")
	mustWrite("target/debug/artifact", "ignored\n")
	mustWrite("src/__pycache__/x.pyc", "ignored\n")

	before, err := hashPaths([]string{"src", "target"})
	if err != nil {
		t.Fatal(err)
	}

	mustWrite("target/debug/artifact", "changed but ignored\n")
	mustWrite("src/__pycache__/x.pyc", "changed but ignored\n")

	after, err := hashPaths([]string{"src", "target"})
	if err != nil {
		t.Fatal(err)
	}
	if before != after {
		t.Fatalf("hash changed after ignored files changed: %s != %s", before, after)
	}

	mustWrite("src/main.rs", "fn main() { println!(\"hi\"); }\n")
	changed, err := hashPaths([]string{"src", "target"})
	if err != nil {
		t.Fatal(err)
	}
	if changed == before {
		t.Fatal("hash did not change after an input file changed")
	}
}

func TestStackFiles(t *testing.T) {
	trading, err := stackFiles("trading", true)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"compose/trading.yml", "compose/trading.build.yml"}
	if !reflect.DeepEqual(trading, want) {
		t.Fatalf("trading = %v, want %v", trading, want)
	}

	if _, err := stackFiles("nope", false); err == nil {
		t.Fatal("expected error for unknown stack")
	}
}
