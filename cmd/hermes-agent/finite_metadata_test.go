package main

import (
	"encoding/json"
	"golang.org/x/sys/unix"
	"hermes/internal/contracts"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestFiniteCLISeparateMetadataUsesOverrideWithoutChangingBlobDirectory(t *testing.T) {
	for _, override := range []bool{false, true} {
		t.Run(map[bool]string{false: "default", true: "override"}[override], func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "private")
			dataset := t.TempDir()
			metadata := filepath.Join(dataset, "bundle.json")
			if override {
				metadata = filepath.Join(t.TempDir(), "sealed.json")
			}
			envelope := contracts.FiniteBundleEnvelope{Bundle: contracts.FiniteBundle{KaggleCPU: &contracts.KaggleCPUSession{}}}
			body, e := json.Marshal(envelope)
			if e != nil {
				t.Fatal(e)
			}
			if e = os.WriteFile(metadata, body, 0600); e != nil {
				t.Fatal(e)
			}
			bindings := filepath.Join(t.TempDir(), "runtimes.json")
			if e = os.WriteFile(bindings, []byte("[]"), 0600); e != nil {
				t.Fatal(e)
			}
			args := []string{"--root", root, "--bundle", dataset, "--worker", "w", "--session", "s", "--approved-runtimes", bindings}
			if override {
				args = append(args, "--bundle-metadata", metadata)
			}
			expected := envelope.Validate()
			if expected == nil {
				t.Fatal("fixture must stop at ordinary sealed-envelope validation, not execute")
			}
			if e = runFiniteCommand("finite-run", args); e == nil || e.Error() != expected.Error() {
				t.Fatal("metadata selection did not reach the same sealed-authority validator", e, expected)
			}
			if _, e = os.Stat(root); !os.IsNotExist(e) {
				t.Fatal("metadata read/sealed validation created private state", e)
			}
			if override {
				if _, e = os.Stat(filepath.Join(dataset, "bundle.json")); !os.IsNotExist(e) {
					t.Fatal("override installed or mirrored owner metadata into readonly dataset", e)
				}
			}
		})
	}
}
func TestFiniteCLIExplicitMetadataRejectsSymlinkFIFOAndDirectoryBeforeMutation(t *testing.T) {
	dir := t.TempDir()
	regular := filepath.Join(dir, "regular.json")
	if e := os.WriteFile(regular, []byte(`{"bundle":{"kaggle_cpu":{}}}`), 0600); e != nil {
		t.Fatal(e)
	}
	symlink := filepath.Join(dir, "link.json")
	if e := os.Symlink(regular, symlink); e != nil {
		t.Fatal(e)
	}
	fifo := filepath.Join(dir, "fifo")
	if e := unix.Mkfifo(fifo, 0600); e != nil {
		t.Fatal(e)
	}
	for _, metadata := range []string{symlink, fifo, dir} {
		root := filepath.Join(t.TempDir(), "state")
		if e := runFiniteCommand("finite-run", []string{"--root", root, "--worker", "w", "--session", "s", "--bundle", t.TempDir(), "--bundle-metadata", metadata}); e == nil {
			t.Fatal("nonregular/aliased metadata accepted", metadata)
		}
		if _, e := os.Stat(root); !os.IsNotExist(e) {
			t.Fatal("invalid metadata mutated host state", e)
		}
	}
	var value any
	if e := decodeFiniteFile(symlink, &value); e == nil {
		t.Fatal("same-directory symlink bypassed actual CLI metadata opener")
	}
	if e := decodeFiniteFile(regular, &value); e != nil {
		t.Fatal("ordinary regular metadata rejected", e)
	}
}
func TestFiniteCLINativeMetadataOverrideAndPublicationRejectedBeforeMutation(t *testing.T) {
	for _, flag := range []string{"--bundle-metadata", "--publication-root"} {
		root := filepath.Join(t.TempDir(), "state")
		dataset := t.TempDir()
		metadata := filepath.Join(dataset, "bundle.json")
		if e := os.WriteFile(metadata, []byte(`{}`), 0600); e != nil {
			t.Fatal(e)
		}
		value := metadata
		if flag == "--publication-root" {
			value = t.TempDir()
		}
		e := runFiniteCommand("finite-run", []string{"--root", root, "--worker", "w", "--session", "s", "--bundle", dataset, flag, value})
		if e == nil || !strings.Contains(e.Error(), "require Kaggle CPU profile") {
			t.Fatal("native mode accepted explicit external seam", flag, e)
		}
		if _, e := os.Stat(root); !os.IsNotExist(e) {
			t.Fatal("native seam rejection mutated host state", e)
		}
	}
}
