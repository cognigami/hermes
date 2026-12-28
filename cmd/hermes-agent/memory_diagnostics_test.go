package main

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestFiniteMemoryDiagnosticsCLIRejectsUnsupportedOrNonProducerMode(t *testing.T) {
	for _, version := range []string{"-1", "2"} {
		err := runFiniteCommand("finite-run", []string{"--memory-diagnostics-version", version})
		if err == nil || !strings.Contains(err.Error(), "unsupported memory diagnostics version") {
			t.Fatal("unsupported version reached filesystem/producer", err)
		}
	}
	for _, command := range []string{"register", "finite-ack"} {
		err := runFiniteCommand(command, []string{"--root", filepath.Join(t.TempDir(), "unused"), "--memory-diagnostics-version", "1"})
		if err == nil || !strings.Contains(err.Error(), "memory diagnostics require finite-run") {
			t.Fatal("nonproducer command accepted diagnostics", command, err)
		}
	}
}
