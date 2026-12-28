package main

import (
	"archive/zip"
	"context"
	"os"
	"path/filepath"
	"testing"

	"hermes/internal/contracts"
)

func TestOutputArchiveMemoryNamespaceIsExplicitExactAndBounded(t *testing.T) {
	envelope := finiteCLIEnvelope(t)
	for _, tc := range []struct {
		name    string
		version int
		path    string
		bytes   int
		good    bool
	}{
		{"legacy", 0, contracts.MemoryDiagnosticsPath, 8, false},
		{"enabled", 1, contracts.MemoryDiagnosticsPath, 8, true},
		{"limit", 1, contracts.MemoryDiagnosticsPath, contracts.MaxMemoryDiagnosticsBytes, true},
		{"oversize", 1, contracts.MemoryDiagnosticsPath, contracts.MaxMemoryDiagnosticsBytes + 1, false},
		{"unknown-version", 2, contracts.MemoryDiagnosticsPath, 8, false},
		{"other-file", 1, "diagnostics/memory-v2.json", 8, false},
		{"nested", 1, "diagnostics/nested/memory-v1.json", 8, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entries := archiveExtractEntries(t, envelope)
			body := make([]byte, tc.bytes)
			entries = append(entries, archiveExtractEntry{name: "work/compact/" + tc.path, body: body, mode: 0600})
			raw := archiveExtractZIP(t, entries, zip.Store)
			_, directory, err := archiveExtractRunMemory(t, context.Background(), raw, envelope, archiveExtractLimits(), tc.version)
			if (err == nil) != tc.good {
				t.Fatal("diagnostic archive path/version/size admission", err)
			}
			if tc.good {
				got, err := os.ReadFile(filepath.Join(directory, contracts.MemoryDiagnosticsPath))
				if err != nil || len(got) != len(body) {
					t.Fatal("bounded optional sidecar was not preserved", err)
				}
			}
		})
	}
}
