package main

import (
	"context"
	"net/http"
	"os"
	"testing"

	"hermes/internal/contracts"
)

func TestReceiveOutputArchiveMemoryVersionNegotiation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		headers []string
		want    int
		good    bool
	}{
		{"legacy", nil, 0, true}, {"v1", []string{"1"}, 1, true},
		{"v0-header", []string{"0"}, 0, false}, {"future", []string{"2"}, 0, false},
		{"duplicate", []string{"1", "1"}, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			action, limits, _, _, _, _ := archiveCLIFixture(t)
			client := workflowCLIClient(t, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set(contracts.OutputArchivePrefixHeader, "compact")
				for _, value := range tc.headers {
					w.Header().Add(contracts.OutputArchiveMemoryVersionHeader, value)
				}
				w.Header().Set("Trailer", contracts.OutputArchiveCompleteTrailer)
				w.Write([]byte("opaque"))
				w.Header().Set(contracts.OutputArchiveCompleteTrailer, "true")
			})
			stage, err := os.OpenRoot(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer stage.Close()
			prefix, version, size, err := receiveOutputArchive(context.Background(), client, contracts.OutputArchiveRequest{SchemaVersion: 1, Action: action, Limits: limits}, stage)
			if (err == nil) != tc.good || tc.good && (prefix != "compact" || version != tc.want || size != 6) {
				t.Fatal("archive version negotiation", version, size, err)
			}
		})
	}
}
