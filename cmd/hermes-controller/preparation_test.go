package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
	"hermes/internal/contracts"
)

func TestPreparationCommandOfflineInspectRetireReplay(t *testing.T) {
	f := cmsNew(t)
	if err := f.c.Close(); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	root := f.controllerConfig.Root
	inspect := func(owner string) contracts.PreparationOwner {
		t.Helper()
		var out bytes.Buffer
		handled, err := runPreparationCommand(ctx, []string{"preparation-inspect", "--root", root, "--owner", owner}, &out)
		if !handled || err != nil {
			t.Fatalf("inspect: handled=%v error=%v", handled, err)
		}
		var inventory contracts.PreparationInventory
		if err := contracts.Decode(&out, &inventory); err != nil || len(inventory.Owners) != 1 {
			t.Fatalf("inventory: %v %+v", err, inventory)
		}
		return inventory.Owners[0]
	}
	original := inspect(f.owner.ID)
	if !original.CanRetire || original.InspectionToken == "" {
		t.Fatalf("original preparation: %+v", original)
	}
	request := contracts.PreparationRetireRequest{SchemaVersion: 1, RequestID: "original-retire", OwnerID: original.OwnerID, ExpectedInspectionToken: original.InspectionToken, Reason: "Explicitly abandon this synthetic never-submitted preparation"}
	file := filepath.Join(t.TempDir(), "retire.json")
	cmsWrite(t, file, request)
	command := []string{"preparation-retire", "--root", root, file}
	var first, replay bytes.Buffer
	if handled, err := runPreparationCommand(ctx, command, &first); !handled || err != nil {
		t.Fatalf("retire: %v %v", handled, err)
	}
	var receipt contracts.PreparationRetireResult
	if err := json.Unmarshal(first.Bytes(), &receipt); err != nil || receipt.ClosureReason != "cpu_operator_abandoned_pre_submit" || receipt.RetiredMembers != 1 || receipt.RefundedUnits != 1 {
		t.Fatalf("retirement receipt: %v %+v", err, receipt)
	}
	if _, err := runPreparationCommand(ctx, command, &replay); err != nil || first.String() != replay.String() {
		t.Fatalf("idempotent replay: %v", err)
	}
	request.Reason = "different request body"
	cmsWrite(t, file, request)
	var rejected bytes.Buffer
	if _, err := runPreparationCommand(ctx, command, &rejected); err == nil || rejected.Len() != 0 {
		t.Fatal("changed-body retirement replay accepted or emitted a receipt")
	}
	closed := inspect(original.OwnerID)
	if closed.CanRetire || closed.Phase != "closed" {
		t.Fatalf("closed original: %+v", closed)
	}
	if other := inspect(f.other.ID); !other.CanRetire {
		t.Fatalf("unselected owner changed: %+v", other)
	}
	if f.calls.Load() != 0 {
		t.Fatal("offline preparation invoked the synthetic provider")
	}
}

func TestPreparationCommandRejectsLiveRootAndInvalidRequests(t *testing.T) {
	f := cmsNew(t)
	var out bytes.Buffer
	if _, err := runPreparationCommand(context.Background(), []string{"preparation-inspect", "--root", f.controllerConfig.Root}, &out); err == nil || out.Len() != 0 {
		t.Fatal("live-root inspection was admitted")
	}
	root := t.TempDir()
	for _, body := range []string{
		`{"schema_version":1,"request_id":"cancel","owner_id":"managed-original","expected_inspection_token":"` + contracts.Hash([]byte("inspection")) + `","expected_origin":"https://www.googleapis.com","reason":"explicit cancellation"}`,
		`{"create_url":"https://www.googleapis.com/PRIVATE-CAPABILITY"}`,
	} {
		file := filepath.Join(t.TempDir(), "cancel.json")
		if err := os.WriteFile(file, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
		out.Reset()
		_, err := runPreparationCommand(context.Background(), []string{"preparation-cancel-upload", "--root", root, file}, &out)
		if err == nil || out.Len() != 0 || strings.Contains(err.Error(), "PRIVATE-CAPABILITY") {
			t.Fatal("invalid request accepted, exposed its contents, or emitted a receipt")
		}
	}
	entries, err := os.ReadDir(root)
	if err != nil || len(entries) != 0 {
		t.Fatalf("invalid request initialized controller root: %v", err)
	}
	for _, args := range [][]string{
		{"preparation-inspect", "--root", "relative"},
		{"preparation-inspect", "--root", root, "--owner", "original", "--after", "other"},
		{"preparation-retire", "--root", root},
		{"preparation-cancel-upload", "--root", root, "--owner", "original", "request.json"},
	} {
		out.Reset()
		if handled, err := runPreparationCommand(context.Background(), args, &out); !handled || err == nil || out.Len() != 0 {
			t.Fatal("invalid command shape accepted")
		}
	}
	if handled, err := runPreparationCommand(context.Background(), []string{"unrelated-service-command"}, &out); handled || err != nil {
		t.Fatal("preparation dispatch captured normal service command")
	}
}

func TestPreparationRequestFileIsStrictBoundedRegular(t *testing.T) {
	dir := t.TempDir()
	regular := filepath.Join(dir, "request.json")
	if err := os.WriteFile(regular, []byte(`{"schema_version":1} {"schema_version":1}`), 0600); err != nil {
		t.Fatal(err)
	}
	var request contracts.PreparationRetireRequest
	if err := readPreparationRequest(regular, &request); err == nil {
		t.Fatal("trailing JSON accepted")
	}
	if err := os.WriteFile(regular, bytes.Repeat([]byte(" "), contracts.MaxMetadataBytes+1), 0600); err != nil {
		t.Fatal(err)
	}
	if err := readPreparationRequest(regular, &request); err == nil {
		t.Fatal("oversized request accepted")
	}
	link := filepath.Join(dir, "link.json")
	if err := os.Symlink(regular, link); err != nil {
		t.Fatal(err)
	}
	if err := readPreparationRequest(link, &request); err == nil {
		t.Fatal("symlink request accepted")
	}
	fifo := filepath.Join(dir, "fifo.json")
	if err := unix.Mkfifo(fifo, 0600); err != nil {
		t.Fatal(err)
	}
	if err := readPreparationRequest(fifo, &request); err == nil {
		t.Fatal("nonregular request accepted")
	}
}
