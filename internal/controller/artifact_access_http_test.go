package controller

import (
	"io"
	"net/http"
	"strings"
	"testing"

	"hermes/internal/contracts"
	"hermes/internal/controllerclient"
)

func ScenarioArtifactHTTPMethodScopeAndOwnershipOrdering(t *testing.T, constructors HTTPConstructors) {
	c, assignment, refs := artifactDownloadFixture(t)
	wire := fcpWire(t, constructors.Plain(c))
	request := func(client *controllerclient.Client, method, path, body, size, byteRange string, want int, wantBody string) {
		t.Helper()
		req, err := http.NewRequest(method, client.URL+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if size != "" {
			req.Header.Set("X-Artifact-Size", size)
		}
		if byteRange != "" {
			req.Header.Set("Range", byteRange)
		}
		response, err := client.HTTP.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		data, readErr := io.ReadAll(response.Body)
		closeErr := response.Body.Close()
		if readErr != nil || closeErr != nil || response.StatusCode != want || string(data) != wantBody {
			t.Fatalf("%s %s: status=%d body=%q read=%v close=%v", method, path, response.StatusCode, data, readErr, closeErr)
		}
	}
	input := "/v1/artifacts/" + refs[1].Digest
	assigned := input + "?assignment=" + assignment.AssignmentID
	request(wire.generatedWorker, http.MethodGet, assigned, "", "", "bytes=1-2", http.StatusPartialContent, "np")
	request(wire.generatedWorker, http.MethodPut, input+"?assignment=missing", "", "not-a-size", "", http.StatusForbidden, "assignment required\n")
	request(wire.generatedWorker, http.MethodDelete, input+"?assignment=missing", "", "", "", http.StatusForbidden, "assignment required\n")
	request(wire.generatedWorker, http.MethodDelete, assigned, "", "", "", http.StatusForbidden, "forbidden\n")
	request(wire.generatedWorker, http.MethodGet, "/v1/artifacts/bad?assignment=missing", "", "", "", http.StatusBadRequest, "invalid digest\n")
	output := "new output"
	digest := contracts.Hash([]byte(output))
	outputPath := "/v1/artifacts/" + digest
	request(wire.generatedWorker, http.MethodPut, outputPath+"?assignment="+assignment.AssignmentID, output, "10", "", http.StatusOK, "{\"schema_version\":1,\"published\":true}\n")
	request(wire.generatedWorker, http.MethodGet, outputPath+"?assignment="+assignment.AssignmentID, "", "", "", http.StatusForbidden, "artifact not assigned\n")
	request(wire.operator, http.MethodGet, outputPath+"?assignment=missing", "", "", "", http.StatusOK, output)
	// An operator's upload likewise ignores the worker-only assignment selector.
	request(wire.operator, http.MethodPut, outputPath+"?assignment=missing", output, "10", "", http.StatusOK, "{\"schema_version\":1,\"published\":true}\n")
	// EOF can precede the handler's deferred metadata release. Join the synthetic
	// server before inspecting durable/physical admission cleanup.
	wire.server.Close()
	if ingressCount(t, c, "ingress_transfers") != 0 || len(c.transferSlots) != 0 {
		t.Fatal("completed/refused wire transfers leaked admission")
	}
}
