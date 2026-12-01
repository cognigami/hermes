package controller

import (
	"context"
	"encoding/json"
	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"testing"
)

// These fixtures never execute prepared source. The existing local TLS peer
// supplies an ambiguous Save v7, followed by exact metadata/status responses.
// Mutating callback arguments must not redirect either recovery or observation.
func TestManagedCPUSetupCannotRedirectDurableVersionThroughOwnerPointers(t *testing.T) {
	for _, phase := range []string{"unverified-candidate", "verified-execution", "source-arguments", "plan-arguments"} {
		t.Run(phase, func(t *testing.T) {
			fixture := cmNew(t)
			c := fixture.f.c
			if _, err := cmAdvance(t, c, fixture, fixture.setup, nil); err != nil {
				t.Fatal(err)
			}
			unknown, err := cmAdvance(t, c, fixture, fixture.setup, nil)
			if err == nil || unknown.CandidateExecution == nil || unknown.CandidateExecution.Version != 7 || unknown.Execution != nil || unknown.PreparedSource == nil {
				t.Fatal("fixture did not retain ambiguous v7 and source", unknown, err)
			}
			originalSource := *unknown.PreparedSource
			fixture.correlate.Store(1)
			if phase == "verified-execution" {
				resolved, err := cmAdvance(t, c, fixture, fixture.setup, nil)
				if err != nil || resolved.Execution == nil || resolved.Execution.Version != 7 {
					t.Fatal("fixture did not verify original v7", resolved, err)
				}
			}
			if err := c.Close(); err != nil {
				t.Fatal(err)
			}
			c, err = Open(fixture.f.cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()

			var correctRequests, foreignRequests atomic.Int64
			callbackCalled := false
			mutate := func(ctx context.Context, owner ManagedSession, plan kaggle.StagePlan, pinned *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
				callbackCalled = true
				if pinned == nil || pinned.SHA256 != originalSource.Digest {
					t.Fatal("recovery callback did not receive original source")
				}
				cfg, err := fixture.setup(ctx, owner, plan, pinned)
				if err != nil {
					return cfg, err
				}
				if phase == "unverified-candidate" {
					if owner.CandidateExecution == nil {
						t.Fatal("missing callback candidate")
					}
					owner.CandidateExecution.Version = 8
				} else if phase == "verified-execution" {
					if owner.Execution == nil {
						t.Fatal("missing callback execution")
					}
					owner.Execution.Version = 8
				} else if phase == "plan-arguments" {
					plan.Bundle.Bundle.KaggleCPU.Profile.ID = "callback-profile"
					plan.Bundle.Bundle.Members[0].Work.Assignment.Units[0].UnitID = "callback-unit"
					plan.Bundle.Bundle.Members[0].Work.Units[0].SpecDigest = contracts.Hash([]byte("callback-spec"))
					plan.Bundle.Bundle.RuntimeRefs[0].Executable.Size++
					plan.Bundle.Bundle.Blobs[0].Size++
				} else {
					if owner.PreparedSource == nil {
						t.Fatal("missing callback source reference")
					}
					owner.PreparedSource.Digest = contracts.Hash([]byte("callback-selected source"))
					owner.PreparedSource.Size++
					pinned.Text = "callback-selected replacement must not run"
					pinned.SHA256 = contracts.Hash([]byte(pinned.Text))
					pinned.Binding.Input.Version++
				}
				client := *cfg.Client
				transport := client.Transport
				client.Transport = cmRoundTripper(func(request *http.Request) (*http.Response, error) {
					if strings.HasSuffix(request.URL.Path, "/GetKernel") || strings.HasSuffix(request.URL.Path, "/GetKernelSessionStatus") {
						if request.GetBody == nil {
							t.Fatal("exact-version RPC body cannot be inspected")
						}
						body, err := request.GetBody()
						if err != nil {
							t.Fatal(err)
						}
						var version struct {
							Label string `json:"versionLabel"`
						}
						err = json.NewDecoder(body).Decode(&version)
						body.Close()
						if err != nil {
							t.Fatal(err)
						}
						if version.Label == "v7" {
							correctRequests.Add(1)
						} else {
							foreignRequests.Add(1)
						}
					}
					return transport.RoundTrip(request)
				})
				cfg.Client = &client
				return cfg, nil
			}
			_, advanceErr := cmAdvance(t, c, fixture, mutate, nil)
			if !callbackCalled {
				t.Fatal("fixture never exercised the setup callback")
			}
			if foreignRequests.Load() != 0 {
				t.Fatal("callback pointer mutation redirected authority away from durable v7", foreignRequests.Load(), advanceErr)
			}
			// Refusing the mutated configuration before IO is also safe. Successful
			// recovery/observation, however, must have actually addressed exact v7.
			wantRequests := int64(1)
			if phase == "verified-execution" {
				// Observation now reads status AND freshly correlates the original
				// exact version before qualifying logical execution capacity.
				wantRequests = 2
			}
			if advanceErr == nil && correctRequests.Load() != wantRequests {
				t.Fatal("successful operation did not address original exact v7 for every RPC", correctRequests.Load(), wantRequests)
			}
			saved, err := c.ManagedSession(context.Background(), fixture.owner.ID)
			if err != nil {
				t.Fatal(err)
			}
			if saved.CandidateExecution == nil || saved.CandidateExecution.Version != 7 || saved.PreparedSource == nil || *saved.PreparedSource != originalSource {
				t.Fatal("callback mutation changed retained identity/source", saved)
			}
			qualifiedTerminal := phase == "verified-execution" && advanceErr == nil
			if saved.ExecutionTerminal != qualifiedTerminal || saved.SlotHeld == qualifiedTerminal {
				t.Fatal("execution capacity did not follow the original exact-version evidence", saved)
			}
			if saved.Execution != nil && saved.Execution.Version != 7 {
				t.Fatal("callback mutation promoted a foreign execution", saved)
			}
			if phase == "verified-execution" && saved.Execution == nil {
				t.Fatal("callback mutation erased verified original execution")
			}
			if fixture.saves.Load() != 1 {
				t.Fatal("callback mutation caused another SaveKernel", fixture.saves.Load())
			}
			bundle, err := c.FiniteBundle(context.Background(), fixture.owner.BundleID)
			if err != nil {
				t.Fatal(err)
			}
			if err = bundle.Validate(); err != nil || bundle.BundleDigest != fixture.env.BundleDigest {
				t.Fatal("callback changed sealed plan authority", err)
			}
		})
	}
}

func TestManagedCPUUnavailablePinnedSourceCannotRerenderOrDispatch(t *testing.T) {
	for _, failure := range []string{"missing-file", "same-size-digest-mismatch"} {
		t.Run(failure, func(t *testing.T) {
			fixture := cmNew(t)
			c := fixture.f.c
			owner, err := cmAdvance(t, c, fixture, fixture.setup, nil)
			if err != nil || owner.PreparedSource == nil || owner.Phase != ManagedStaged {
				t.Fatal("fixture source was not durably pinned", owner, err)
			}
			original := *owner.PreparedSource
			file, err := c.store.Open(original.Digest)
			if err != nil {
				t.Fatal(err)
			}
			path := file.Name()
			if err = file.Close(); err != nil {
				t.Fatal(err)
			}
			// Negative supplied-filesystem fixtures deliberately remove or corrupt the
			// protected retained source. They do not establish supported repair/GC.
			if failure == "missing-file" {
				if err = os.Remove(path); err != nil {
					t.Fatal(err)
				}
			} else {
				body := []byte(fixture.source.Text)
				body[len(body)-1] ^= 1
				if contracts.Hash(body) == original.Digest {
					t.Fatal("fixture did not alter source bytes")
				}
				if err = os.WriteFile(path, body, 0600); err != nil {
					t.Fatal(err)
				}
			}
			setupCalls := 0
			replacement := func(ctx context.Context, owner ManagedSession, plan kaggle.StagePlan, pinned *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
				setupCalls++
				cfg, err := fixture.setup(ctx, owner, plan, pinned)
				cfg.Source = fixture.source
				return cfg, err
			}
			_, err = cmAdvance(t, c, fixture, replacement, nil)
			if err == nil {
				t.Fatal("unavailable/changed pinned source was silently regenerated")
			}
			if setupCalls != 0 || fixture.saves.Load() != 0 || fixture.gets.Load() != 0 {
				t.Fatal("bad pinned source reached setup/rerender/provider IO", setupCalls, fixture.saves.Load(), fixture.gets.Load())
			}
			saved, err := c.ManagedSession(context.Background(), owner.ID)
			if err != nil {
				t.Fatal(err)
			}
			if saved.PreparedSource == nil || *saved.PreparedSource != original || !saved.SlotHeld || saved.Execution != nil || saved.CandidateExecution != nil || saved.ExecutionTerminal || saved.ActiveInstance != "" || saved.Phase != ManagedStaged {
				t.Fatal("source failure changed durable authority or released owner", saved)
			}
			var retained int64
			if err = c.db.QueryRow("SELECT size FROM artifacts WHERE digest=?", original.Digest).Scan(&retained); err != nil || retained != original.Size {
				t.Fatal("source failure removed verified retained-byte charge", retained, err)
			}
		})
	}
}
