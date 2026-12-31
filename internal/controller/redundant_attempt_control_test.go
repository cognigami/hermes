package controller

import (
	"bytes"
	"context"
	"hermes/internal/contracts"
	"hermes/internal/controllerclient"
	"testing"
	"time"
)

// These normal-API metadata/real-validator controls use the pre-existing exact
// terminal-proof retry path. Actual asynchronous mixed-winner native execution
// is covered separately; no live ownership or acceptance is fabricated here.
func ScenarioRedundantAttemptControlRequiresEveryMemberAccepted(t *testing.T, constructors HTTPConstructors) {
	for _, scenario := range []struct {
		winner  string
		bounded bool
	}{
		{"late-old", false}, {"current-retry", false}, {"all-self", false},
		{"late-old", true}, {"current-retry", true}, {"all-self", true},
	} {
		winner := scenario.winner
		name := winner + "/control-only"
		if scenario.bounded {
			name = winner + "/bounded"
		}
		t.Run(name, func(t *testing.T) {
			f := setup(t, constructors)
			f.stopValidation()
			if scenario.bounded {
				// Keep historical bounded-drain coverage explicit; production native
				// defaults must not manufacture these fixture clocks.
				f.c.cfg.StopAfter, f.c.cfg.TerminateAfter, f.c.cfg.HandoffAfter = 5*time.Minute, 6*time.Minute, 7*time.Minute
			}
			ctx := context.Background()
			submission := oneSubmission("redundant-" + winner)
			needed := submission.Units[0]
			needed.UnitID = "still-needed"
			needed.SpecDigest = contracts.Hash([]byte(needed.UnitID))
			submission.Units = append(submission.Units, needed)
			submission.Packages[0].Units = append(submission.Packages[0].Units, contracts.UnitRef{UnitID: needed.UnitID, SpecDigest: needed.SpecDigest})
			if err := f.operator.Do(ctx, "POST", "/v1/runs", submission, nil); err != nil {
				t.Fatal(err)
			}
			poll := func(client *controllerclient.Client, worker, session, id string) contracts.Work {
				t.Helper()
				var work contracts.Work
				if err := client.Do(ctx, "POST", "/v1/poll", contracts.PollRequest{SchemaVersion: 1, RequestID: id, WorkerID: worker, SessionID: session}, &work); err != nil {
					t.Fatal(err)
				}
				if work.Assignment == nil || len(work.Assignment.Units) != 2 {
					t.Fatal("fixture did not reserve original two-member assignment")
				}
				return work
			}
			receipt := func(a contracts.Assignment, operation string) contracts.Receipt {
				return contracts.Receipt{SchemaVersion: 1, RequestID: a.AssignmentID + ":" + operation, AssignmentID: a.AssignmentID, WorkerID: a.WorkerID, SessionID: a.SessionID}
			}
			old := *poll(f.worker, "local", "old-session", "reserve-old").Assignment
			// Supplied positive no-live-execution/spool-loss proof is the existing retry
			// authority for this metadata fixture; it is not cloud/native execution proof.
			proof := contracts.LostSpoolResolution{Receipt: receipt(old, "terminal"), ExecutionTerminated: true, SpoolIrrecoverablyLost: true, EvidenceKind: "operator_exact_execution_terminated", Reason: "isolated metadata fixture has no live execution and no retained spool"}
			if err := f.operator.Do(ctx, "POST", "/v1/lost-spool", proof, nil); err != nil {
				t.Fatal(err)
			}
			retry := *poll(f.other, "other", "retry-session", "reserve-retry").Assignment
			publish := func(client *controllerclient.Client, a contracts.Assignment, unit contracts.Unit) {
				t.Helper()
				candidate, body := singleCandidate(a, unit)
				ref := candidate.Files[0].Artifact
				if err := client.Publish(ctx, ref.Digest, ref.Size, a.AssignmentID, bytes.NewReader(body)); err != nil {
					t.Fatal(err)
				}
				if err := client.Do(ctx, "POST", "/v1/candidate", contracts.CandidateReport{Receipt: receipt(a, "candidate-"+unit.UnitID), Candidate: candidate}, nil); err != nil {
					t.Fatal(err)
				}
			}
			control := func(client *controllerclient.Client, a contracts.Assignment) contracts.AssignmentControl {
				t.Helper()
				var result contracts.AssignmentControl
				if err := client.Do(ctx, "POST", "/v1/control/poll", receipt(a, "control-poll"), &result); err != nil {
					t.Fatal(err)
				}
				return result
			}
			none := func(client *controllerclient.Client, a contracts.Assignment) {
				t.Helper()
				if result := control(client, a); result.Revision != 0 || result.Action != "" {
					t.Fatal("still-needed/all-self/terminal assignment received drain", result)
				}
			}
			validate := func() {
				t.Helper()
				if err := f.c.validateNext(ctx); err != nil {
					t.Fatal(err)
				}
			}
			held := func(want int) {
				t.Helper()
				var allocations, owners int
				if err := f.c.db.QueryRow(`SELECT count(*) FROM allocation_reservations r JOIN assignments a ON a.id=r.assignment_id WHERE a.id=? AND a.final IS NULL AND NOT EXISTS(SELECT 1 FROM terminal_evidence t WHERE t.assignment_id=a.id)`, retry.AssignmentID).Scan(&allocations); err != nil {
					t.Fatal(err)
				}
				if err := f.c.db.QueryRow("SELECT count(*) FROM owners WHERE assignment_id=?", retry.AssignmentID).Scan(&owners); err != nil {
					t.Fatal(err)
				}
				if allocations != want || (want == 1 && owners != 2) || (want == 0 && owners != 0) {
					t.Fatal("cancellation intent/ACK changed ownership or released live allocation", allocations, owners)
				}
			}
			held(1)
			if winner == "all-self" {
				publish(f.other, retry, submission.Units[0])
			} else {
				publish(f.worker, old, submission.Units[0])
			}
			none(f.other, retry)
			validate()
			none(f.other, retry) // The other member is still needed.
			if winner == "current-retry" {
				// A noncanonical valid duplicate does not win or trigger cancellation.
				publish(f.other, retry, submission.Units[0])
				validate()
				none(f.other, retry)
				publish(f.other, retry, needed)
			} else if winner == "all-self" {
				publish(f.other, retry, needed)
			} else {
				publish(f.worker, old, needed)
			}
			none(f.other, retry) // Raw publication/pending validation is not acceptance.
			validate()
			var accepted int
			if err := f.c.db.QueryRow("SELECT count(*) FROM acceptances WHERE run_id=?", submission.RunID).Scan(&accepted); err != nil || accepted != 2 {
				t.Fatal("real validators did not produce both canonical acceptances", err)
			}
			canonical := func() {
				t.Helper()
				for _, unit := range submission.Units {
					expected := old.AssignmentID
					if winner == "all-self" || unit.UnitID == needed.UnitID && winner == "current-retry" {
						expected = retry.AssignmentID
					}
					var assignment string
					if err := f.c.db.QueryRow(`SELECT c.assignment_id FROM acceptances a JOIN candidates c ON c.digest=a.candidate WHERE a.run_id=? AND a.unit_id=?`, submission.RunID, unit.UnitID).Scan(&assignment); err != nil || assignment != expected {
						t.Fatal("later duplicate changed first validated winner", err)
					}
				}
			}
			canonical()
			held(1)
			none(f.worker, old) // Historical exact-terminal attempt is never drained.
			var revision int64
			var cutoff contracts.AssignmentControl
			if winner == "all-self" {
				none(f.other, retry) // No redundant member won by another attempt.
			} else {
				cutoff = control(f.other, retry)
				revision = cutoff.Revision
				if revision != 1 || cutoff.Action != "drain" || cutoff.TerminateAt.IsZero() || (!retry.TerminateAt.IsZero() && cutoff.TerminateAt.After(retry.TerminateAt)) {
					t.Fatal("all-accepted losing assignment did not receive explicit drain within its selected bounds", cutoff)
				}
				held(1)
				// Later valid duplicate outputs cannot change the canonical winner or
				// enqueue another control revision/renew the original cancellation cutoff.
				for _, unit := range submission.Units {
					publish(f.other, retry, unit)
					validate()
				}
				if repeated := control(f.other, retry); repeated != cutoff {
					t.Fatal("noncanonical duplicate renewed/repeated accepted-result drain", repeated)
				}
				ack := contracts.ControlAck{Receipt: receipt(retry, "control-ack"), Revision: revision, LastGrantIndex: len(retry.Units), LastGrantedUnitID: retry.Units[len(retry.Units)-1].UnitID}
				if err := f.other.Do(ctx, "POST", "/v1/control/ack", ack, nil); err != nil {
					t.Fatal(err)
				}
				held(1) // An acknowledged start gate is not positive leaf termination.
			}
			canonical()
			var targetControls int
			if err := f.c.db.QueryRow("SELECT count(*) FROM target_controls").Scan(&targetControls); err != nil || targetControls != 0 {
				t.Fatal("unit acceptance paused an unrelated worker/run", err)
			}
			final := contracts.FinalReport{Receipt: receipt(retry, "final")}
			for _, unit := range retry.Units {
				final.Completed = append(final.Completed, unit.UnitID)
			}
			if err := f.other.Do(ctx, "POST", "/v1/final", final, nil); err != nil {
				t.Fatal(err)
			}
			held(0)
		})
	}
}
