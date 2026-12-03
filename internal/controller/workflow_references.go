package controller

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"hermes/internal/contracts"
)

// The original workflow_stages schema requires a non-null membership FK. An
// empty decision_path denotes no decision; its lexicographically first member
// is only a storage anchor, never an application decision or selection rule.
func workflowStageAnchor(decision string, units []contracts.Unit) string {
	if decision != "" {
		return decision
	}
	anchor := ""
	for _, u := range units {
		if anchor == "" || u.UnitID < anchor {
			anchor = u.UnitID
		}
	}
	return anchor
}

func workflowStateExists(tx *sql.Tx, state contracts.Artifact) error {
	if err := state.Validate(); err != nil {
		return err
	}
	if state.Size > contracts.MaxMetadataBytes {
		return errors.New("workflow application state exceeds metadata limit")
	}
	return artifactExists(tx, state)
}

// State is part of the already committed successor intent, not a parallel
// ledger. Only the immediately preceding stage is consulted on recovery.
func workflowApplicationState(tx *sql.Tx, x workflowSnapshot) (contracts.Artifact, error) {
	if x.status.Stage == 0 {
		return *x.registration.ApplicationState, nil
	}
	var data []byte
	if err := tx.QueryRow(`SELECT output FROM workflow_intents WHERE workflow_id=? AND from_stage=? AND created_run=?`, x.status.WorkflowID, x.status.Stage-1, x.status.RunID).Scan(&data); err != nil {
		return contracts.Artifact{}, err
	}
	var previous contracts.WorkflowAdapterOutput
	if err := json.Unmarshal(data, &previous); err != nil {
		return contracts.Artifact{}, err
	}
	if previous.Next == nil || previous.Next.ApplicationState == nil {
		return contracts.Artifact{}, errors.New("committed workflow successor has no application state")
	}
	return *previous.Next.ApplicationState, nil
}

// Project only this run's canonical accepted metadata. SQL order sorts the
// outer entries; Candidate, including its file array, is preserved verbatim as
// a value so its original candidate digest remains meaningful.
func workflowAcceptedResults(tx *sql.Tx, x workflowSnapshot) (contracts.WorkflowAcceptedResults, []byte, error) {
	manifest := contracts.WorkflowAcceptedResults{SchemaVersion: 1, WorkflowID: x.status.WorkflowID, Stage: x.status.Stage, RunID: x.status.RunID, Results: []contracts.WorkflowAcceptedResult{}}
	size := len(encoded(manifest))
	if size > contracts.MaxMetadataBytes {
		return manifest, nil, errors.New("workflow accepted results exceed metadata limit")
	}
	rows, err := tx.Query(`SELECT u.unit_id,d.spec,d.definition,a.candidate,a.validator,c.run_id,c.unit_id,c.assignment_id,c.state,c.manifest FROM run_units u LEFT JOIN definitions d ON d.unit_id=u.unit_id LEFT JOIN acceptances a ON a.run_id=u.run_id AND a.unit_id=u.unit_id LEFT JOIN candidates c ON c.digest=a.candidate WHERE u.run_id=? ORDER BY u.unit_id`, x.status.RunID)
	if err != nil {
		return manifest, nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var unit, spec, digest, validator, candidateRun, candidateUnit, assignment, state string
		var definition, raw []byte
		if err = rows.Scan(&unit, &spec, &definition, &digest, &validator, &candidateRun, &candidateUnit, &assignment, &state, &raw); err != nil {
			return manifest, nil, err
		}
		if len(raw) > contracts.MaxMetadataBytes {
			return manifest, nil, errors.New("workflow candidate exceeds metadata limit")
		}
		var pinned contracts.Unit
		if err = json.Unmarshal(definition, &pinned); err != nil {
			return manifest, nil, err
		}
		var candidate contracts.Candidate
		if err = json.Unmarshal(raw, &candidate); err != nil {
			return manifest, nil, err
		}
		if err = candidate.Validate(); err != nil {
			return manifest, nil, err
		}
		actual, err := contracts.Digest(candidate)
		if err != nil {
			return manifest, nil, err
		}
		if pinned.UnitID != unit || pinned.SpecDigest != spec || candidate.UnitID != unit || candidate.SpecDigest != spec || validator != pinned.Validator || actual != digest || candidateRun != x.status.RunID || candidateUnit != unit || candidate.AssignmentID != assignment || state != "valid" {
			return manifest, nil, errors.New("canonical accepted result identity/validator mismatch")
		}
		for _, file := range candidate.Files {
			if err = artifactExists(tx, file.Artifact); err != nil {
				return manifest, nil, err
			}
		}
		entry := contracts.WorkflowAcceptedResult{CandidateDigest: digest, Validator: validator, Candidate: candidate}
		size += len(encoded(entry))
		if len(manifest.Results) != 0 {
			size++ // Comma between entries in the otherwise unchanged envelope.
		}
		if size > contracts.MaxMetadataBytes {
			return manifest, nil, errors.New("workflow accepted results exceed metadata limit")
		}
		manifest.Results = append(manifest.Results, entry)
	}
	if err = rows.Err(); err != nil {
		return manifest, nil, err
	}
	if len(manifest.Results) == 0 {
		return manifest, nil, errors.New("workflow stage has no accepted units")
	}
	return manifest, encoded(manifest), nil
}

func loadWorkflowReferences(tx *sql.Tx, x *workflowSnapshot) error {
	state, err := workflowApplicationState(tx, *x)
	if err != nil {
		return err
	}
	if err = workflowStateExists(tx, state); err != nil {
		return err
	}
	_, data, err := workflowAcceptedResults(tx, *x)
	if err != nil {
		return err
	}
	x.acceptedResultsBytes = data
	x.input.AcceptedResults = &contracts.Artifact{Digest: contracts.Hash(data), Size: int64(len(data)), MediaType: "application/json"}
	x.input.AcceptedResultsFile = "accepted-results.json"
	x.input.ApplicationState = &state
	x.input.ApplicationStateFile = "application-state.json"
	return nil
}

// Publication owns normal ingress/storage admission and runs only after the
// snapshot transaction is closed. No accepted science payload is opened here.
func (c *Controller) publishWorkflowInput(ctx context.Context, x workflowSnapshot) error {
	if x.output != nil || x.input.AcceptedResults == nil {
		return nil
	}
	ref := *x.input.AcceptedResults
	if len(x.acceptedResultsBytes) > contracts.MaxMetadataBytes || ref.Size != int64(len(x.acceptedResultsBytes)) || ref.Digest != contracts.Hash(x.acceptedResultsBytes) {
		return errors.New("workflow accepted-results publication changed")
	}
	return c.PublishArtifact(ctx, ref.Digest, ref.Size, "", bytes.NewReader(x.acceptedResultsBytes))
}

// Recheck carry authority against the fresh canonical snapshot before recording
// an intent. Inline adapter metadata can describe future work, never generate
// or override application state outside accepted-result validation.
func validateWorkflowReferences(tx *sql.Tx, x workflowSnapshot, output contracts.WorkflowAdapterOutput) error {
	if output.Next == nil {
		return nil
	}
	next := output.Next
	if x.registration.ApplicationState == nil {
		if next.ApplicationState != nil || len(next.MetadataArtifacts) != 0 || next.DecisionUnit == "" || next.DecisionPath == "" {
			return errors.New("legacy workflow cannot use reference continuation fields")
		}
		return nil
	}
	if next.ApplicationState == nil {
		return errors.New("workflow successor must explicitly carry application state")
	}
	state := *next.ApplicationState
	if err := workflowStateExists(tx, state); err != nil {
		return err
	}
	if x.input.ApplicationState != nil && state == *x.input.ApplicationState {
		return nil
	}
	var manifest contracts.WorkflowAcceptedResults
	if err := json.Unmarshal(x.acceptedResultsBytes, &manifest); err != nil {
		return err
	}
	for _, accepted := range manifest.Results {
		for _, file := range accepted.Candidate.Files {
			if file.Artifact == state {
				return nil
			}
		}
	}
	return errors.New("workflow application state must be retained or a current accepted result file")
}
