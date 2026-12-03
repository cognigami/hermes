package contracts

import (
	"encoding/json"
	"errors"
	"time"
)

// WorkflowRegistration binds a sealed initial graph and a deterministic leaf
// adapter. Settings and decision files are application data, not Hermes rules.
type WorkflowRegistration struct {
	SchemaVersion     int        `json:"schema_version"`
	RequestID         string     `json:"request_id"`
	WorkflowID        string     `json:"workflow_id"`
	Contract          string     `json:"contract"`
	RuntimeDigest     string     `json:"runtime_digest"`
	Settings          Artifact   `json:"settings"`
	Initial           Submission `json:"initial"`
	DecisionUnit      string     `json:"decision_unit,omitempty"`
	DecisionPath      string     `json:"decision_path,omitempty"`
	ApplicationState  *Artifact  `json:"application_state,omitempty"`
	MaxSubmittedUnits *int64     `json:"max_submitted_units,omitempty"`
}

func (r WorkflowRegistration) Validate() error {
	if version(r.SchemaVersion) != nil || !id(r.RequestID) || !id(r.WorkflowID) || !id(r.Contract) || !validDigest(r.RuntimeDigest) || !workflowDecisionPair(r.DecisionUnit, r.DecisionPath, r.ApplicationState != nil) {
		return errors.New("invalid workflow registration")
	}
	if err := r.Settings.Validate(); err != nil {
		return err
	}
	if r.ApplicationState != nil {
		if err := workflowMetadataRef(*r.ApplicationState); err != nil {
			return err
		}
	}
	if r.MaxSubmittedUnits != nil && (*r.MaxSubmittedUnits < 1 || int64(len(r.Initial.Units)) > *r.MaxSubmittedUnits) {
		return errors.New("initial graph exceeds submitted-unit allowance")
	}
	return nil
}

type WorkflowControl struct {
	SchemaVersion    int       `json:"schema_version"`
	RequestID        string    `json:"request_id"`
	WorkflowID       string    `json:"workflow_id"`
	ExpectedRevision int64     `json:"expected_revision"`
	Action           string    `json:"action"`
	TerminateAt      time.Time `json:"terminate_at,omitempty"`
}

func (r WorkflowControl) Validate() error {
	if version(r.SchemaVersion) != nil || !id(r.RequestID) || !id(r.WorkflowID) || r.ExpectedRevision < 1 || (r.Action != "stop" && r.Action != "resume") || (r.Action == "stop" && r.TerminateAt.IsZero()) {
		return errors.New("invalid workflow control")
	}
	return nil
}

type WorkflowStatus struct {
	SchemaVersion     int           `json:"schema_version"`
	WorkflowID        string        `json:"workflow_id"`
	Revision          int64         `json:"revision"`
	State             string        `json:"state"`
	Stage             int64         `json:"stage"`
	RunID             string        `json:"run_id"`
	CreatedAt         time.Time     `json:"created_at"`
	Elapsed           time.Duration `json:"elapsed_ns"`
	SubmittedUnits    int64         `json:"submitted_units"`
	MaxSubmittedUnits *int64        `json:"max_submitted_units,omitempty"`
	Reason            string        `json:"reason,omitempty"`
}

// Input paths are relative to the private invocation directory. Reference-mode
// workflows stage only the current reference manifest and one application catalogue,
// in addition to settings and an optional designated canonical decision. Artifact
// references inside those files are not recursive staging instructions.
type WorkflowAdapterInput struct {
	SchemaVersion        int       `json:"schema_version"`
	WorkflowID           string    `json:"workflow_id"`
	Stage                int64     `json:"stage"`
	Contract             string    `json:"contract"`
	RuntimeDigest        string    `json:"runtime_digest"`
	CandidateDigest      string    `json:"candidate_digest,omitempty"`
	Decision             Artifact  `json:"decision,omitzero"`
	Settings             Artifact  `json:"settings"`
	DecisionFile         string    `json:"decision_file,omitempty"`
	SettingsFile         string    `json:"settings_file"`
	AcceptedResults      *Artifact `json:"accepted_results,omitempty"`
	AcceptedResultsFile  string    `json:"accepted_results_file,omitempty"`
	ApplicationState     *Artifact `json:"application_state,omitempty"`
	ApplicationStateFile string    `json:"application_state_file,omitempty"`
}

func (r WorkflowAdapterInput) Validate() error {
	if version(r.SchemaVersion) != nil || !id(r.WorkflowID) || r.Stage < 0 || !id(r.Contract) || !validDigest(r.RuntimeDigest) || !ValidPath(r.SettingsFile) {
		return errors.New("invalid workflow adapter input")
	}
	if err := r.Settings.Validate(); err != nil {
		return err
	}
	referenceMode := r.ApplicationState != nil
	if referenceMode != (r.AcceptedResults != nil) {
		return errors.New("workflow references and application state must be paired")
	}
	paths := []string{r.SettingsFile}
	if r.DecisionFile != "" {
		if !validDigest(r.CandidateDigest) {
			return errors.New("workflow decision candidate missing")
		}
		if err := r.Decision.Validate(); err != nil {
			return err
		}
		paths = append(paths, r.DecisionFile)
	} else if !referenceMode || r.CandidateDigest != "" || r.Decision != (Artifact{}) {
		return errors.New("workflow decision missing or partially supplied")
	}
	if referenceMode {
		if err := workflowMetadataRef(*r.AcceptedResults); err != nil {
			return err
		}
		if err := workflowMetadataRef(*r.ApplicationState); err != nil {
			return err
		}
		paths = append(paths, r.AcceptedResultsFile, r.ApplicationStateFile)
	} else if r.AcceptedResultsFile != "" || r.ApplicationStateFile != "" {
		return errors.New("workflow metadata path without reference")
	}
	seen := make(map[string]bool, len(paths))
	for _, path := range paths {
		if !ValidPath(path) || seen[path] {
			return errors.New("invalid or duplicate workflow input path")
		}
		seen[path] = true
	}
	return nil
}

type WorkflowNext struct {
	Submission        Submission                 `json:"submission"`
	DecisionUnit      string                     `json:"decision_unit,omitempty"`
	DecisionPath      string                     `json:"decision_path,omitempty"`
	ApplicationState  *Artifact                  `json:"application_state,omitempty"`
	MetadataArtifacts []WorkflowMetadataArtifact `json:"metadata_artifacts,omitempty"`
}

func (r WorkflowNext) Validate() error {
	if !id(r.Submission.RunID) || !id(r.Submission.RequestID) || !workflowDecisionPair(r.DecisionUnit, r.DecisionPath, r.ApplicationState != nil) {
		return errors.New("invalid workflow successor")
	}
	if err := ValidateGraph(r.Submission.Units); err != nil {
		return err
	}
	if r.ApplicationState != nil {
		if err := workflowMetadataRef(*r.ApplicationState); err != nil {
			return err
		}
	}
	found := r.DecisionUnit == ""
	referenced := map[Artifact]bool{}
	for _, u := range r.Submission.Units {
		found = found || u.UnitID == r.DecisionUnit
		for _, ref := range u.Inputs {
			referenced[ref] = true
		}
	}
	if !found {
		return errors.New("decision unit missing from successor")
	}
	for _, p := range r.Submission.Packages {
		for _, ref := range p.Preparation {
			referenced[ref] = true
		}
	}
	if len(r.MetadataArtifacts) > MaxUnits {
		return errors.New("too many workflow metadata artifacts")
	}
	seen := map[string]bool{}
	for _, metadata := range r.MetadataArtifacts {
		if r.ApplicationState == nil || seen[metadata.Artifact.Digest] || !referenced[metadata.Artifact] {
			return errors.New("unscoped or duplicate workflow metadata artifact")
		}
		if err := metadata.Validate(); err != nil {
			return err
		}
		seen[metadata.Artifact.Digest] = true
	}
	return nil
}

type WorkflowAdapterOutput struct {
	SchemaVersion int           `json:"schema_version"`
	Next          *WorkflowNext `json:"next,omitempty"`
	StopReason    string        `json:"stop_reason,omitempty"`
}

func (r WorkflowAdapterOutput) Validate() error {
	if version(r.SchemaVersion) != nil || (r.Next == nil) == (r.StopReason == "") || len(r.StopReason) > 4096 {
		return errors.New("adapter must return exactly a successor or prescribed stop")
	}
	data, err := json.Marshal(r)
	if err != nil || len(data) > MaxMetadataBytes {
		return errors.New("workflow adapter output exceeds metadata bound")
	}
	if r.Next != nil {
		return r.Next.Validate()
	}
	return nil
}

func workflowDecisionPair(unit, path string, optional bool) bool {
	return optional && unit == "" && path == "" || id(unit) && ValidPath(path)
}

func workflowMetadataRef(ref Artifact) error {
	if err := ref.Validate(); err != nil {
		return err
	}
	if ref.Size > MaxMetadataBytes {
		return errors.New("workflow metadata artifact exceeds metadata bound")
	}
	return nil
}

// WorkflowMetadataArtifact contains exact small successor input bytes. It grants
// publication, not scientific acceptance or application-state replacement rights.
// Standard JSON encodes Data as base64; that expansion shares the whole output cap.
type WorkflowMetadataArtifact struct {
	Artifact Artifact `json:"artifact"`
	Data     []byte   `json:"data_base64"`
}

func (r WorkflowMetadataArtifact) Validate() error {
	if err := workflowMetadataRef(r.Artifact); err != nil {
		return err
	}
	if int64(len(r.Data)) != r.Artifact.Size || Hash(r.Data) != r.Artifact.Digest {
		return errors.New("workflow metadata artifact bytes differ from reference")
	}
	return nil
}

// WorkflowAcceptedResults projects canonical accepted metadata for one complete
// stage. Candidate is preserved exactly, especially its identity-bearing file order.
type WorkflowAcceptedResults struct {
	SchemaVersion int                      `json:"schema_version"`
	WorkflowID    string                   `json:"workflow_id"`
	Stage         int64                    `json:"stage"`
	RunID         string                   `json:"run_id"`
	Results       []WorkflowAcceptedResult `json:"results"`
}

type WorkflowAcceptedResult struct {
	CandidateDigest string    `json:"candidate_digest"`
	Validator       string    `json:"validator"`
	Candidate       Candidate `json:"candidate"`
}

func (r WorkflowAcceptedResults) Validate() error {
	if version(r.SchemaVersion) != nil || !id(r.WorkflowID) || r.Stage < 0 || !id(r.RunID) || len(r.Results) == 0 || len(r.Results) > MaxUnits {
		return errors.New("invalid workflow accepted-result manifest")
	}
	previous := ""
	for _, result := range r.Results {
		if !id(result.Validator) || result.Candidate.UnitID <= previous {
			return errors.New("invalid or unordered workflow accepted result")
		}
		if err := result.Candidate.Validate(); err != nil {
			return err
		}
		digest, err := Digest(result.Candidate)
		if err != nil || digest != result.CandidateDigest {
			return errors.New("workflow accepted candidate digest mismatch")
		}
		previous = result.Candidate.UnitID
	}
	data, err := json.Marshal(r)
	if err != nil || len(data) > MaxMetadataBytes {
		return errors.New("workflow accepted-result manifest exceeds metadata bound")
	}
	return nil
}
