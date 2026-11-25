package agent

import (
	"errors"
	"hermes/internal/contracts"
	"path/filepath"
	"strings"
)

// Inputs are canonical real-directory paths, resolved by the trusted local
// boundary. An explicit publication root cannot contain (or be) private state.
func validatePublicationPaths(private, publication string) error {
	if !filepath.IsAbs(private) || !filepath.IsAbs(publication) || filepath.Clean(private) != private || filepath.Clean(publication) != publication {
		return errors.New("canonical absolute private/publication paths required")
	}
	contains := func(parent, child string) bool {
		relative, e := filepath.Rel(parent, child)
		return e == nil && relative != ".." && !strings.HasPrefix(relative, ".."+string(filepath.Separator))
	}
	if contains(private, publication) || contains(publication, private) {
		return errors.New("compact publication root must be disjoint from private host state")
	}
	return nil
}

// Existing spool_files.key already distinguishes private blob/work/file domains.
// One marker-bound external root has its own domain; no new ledger/table/store.
func publicationLedgerKey(bundleDigest, relative string) (string, error) {
	if !spoolDigest(bundleDigest) || !contracts.ValidPath(relative) {
		return "", errors.New("invalid compact publication ledger scope")
	}
	return "publication/" + bundleDigest + "/" + relative, nil
}
