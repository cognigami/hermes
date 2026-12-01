package agent

import (
	"database/sql"
	"errors"
	"hermes/internal/contracts"
	"os"
	"path/filepath"
	"strings"
)

// Only a prewrite boundary asks for remaining physical demand. Walk no payloads
// or historical directories: query existing indexed active-owner records and
// the immutable cache keys referenced by current receipts, then stat those files.
// A verified immutable destination has zero future-write cost, but still counts
// in TOTAL allocation/retained accounting. A partial unverified copy counts only
// the still-missing bytes; a missing reserved key counts its full declared size.
func (s *spool) pendingPhysical(tx *sql.Tx, active, inputKeys []string, charges []spoolCharge) (int64, error) {
	pending := map[string]int64{}
	for _, owner := range active {
		rows, err := tx.Query("SELECT key,size FROM spool_files WHERE owner=? AND verified=0", owner)
		if err != nil {
			return 0, err
		}
		for rows.Next() {
			var key string
			var size int64
			if err = rows.Scan(&key, &size); err != nil {
				rows.Close()
				return 0, err
			}
			if strings.HasPrefix(key, "blob/") || strings.HasPrefix(key, "work/") {
				pending[key] = size
			}
		}
		err = rows.Err()
		closeErr := rows.Close()
		if err != nil || closeErr != nil {
			return 0, errors.Join(err, closeErr)
		}
	}
	keys := append([]string(nil), inputKeys...)
	for _, charge := range charges {
		keys = append(keys, charge.key)
	}
	checked := map[string]bool{}
	for key := range pending {
		checked[key] = true
	}
	for _, key := range keys {
		if checked[key] {
			continue
		}
		checked[key] = true
		var size int64
		var verified int
		err := tx.QueryRow("SELECT size,verified FROM spool_files WHERE key=?", key).Scan(&size, &verified)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return 0, err
		}
		if verified == 0 {
			pending[key] = size
		}
	}
	var total contracts.ResourceVector
	for key, size := range pending {
		var relative, alternate string
		switch {
		case strings.HasPrefix(key, "blob/"):
			relative = filepath.Join("blobs", strings.TrimPrefix(key, "blob/"))
		case strings.HasPrefix(key, "work/"):
			suffix := strings.TrimPrefix(key, "work/")
			relative = filepath.Join("active", suffix)
			alternate = filepath.Join("completed", suffix)
		default:
			continue
		}
		materialized := int64(0)
		info, err := s.fs.Lstat(relative)
		if errors.Is(err, os.ErrNotExist) && alternate != "" {
			info, err = s.fs.Lstat(alternate)
		}
		if err == nil {
			if !info.Mode().IsRegular() {
				return 0, errors.New("pending spool destination is not regular")
			}
			materialized = info.Size()
		} else if !errors.Is(err, os.ErrNotExist) {
			return 0, err
		}
		if materialized < size {
			total, err = total.Add(contracts.ResourceVector{SpoolBytes: size - materialized})
			if err != nil {
				return 0, err
			}
		}
	}
	return total.SpoolBytes, nil
}
