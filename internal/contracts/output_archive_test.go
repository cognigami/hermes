package contracts

import (
	"math"
	"testing"
)

func TestOutputArchiveRequiresExplicitWholeArchiveBudgets(t *testing.T) {
	valid := OutputArchiveLimits{SchemaVersion: 1, MaxArchiveBytes: 8 << 30, MaxExpandedBytes: 32 << 30, MaxEntries: 100000, TimeoutSeconds: 600}
	if err := valid.Validate(); err != nil {
		t.Fatal("whole-archive budget was confused with per-file/small-inventory caps", err)
	}
	for _, field := range []string{"schema", "archive", "expanded", "entries", "time", "archive-overflow", "expanded-overflow", "entries-overflow", "time-overflow"} {
		t.Run(field, func(t *testing.T) {
			v := valid
			switch field {
			case "schema":
				v.SchemaVersion = 0
			case "archive":
				v.MaxArchiveBytes = 0
			case "expanded":
				v.MaxExpandedBytes = 0
			case "entries":
				v.MaxEntries = 0
			case "time":
				v.TimeoutSeconds = 0
			case "archive-overflow":
				v.MaxArchiveBytes = math.MaxInt64
			case "expanded-overflow":
				v.MaxExpandedBytes = math.MaxInt64
			case "entries-overflow":
				v.MaxEntries = math.MaxInt64
			case "time-overflow":
				v.TimeoutSeconds = math.MaxInt64
			}
			if err := v.Validate(); err == nil {
				t.Fatal("missing/unrepresentable archive budget accepted")
			}
		})
	}
}
