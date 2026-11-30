package packaging

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// All launchd, privilege and account operations below are private shell stubs.
// Counter files deliberately survive launchctl print's command substitution.
func TestNativeRemovalWaitUsesOnlyQualifiedAbsence(t *testing.T) {
	for _, kind := range []string{"agent", "controller"} {
		for _, tc := range []struct {
			name     string
			failure  string
			prints   int
			waits    int
			bootouts int
		}{
			{"eventual", "", 5, 3, 1},
			{"stuck", "service remains registered; stop incomplete", 12, 10, 1},
			{"unknown", "service registration unknown", 3, 1, 1},
			{"bootout-failure", "bootout failed; service stop incomplete", 1, 0, 1},
			{"already-absent", "", 2, 0, 0},
		} {
			t.Run(kind+"/"+tc.name, func(t *testing.T) {
				root := t.TempDir()
				install := filepath.Join(root, "install")
				state := filepath.Join(root, "state")
				for _, dir := range []string{filepath.Join(install, "credentials"), state} {
					if err := os.MkdirAll(dir, 0700); err != nil {
						t.Fatal(err)
					}
				}
				checker := `#!/bin/sh
set -eu
test "$1" = check-quiescence && test "$2" = --root && test "$3" = "$WAIT_FIXTURE/state"
test -e "$WAIT_FIXTURE/observed-absence"
printf 'checker\n' >> "$WAIT_FIXTURE/events"
printf '%s\n' '{"schema_version":1,"state":"quiescent"}'
`
				before := map[string]string{
					"install/hermes-" + kind:       checker,
					"install/state-root":           state + "\n",
					"install/credentials/ca.pem":   "fixture-ca",
					"install/credentials/cert.pem": "fixture-cert",
					"install/credentials/key.pem":  "fixture-key",
					"job.plist":                    "private fixture plist",
					"state/result":                 "retained result and recovery bytes",
				}
				for name, body := range before {
					mode := os.FileMode(0600)
					if name == "install/hermes-"+kind {
						mode = 0700
					}
					if err := os.WriteFile(filepath.Join(root, name), []byte(body), mode); err != nil {
						t.Fatal(err)
					}
				}
				script := `
. "$1"
export WAIT_FIXTURE=$2
kind=$3
scenario=$4
hermes_root() { :; }
hermes_protected_path() { :; }
hermes_role() { HERMES_KIND=$1; HERMES_LABEL=org.hermes.$1; HERMES_PLIST=$WAIT_FIXTURE/job.plist; }
id() { printf '501\n'; }
chown() { exit 94; }
plutil() { printf '%s\n' "$WAIT_FIXTURE/install/hermes-$kind"; }
sleep() {
 test "$#" = 1 && test "$1" = 0.1 || exit 95
 printf 'sleep %s\n' "$1" >> "$WAIT_FIXTURE/events"
}
qualified_absence() {
 touch "$WAIT_FIXTURE/observed-absence"
 printf 'Bad request.\nCould not find service "%s" in domain for system\n' "$HERMES_LABEL" >&2
}
launchctl() {
 printf '%s\n' "$1" >> "$WAIT_FIXTURE/events"
 case "$1" in
 disable) : ;;
 bootout)
  test "$scenario" != bootout-failure || return 7
  touch "$WAIT_FIXTURE/booted" ;;
 print)
  test "$LC_ALL" = C || exit 96
  if test "$scenario" = already-absent; then qualified_absence; return 113; fi
  if test ! -e "$WAIT_FIXTURE/booted"; then return 0; fi
  n=0
  if test -e "$WAIT_FIXTURE/post-prints"; then IFS= read -r n < "$WAIT_FIXTURE/post-prints"; fi
  n=$((n + 1))
  printf '%s\n' "$n" > "$WAIT_FIXTURE/post-prints"
  case "$scenario" in
  eventual) if test "$n" -gt 3; then qualified_absence; return 113; fi ;;
  unknown) if test "$n" -gt 1; then printf 'IPC connection failed\n' >&2; return 5; fi ;;
  esac
  return 0 ;;
 *) exit 97 ;;
 esac
}
hermes_main "$kind" uninstall "$WAIT_FIXTURE/install" "$WAIT_FIXTURE/state"
`
				out, err := shell(t, script, shared(t), root, kind, tc.name)
				if tc.failure == "" {
					if err != nil {
						t.Fatal(string(out), err)
					}
				} else if err == nil || !strings.Contains(string(out), tc.failure) {
					t.Fatal("missing expected incomplete-stop failure", string(out), err)
				}
				events, err := os.ReadFile(filepath.Join(root, "events"))
				if err != nil {
					t.Fatal(err)
				}
				log := string(events)
				if !strings.HasPrefix(log, "disable\nprint\n") || strings.Count(log, "print\n") != tc.prints || strings.Count(log, "sleep 0.1\n") != tc.waits || strings.Count(log, "bootout\n") != tc.bootouts {
					t.Fatal("wrong stop order, retry count or interval", log)
				}
				if tc.bootouts != 0 && !strings.HasPrefix(log, "disable\nprint\nbootout\n") {
					t.Fatal("bootout preceded disable or first qualified observation", log)
				}
				if tc.failure != "" {
					if strings.Contains(log, "checker\n") {
						t.Fatal("inspected before positive removal", log)
					}
					for name, body := range before {
						got, err := os.ReadFile(filepath.Join(root, name))
						if err != nil || string(got) != body {
							t.Fatal("incomplete removal changed recovery files", name, err)
						}
					}
					return
				}
				if !strings.HasSuffix(log, "print\nchecker\n") || strings.Count(log, "checker\n") != 1 {
					t.Fatal("uninstall skipped its positive checker after removal", log)
				}
				for name := range before {
					got, err := os.ReadFile(filepath.Join(root, name))
					if name == "state/result" {
						if err != nil || string(got) != before[name] {
							t.Fatal("successful uninstall changed retained state", err)
						}
					} else if !os.IsNotExist(err) {
						t.Fatal("positive uninstall retained a known installed file", name, err)
					}
				}
			})
		}
	}
}
