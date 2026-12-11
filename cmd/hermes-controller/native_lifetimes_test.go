package main

import (
	"bytes"
	"flag"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func invalidNativeLifetimeArguments() map[string][]string {
	cases := map[string][]string{}
	names := []string{"native-stop-after", "native-terminate-after", "native-handoff-after"}
	values := []string{"12h", "13h", "14h"}
	for mask := 1; mask < 7; mask++ {
		var args []string
		for i, name := range names {
			if mask&(1<<i) != 0 {
				args = append(args, "--"+name+"="+values[i])
			}
		}
		cases["partial-"+string(rune('0'+mask))] = args
	}
	for i, name := range names {
		for _, value := range []string{"0", "0s", "-1h", "null", "none", "", "0.1ns", "2562048h", "9223372036854775808ns"} {
			args := []string{"--native-stop-after=12h", "--native-terminate-after=13h", "--native-handoff-after=14h"}
			args[i] = "--" + name + "=" + value
			cases[name+"-"+value] = args
		}
	}
	cases["stop-after-termination"] = []string{"--native-stop-after=14h", "--native-terminate-after=13h", "--native-handoff-after=15h"}
	cases["termination-equals-handoff"] = []string{"--native-stop-after=12h", "--native-terminate-after=13h", "--native-handoff-after=13h"}
	cases["termination-after-handoff"] = []string{"--native-stop-after=12h", "--native-terminate-after=14h", "--native-handoff-after=13h"}
	cases["explicit-all-zero"] = []string{"--native-stop-after=0", "--native-terminate-after=0", "--native-handoff-after=0"}
	return cases
}

func TestNativeLifetimesValidation(t *testing.T) {
	for name, args := range invalidNativeLifetimeArguments() {
		t.Run(name, func(t *testing.T) {
			flags := flag.NewFlagSet(name, flag.ContinueOnError)
			flags.SetOutput(io.Discard)
			lifetimes := registerNativeLifetimes(flags)
			if err := flags.Parse(args); err == nil && lifetimes.validate(flags) == nil {
				t.Fatal("invalid native lifetimes accepted", args)
			}
		})
	}
	for _, test := range []struct {
		name string
		args []string
		want nativeLifetimes
	}{
		{name: "omitted"},
		{name: "hours", args: []string{"--native-stop-after=12h", "--native-terminate-after=13h", "--native-handoff-after=14h"}, want: nativeLifetimes{12 * time.Hour, 13 * time.Hour, 14 * time.Hour}},
		{name: "equal-stop-and-termination", args: []string{"--native-stop-after=12h", "--native-terminate-after=12h", "--native-handoff-after=12h1ns"}, want: nativeLifetimes{12 * time.Hour, 12 * time.Hour, 12*time.Hour + time.Nanosecond}},
		{name: "largest-duration", args: []string{"--native-stop-after=1ns", "--native-terminate-after=2ns", "--native-handoff-after=9223372036854775807ns"}, want: nativeLifetimes{time.Nanosecond, 2 * time.Nanosecond, time.Duration(1<<63 - 1)}},
	} {
		t.Run(test.name, func(t *testing.T) {
			flags := flag.NewFlagSet(test.name, flag.ContinueOnError)
			lifetimes := registerNativeLifetimes(flags)
			if err := flags.Parse(test.args); err != nil {
				t.Fatal(err)
			}
			if err := lifetimes.validate(flags); err != nil || *lifetimes != test.want {
				t.Fatalf("got %+v, %v; want %+v", *lifetimes, err, test.want)
			}
		})
	}
}

func TestNativeLifetimesMainRejectsBeforeStartupIO(t *testing.T) {
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for name, args := range invalidNativeLifetimeArguments() {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			root := filepath.Join(dir, "uncreated-root")
			all := []string{"-test.run=^TestFiniteMainEntryHelper$", "--", "--finite-main-helper", "--root", root,
				"--workflow-adapter-config", filepath.Join(dir, "missing-workflow.json"),
				"--resource-policy", filepath.Join(dir, "missing-policy.json"),
				"--ca", filepath.Join(dir, "missing-ca"), "--cert", filepath.Join(dir, "missing-cert"), "--key", filepath.Join(dir, "missing-key")}
			output, err := exec.Command(executable, append(all, args...)...).CombinedOutput()
			if err == nil || !bytes.Contains(output, []byte("native")) || bytes.Contains(output, []byte("no such file")) {
				t.Fatalf("invalid lifetimes did not fail before startup IO: %v %s", err, output)
			}
			if _, err := os.Lstat(root); !os.IsNotExist(err) {
				t.Fatal("invalid lifetimes created root", err)
			}
		})
	}
}
