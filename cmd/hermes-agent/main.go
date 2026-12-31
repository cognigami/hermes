package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"hermes/internal/agent"
	"hermes/internal/controllerclient"
	"hermes/internal/platform"
	"os"
	"os/signal"
	"strings"
	"syscall"
)

func main() {
	if e := run(); e != nil {
		fmt.Fprintln(os.Stderr, e)
		os.Exit(1)
	}
}
func appendRuntimeArgument(arguments *[]string, value string) error {
	if strings.ContainsRune(value, '\x00') {
		return errors.New("runtime argument contains NUL")
	}
	*arguments = append(*arguments, value)
	return nil
}
func run() error {
	if len(os.Args) > 1 && os.Args[1] == "recover-terminated" {
		return runNativeRecoveryCommand(os.Args[2:], os.Stdout)
	}
	if len(os.Args) > 1 && (os.Args[1] == "finite-run" || os.Args[1] == "finite-ack" || os.Args[1] == "register") {
		return runFiniteCommand(os.Args[1], os.Args[2:])
	}
	if len(os.Args) > 1 && os.Args[1] == "check-quiescence" {
		flags := flag.NewFlagSet("check-quiescence", flag.ContinueOnError)
		root := flags.String("root", "", "absolute state root")
		if err := flags.Parse(os.Args[2:]); err != nil {
			return err
		}
		result := agent.CheckLocalQuiescence(*root)
		if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
			return err
		}
		if result.State != "quiescent" {
			return fmt.Errorf("local quiescence %s: %s", result.State, result.Reason)
		}
		return nil
	}
	version := flag.Bool("version", false, "report build and supported capability information")
	root := flag.String("root", "", "spool root")
	worker := flag.String("worker", "synthetic-local", "stable worker ID")
	host := flag.String("host-id", "", "approved stable host ID (defaults to worker ID)")
	synthetic := flag.Bool("synthetic-backend", false, "enable explicitly approved synthetic infrastructure events (no native enforcement qualification)")
	syntheticMemory := flag.Int64("synthetic-memory-bytes", 0, "synthetic backend memory demand in bytes, zero disables simulation")
	syntheticPhase := flag.String("synthetic-stop-phase", "unit", "synthetic memory-stop phase: prepare or unit")
	session := flag.String("session", "", "provisioned stable execution session")
	runtime := flag.String("runtime", "", "absolute application executable")
	runtimeID := flag.String("runtime-id", "synthetic-v1", "application runtime identity")
	profileID := flag.String("profile-id", "synthetic-local", "approved application resource profile identity")
	maximum := flag.Int64("max-artifact-bytes", 1<<20, "maximum individual artifact bytes (positive int64 below MaxInt64)")
	url := flag.String("url", "https://localhost:8443", "controller URL")
	ca := flag.String("ca", "", "server CA")
	cert := flag.String("cert", "", "worker certificate")
	key := flag.String("key", "", "worker key")
	var runtimeArgs []string
	flag.Func("runtime-arg", "one literal runtime argv element (repeatable, ordered; use --runtime-arg=-B for a leading dash)", func(value string) error {
		return appendRuntimeArgument(&runtimeArgs, value)
	})
	if err := flag.CommandLine.Parse(os.Args[1:]); err != nil {
		return err
	}
	if *version {
		return json.NewEncoder(os.Stdout).Encode(platform.Current())
	}
	if *maximum <= 0 || *maximum == 1<<63-1 {
		return errors.New("max-artifact-bytes must be positive and leave room for overflow-safe length checking")
	}
	client, e := controllerclient.NewClient(*url, *ca, *cert, *key)
	if e != nil {
		return e
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	e = agent.Run(ctx, agent.Config{Root: *root, HostID: *host, SyntheticBackend: *synthetic, SyntheticMemoryBytes: *syntheticMemory, SyntheticPhase: *syntheticPhase, WorkerID: *worker, SessionID: *session, Runtime: *runtimeID, Profile: *profileID, RuntimeArgv: append([]string{*runtime}, runtimeArgs...), Client: client, MaxArtifactBytes: *maximum})
	if platform.IsPureCancellation(e) {
		return nil
	}
	return e
}
