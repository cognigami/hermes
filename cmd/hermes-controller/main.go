package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"hermes/internal/contracts"
	"hermes/internal/controller"
	"hermes/internal/controllerhttp"
	"hermes/internal/platform"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

func main() {
	if e := run(); e != nil {
		fmt.Fprintln(os.Stderr, e)
		os.Exit(1)
	}
}
func appendValidatorArgument(arguments *[]string, value string) error {
	if strings.ContainsRune(value, '\x00') {
		return errors.New("validator argument contains NUL")
	}
	*arguments = append(*arguments, value)
	return nil
}
func run() (resultErr error) {
	if handled, err := runCPUTemplateDigestCommand(os.Args[1:], os.Stdout); handled {
		return err
	}
	if handled, err := runPreparationCommand(context.Background(), os.Args[1:], os.Stdout); handled {
		return err
	}
	if len(os.Args) > 1 && os.Args[1] == "check-quiescence" {
		return runQuiescenceInspection(os.Args[2:], os.Stdout)
	}
	version := flag.Bool("version", false, "report build and supported capability information")
	root := flag.String("root", "", "state root")
	listen := flag.String("listen", "127.0.0.1:8443", "listen address")
	ca := flag.String("ca", "", "client CA")
	cert := flag.String("cert", "", "server certificate")
	key := flag.String("key", "", "server key")
	worker := flag.String("workers", "synthetic-local", "comma-separated permitted workers")
	validator := flag.String("validator", "", "absolute application validator executable")
	runtimeID := flag.String("runtime-id", "synthetic-v1", "application runtime identity")
	validatorID := flag.String("validator-id", "synthetic-v1", "application validator identity")
	profileID := flag.String("profile-id", "synthetic-local", "approved application resource profile identity")
	var validatorArguments []string
	flag.Func("validator-arg", "one literal validator argv element (repeatable, ordered; use --validator-arg=-B for a leading dash)", func(value string) error {
		return appendValidatorArgument(&validatorArguments, value)
	})
	managedClosed := flag.Bool("managed-preparation-closed", false, "start with all managed advancement and fresh CPU planning closed; native work/validation remain enabled")
	policyFile := flag.String("resource-policy", "", "approved versioned resource policy JSON file")
	workflowFile := flag.String("workflow-adapter-config", "", "optional controller-local workflow adapter approval JSON")
	finiteFile := flag.String("finite-runtime-config", "", "optional controller-local finite runtime approval JSON")
	kaggleCPUFile := flag.String("kaggle-cpu-planning-config", "", "optional local fixed Kaggle CPU planning approval JSON (no launch)")
	jobLogInterval := flag.Duration("kaggle-log-interval", time.Hour, "automatic Kaggle job log observation interval (0 disables; default 1h)")
	var cpuServiceFiles []string
	flag.Func("kaggle-cpu-service-config", "optional CPU service configuration JSON (repeatable; at most 64 files)", func(value string) error {
		return appendCPUServiceFile(&cpuServiceFiles, value)
	})
	maxArtifactBytes := flag.Int64("max-artifact-bytes", 1<<20, "maximum bytes per artifact (positive int64 below MaxInt64; resource policy still applies)")
	if err := flag.CommandLine.Parse(os.Args[1:]); err != nil {
		return err
	}
	if *version {
		return json.NewEncoder(os.Stdout).Encode(platform.Current())
	}
	if *jobLogInterval < 0 {
		return errors.New("kaggle-log-interval must not be negative")
	}
	if e := validateMaxArtifactBytes(*maxArtifactBytes); e != nil {
		return e
	}
	var approval *controller.WorkflowAdapterConfig
	if *workflowFile != "" {
		source, err := os.Open(*workflowFile)
		if err != nil {
			return err
		}
		cfg, err := controller.LoadWorkflowAdapterConfig(source)
		source.Close()
		if err != nil {
			return err
		}
		approval = &cfg
	}
	policySource, e := os.Open(*policyFile)
	if e != nil {
		return e
	}
	var policy contracts.ResourcePolicy
	e = contracts.Decode(policySource, &policy)
	policySource.Close()
	if e != nil {
		return e
	}
	b, e := os.ReadFile(*ca)
	if e != nil {
		return e
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(b) {
		return fmt.Errorf("invalid CA")
	}
	serverCertificate, e := tls.LoadX509KeyPair(*cert, *key)
	if e != nil {
		return e
	}
	c, e := controller.Open(controller.Config{Root: *root, ResourcePolicy: &policy, Workers: strings.Split(*worker, ","), Runtime: *runtimeID, Validator: *validatorID, Profile: *profileID, ValidatorArgv: append([]string{*validator}, validatorArguments...), MaxArtifactBytes: *maxArtifactBytes, ManagedPreparationClosed: *managedClosed})
	if e != nil {
		return e
	}
	defer func() {
		if err := c.Close(); err != nil {
			resultErr = errors.Join(resultErr, err)
		}
	}()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if e = configureFiniteRuntimes(ctx, c, *finiteFile); e != nil {
		return e
	}
	cpuApproval, e := configureKaggleCPUPlanning(ctx, c, *kaggleCPUFile)
	if e != nil {
		return e
	}
	if e = c.InstallWorkflows(ctx); e != nil {
		return e
	}
	cpuEntries, e := loadCPUManagedServices(ctx, c, cpuServiceFiles, cpuApproval)
	if e != nil {
		return e
	}
	defer func() {
		for _, entry := range cpuEntries {
			entry.prepared.close()
		}
	}()
	logSource := cpuManagedLogSource(c, cpuEntries)
	server := &http.Server{Addr: *listen, Handler: controllerhttp.HandlerWithApprovals(c, approval, cpuApproval, logSource), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 15 * time.Second, MaxHeaderBytes: 16 << 10, TLSConfig: &tls.Config{MinVersion: tls.VersionTLS13, ClientCAs: pool, ClientAuth: tls.RequireAndVerifyClientCert, Certificates: []tls.Certificate{serverCertificate}}}
	validation := make(chan error, 1)
	go func() { validation <- c.RunValidators(ctx) }()
	var workflows <-chan error
	if approval != nil {
		done := make(chan error, 1)
		workflows = done
		go func() { done <- c.RunWorkflows(ctx, *approval) }()
	}
	var cpuSessions <-chan error
	if len(cpuEntries) != 0 {
		done := make(chan error, len(cpuEntries))
		cpuSessions = done
		for _, entry := range cpuEntries {
			go func() { done <- entry.run(ctx, c) }()
		}
	}
	var operatorActions <-chan error
	if len(cpuEntries) != 0 {
		interval := cpuEntries[0].prepared.interval
		for _, entry := range cpuEntries[1:] {
			if entry.prepared.interval < interval {
				interval = entry.prepared.interval
			}
		}
		done := make(chan error, 1)
		operatorActions = done
		go func() { done <- c.RunOperatorActions(ctx, interval) }()
	}
	var jobLogs <-chan error
	if logSource != nil && *jobLogInterval > 0 {
		done := make(chan error, 1)
		jobLogs = done
		go func() { done <- c.RunManagedJobLogs(ctx, logSource, *jobLogInterval) }()
	}
	served := make(chan error, 1)
	go func() { served <- server.ListenAndServeTLS("", "") }()
	validationDone, workflowsDone, serverDone := false, approval == nil, false
	operatorActionsDone := operatorActions == nil
	jobLogsDone := jobLogs == nil
	cpuRemaining := len(cpuEntries)
	select {
	case e = <-validation:
		validationDone = true
	case e = <-workflows:
		workflowsDone = true
	case e = <-served:
		serverDone = true
	case e = <-cpuSessions:
		cpuRemaining--
	case e = <-operatorActions:
		operatorActionsDone = true
	case e = <-jobLogs:
		jobLogsDone = true
	case <-ctx.Done():
		e = nil
	}
	stop()
	if platform.IsPureCancellation(e) || e == http.ErrServerClosed {
		e = nil
	}
	record := func(err error) {
		if err != nil && !platform.IsPureCancellation(err) && err != http.ErrServerClosed {
			e = errors.Join(e, err)
		}
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if x := server.Shutdown(shutdown); x != nil {
		record(x)
		// Interrupt active connections, but still join all service loops before
		// deferred controller Close releases database and state-root authority.
		record(server.Close())
	}
	if !validationDone {
		record(<-validation)
	}
	if !workflowsDone {
		record(<-workflows)
	}
	if !operatorActionsDone {
		record(<-operatorActions)
	}
	if !jobLogsDone {
		record(<-jobLogs)
	}
	for cpuRemaining > 0 {
		record(<-cpuSessions)
		cpuRemaining--
	}
	if !serverDone {
		record(<-served)
	}
	return e
}
