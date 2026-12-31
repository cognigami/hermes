package controller_test

import (
	"testing"

	"hermes/internal/controller"
	"hermes/internal/controllerhttp"
)

// Each invocation supplies the real transport constructors without registering
// a global factory or introducing a production dependency back to HTTP.
func httpConstructors() controller.HTTPConstructors {
	return controller.HTTPConstructors{
		Plain:     controllerhttp.Handler,
		Workflows: controllerhttp.HandlerWithWorkflows,
		Approvals: controllerhttp.HandlerWithApprovals,
	}
}

func TestHTTPScenarioConstructorModes(t *testing.T) {
	controller.ScenarioHTTPConstructorModes(t, httpConstructors())
}

func TestMetadataCrashHelper(t *testing.T) {
	controller.ScenarioMetadataCrashHelper(t, httpConstructors())
}

func TestMetadataCommitProcessCrashes(t *testing.T) {
	controller.ScenarioMetadataCommitProcessCrashes(t, httpConstructors())
}
