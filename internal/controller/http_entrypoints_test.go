package controller_test

import (
	"testing"

	"hermes/internal/controller"
)

// Network scenarios retain private assertions in controller while each test
// supplies the independently owned inbound transport explicitly.
func TestArtifactHTTPMethodScopeAndOwnershipOrdering(t *testing.T) {
	controller.ScenarioArtifactHTTPMethodScopeAndOwnershipOrdering(t, httpConstructors())
}

func TestClaimedLeafCopyErrorPreservesOperationalFailureButReleasesKnownExit(t *testing.T) {
	controller.ScenarioClaimedLeafCopyErrorPreservesOperationalFailureButReleasesKnownExit(t, httpConstructors())
}

func TestClaimedLeafEnvironmentIsExplicitAndResourceBounded(t *testing.T) {
	controller.ScenarioClaimedLeafEnvironmentIsExplicitAndResourceBounded(t, httpConstructors())
}

func TestControlStatusRejectsUnknownTargets(t *testing.T) {
	controller.ScenarioControlStatusRejectsUnknownTargets(t, httpConstructors())
}

func TestCPUUnsubmittedExpiryRefundDoesNotHidePriorTypedRejectedRetryAuthority(t *testing.T) {
	controller.ScenarioCPUUnsubmittedExpiryRefundDoesNotHidePriorTypedRejectedRetryAuthority(t, httpConstructors())
}

func TestDemandNativeFirstValidationCancelsOnlyRedundantAssignment(t *testing.T) {
	controller.ScenarioDemandNativeFirstValidationCancelsOnlyRedundantAssignment(t, httpConstructors())
}

func TestDrainDuringRealFixturePreparation(t *testing.T) {
	controller.ScenarioDrainDuringRealFixturePreparation(t, httpConstructors())
}

func TestQuiescentDrainRemainsPendingUntilResultInventoryDelivered(t *testing.T) {
	controller.ScenarioQuiescentDrainRemainsPendingUntilResultInventoryDelivered(t, httpConstructors())
}

func TestControllerRepresentativeMetadataHasNoPayloadOpens(t *testing.T) {
	controller.ScenarioControllerRepresentativeMetadataHasNoPayloadOpens(t, httpConstructors())
}

func TestControllerMetadataResponsiveDuringTransferValidationAndScan(t *testing.T) {
	controller.ScenarioControllerMetadataResponsiveDuringTransferValidationAndScan(t, httpConstructors())
}

func TestAgentRejectsMalformedIdleWork(t *testing.T) {
	controller.ScenarioAgentRejectsMalformedIdleWork(t, httpConstructors())
}

func TestFiniteExportAtomicPinnedBatchAndRetry(t *testing.T) {
	controller.ScenarioFiniteExportAtomicPinnedBatchAndRetry(t, httpConstructors())
}

func TestFiniteExportFreshNativeAndPausedGate(t *testing.T) {
	controller.ScenarioFiniteExportFreshNativeAndPausedGate(t, httpConstructors())
}

func TestFiniteRuntimeApprovalDoesNotRestoreOnRestart(t *testing.T) {
	controller.ScenarioFiniteRuntimeApprovalDoesNotRestoreOnRestart(t, httpConstructors())
}

func TestFiniteRegistrationTotalsGuardAndLegacyBoundary(t *testing.T) {
	controller.ScenarioFiniteRegistrationTotalsGuardAndLegacyBoundary(t, httpConstructors())
}

func TestFiniteHTTPRejectsWorkerOperatorRoute(t *testing.T) {
	controller.ScenarioFiniteHTTPRejectsWorkerOperatorRoute(t, httpConstructors())
}

func TestFiniteCandidateOnlyImportAndPartialAckReplay(t *testing.T) {
	controller.ScenarioFiniteCandidateOnlyImportAndPartialAckReplay(t, httpConstructors())
}

func TestFiniteCandidateScopeAndInvalidIncomingBytes(t *testing.T) {
	controller.ScenarioFiniteCandidateScopeAndInvalidIncomingBytes(t, httpConstructors())
}

func TestFiniteGenuineNeverStartedAndStopAtomicity(t *testing.T) {
	controller.ScenarioFiniteGenuineNeverStartedAndStopAtomicity(t, httpConstructors())
}

func TestFiniteUncertainInventoryWithoutOuterFinal(t *testing.T) {
	controller.ScenarioFiniteUncertainInventoryWithoutOuterFinal(t, httpConstructors())
}

func TestFiniteStopAndFinalRollbackOnStickyUncertainty(t *testing.T) {
	controller.ScenarioFiniteStopAndFinalRollbackOnStickyUncertainty(t, httpConstructors())
}

func TestFiniteSourceSymlinkRejectedBeforeRead(t *testing.T) {
	controller.ScenarioFiniteSourceSymlinkRejectedBeforeRead(t, httpConstructors())
}

func TestFiniteOperatorCLIIngressCreditAndIssuedTransportMinimum(t *testing.T) {
	controller.ScenarioFiniteOperatorCLIIngressCreditAndIssuedTransportMinimum(t, httpConstructors())
}

func TestFiniteOperatorArtifactBindingRejectedBeforeIngress(t *testing.T) {
	controller.ScenarioFiniteOperatorArtifactBindingRejectedBeforeIngress(t, httpConstructors())
}

func TestFixedCPUOperatorTransportOriginalRightsAndUnstartedEvidence(t *testing.T) {
	controller.ScenarioFixedCPUOperatorTransportOriginalRightsAndUnstartedEvidence(t, httpConstructors())
}

func TestKaggleCPUPlanningHTTPApprovalSnapshotAndStrictOperatorBoundary(t *testing.T) {
	controller.ScenarioKaggleCPUPlanningHTTPApprovalSnapshotAndStrictOperatorBoundary(t, httpConstructors())
}

func TestKaggleCPUPlanningActualOperatorCLITransferRetryAndDisabledRestart(t *testing.T) {
	controller.ScenarioKaggleCPUPlanningActualOperatorCLITransferRetryAndDisabledRestart(t, httpConstructors())
}

func TestFixedCPUAuthorityMigrationPreservesOldNativeAndFakeRows(t *testing.T) {
	controller.ScenarioFixedCPUAuthorityMigrationPreservesOldNativeAndFakeRows(t, httpConstructors())
}

func TestOneHostRunsTwoAssignmentsWithIndependentGates(t *testing.T) {
	controller.ScenarioOneHostRunsTwoAssignmentsWithIndependentGates(t, httpConstructors())
}

func TestRetainedSnapshotAllowsOnlyExactKnownTerminalExtras(t *testing.T) {
	controller.ScenarioRetainedSnapshotAllowsOnlyExactKnownTerminalExtras(t, httpConstructors())
}

func TestConnectedAcceptance(t *testing.T) {
	controller.ScenarioConnectedAcceptance(t, httpConstructors())
}

func TestValidationBoundary(t *testing.T) {
	controller.ScenarioValidationBoundary(t, httpConstructors())
}

func TestJobLogsAuthenticatedOriginalBindingAndNoAuthorityMutation(t *testing.T) {
	controller.ScenarioJobLogsAuthenticatedOriginalBindingAndNoAuthorityMutation(t, httpConstructors())
}

func TestJobLogsRejectForeignAndMalformedBatches(t *testing.T) {
	controller.ScenarioJobLogsRejectForeignAndMalformedBatches(t, httpConstructors())
}

func TestIssuedCandidateRawACKSurvivesChangedControllerDefaults(t *testing.T) {
	controller.ScenarioIssuedCandidateRawACKSurvivesChangedControllerDefaults(t, httpConstructors())
}

func TestManagedCollectionOptionalLengthsPreserveBoundsAndBlobAuthority(t *testing.T) {
	controller.ScenarioManagedCollectionOptionalLengthsPreserveBoundsAndBlobAuthority(t, httpConstructors())
}

func TestManagedCollectionRetainedBlobStillRequiresOriginalScopeAndSize(t *testing.T) {
	controller.ScenarioManagedCollectionRetainedBlobStillRequiresOriginalScopeAndSize(t, httpConstructors())
}

func TestManagedCollectionCheckpointFailurePreservesEarlierEntryFailure(t *testing.T) {
	controller.ScenarioManagedCollectionCheckpointFailurePreservesEarlierEntryFailure(t, httpConstructors())
}

func TestManagedCollectionGoodPrefixRateLimitRestartAndReplay(t *testing.T) {
	controller.ScenarioManagedCollectionGoodPrefixRateLimitRestartAndReplay(t, httpConstructors())
}

func TestManagedCollectionRejectsUnboundInventoryBeforeOpening(t *testing.T) {
	controller.ScenarioManagedCollectionRejectsUnboundInventoryBeforeOpening(t, httpConstructors())
}

func TestManagedCollectionCancellationClosesMetadataBeforeReturn(t *testing.T) {
	controller.ScenarioManagedCollectionCancellationClosesMetadataBeforeReturn(t, httpConstructors())
}

func TestManagedCollectionTruncationAndForeignCandidateHaveNoAck(t *testing.T) {
	controller.ScenarioManagedCollectionTruncationAndForeignCandidateHaveNoAck(t, httpConstructors())
}

func TestManagedCollectionActualSDKFinalFirstSharedOwner(t *testing.T) {
	controller.ScenarioManagedCollectionActualSDKFinalFirstSharedOwner(t, httpConstructors())
}

func TestManagedFailureReasonSafeDurableAndSeparateView(t *testing.T) {
	controller.ScenarioManagedFailureReasonSafeDurableAndSeparateView(t, httpConstructors())
}

func TestManagedStatusHTTPPrivateCheckpointAndReadOnlyOperatorBoundary(t *testing.T) {
	controller.ScenarioManagedStatusHTTPPrivateCheckpointAndReadOnlyOperatorBoundary(t, httpConstructors())
}

func TestManagedStatusHTTPPreservesSourceCandidateExecutionAndSafeError(t *testing.T) {
	controller.ScenarioManagedStatusHTTPPreservesSourceCandidateExecutionAndSafeError(t, httpConstructors())
}

func TestManagedLogsCloseFailureCannotBecomeSuccessfulEnd(t *testing.T) {
	controller.ScenarioManagedLogsCloseFailureCannotBecomeSuccessfulEnd(t, httpConstructors())
}

func TestManagedLogsOriginalMetadataGuardsBeforeSourceIO(t *testing.T) {
	controller.ScenarioManagedLogsOriginalMetadataGuardsBeforeSourceIO(t, httpConstructors())
}

func TestManagedLogsControllerShutdownJoinsOwnedProviderRead(t *testing.T) {
	controller.ScenarioManagedLogsControllerShutdownJoinsOwnedProviderRead(t, httpConstructors())
}

func TestManagedLogsMTLSExactReadPreservesOriginalState(t *testing.T) {
	controller.ScenarioManagedLogsMTLSExactReadPreservesOriginalState(t, httpConstructors())
}

func TestManagedLogsGuardsAndTwoArgumentCompatibility(t *testing.T) {
	controller.ScenarioManagedLogsGuardsAndTwoArgumentCompatibility(t, httpConstructors())
}

func TestManagedLogsOptionalSourceMultiplicityIsProgrammingError(t *testing.T) {
	controller.ScenarioManagedLogsOptionalSourceMultiplicityIsProgrammingError(t, httpConstructors())
}

func TestManagedLogsBoundsAndSafeErrorsAreExplicitTerminalEvents(t *testing.T) {
	controller.ScenarioManagedLogsBoundsAndSafeErrorsAreExplicitTerminalEvents(t, httpConstructors())
}

func TestManagedLogsSlowClientCancellationJoinsProviderAndReleasesHold(t *testing.T) {
	controller.ScenarioManagedLogsSlowClientCancellationJoinsProviderAndReleasesHold(t, httpConstructors())
}

func TestManagedMemoryHTTPPreservesFailureStages(t *testing.T) {
	controller.ScenarioManagedMemoryHTTPPreservesFailureStages(t, httpConstructors())
}

func TestManagedMemoryHTTPOptionalDiagnosticAbsenceSucceeds(t *testing.T) {
	controller.ScenarioManagedMemoryHTTPOptionalDiagnosticAbsenceSucceeds(t, httpConstructors())
}

func TestManagedMemoryExactCachedProjectionRestartAndEvolution(t *testing.T) {
	controller.ScenarioManagedMemoryExactCachedProjectionRestartAndEvolution(t, httpConstructors())
}

func TestManagedOutputArchiveExactMTLSReadOnlyAndCompleteTrailer(t *testing.T) {
	controller.ScenarioManagedOutputArchiveExactMTLSReadOnlyAndCompleteTrailer(t, httpConstructors())
}

func TestManagedOutputArchiveRejectsUnboundActionBeforeProvider(t *testing.T) {
	controller.ScenarioManagedOutputArchiveRejectsUnboundActionBeforeProvider(t, httpConstructors())
}

func TestManagedOutputArchiveWorkerForbiddenAndNoConfiguredSource(t *testing.T) {
	controller.ScenarioManagedOutputArchiveWorkerForbiddenAndNoConfiguredSource(t, httpConstructors())
}

func TestManagedOutputArchiveCloseFailureNeverCompletesEvenParseableBytes(t *testing.T) {
	controller.ScenarioManagedOutputArchiveCloseFailureNeverCompletesEvenParseableBytes(t, httpConstructors())
}

func TestManagedOwnerAtomicSessionCapacitySeparateProcessCap(t *testing.T) {
	controller.ScenarioManagedOwnerAtomicSessionCapacitySeparateProcessCap(t, httpConstructors())
}

func TestManagedAtomicOwnerRollsBackWhenNativeSealBlocked(t *testing.T) {
	controller.ScenarioManagedAtomicOwnerRollsBackWhenNativeSealBlocked(t, httpConstructors())
}

func TestManagedSubmissionAmbiguityRestartResolvesExactOriginal(t *testing.T) {
	controller.ScenarioManagedSubmissionAmbiguityRestartResolvesExactOriginal(t, httpConstructors())
}

func TestManagedPersistedIntentBeforeCallIsNeverBlindResubmitted(t *testing.T) {
	controller.ScenarioManagedPersistedIntentBeforeCallIsNeverBlindResubmitted(t, httpConstructors())
}

func TestManagedExternalTerminalDoesNotReleaseOrdinaryOwners(t *testing.T) {
	controller.ScenarioManagedExternalTerminalDoesNotReleaseOrdinaryOwners(t, httpConstructors())
}

func TestManagedCollectionCheckpointSurvivesLaterError(t *testing.T) {
	controller.ScenarioManagedCollectionCheckpointSurvivesLaterError(t, httpConstructors())
}

func TestManagedLargeValidRetryAfterDoesNotWrapDueIndex(t *testing.T) {
	controller.ScenarioManagedLargeValidRetryAfterDoesNotWrapDueIndex(t, httpConstructors())
}

func TestManagedCloseCancelsJoinsAndPersistsSubmissionAmbiguity(t *testing.T) {
	controller.ScenarioManagedCloseCancelsJoinsAndPersistsSubmissionAmbiguity(t, httpConstructors())
}

func TestManagedTerminalStatusQualifiedErrorDurableAndOptIn(t *testing.T) {
	controller.ScenarioManagedTerminalStatusQualifiedErrorDurableAndOptIn(t, httpConstructors())
}

func TestNativeClockAuthorityOriginalNativeAndEveryReconcileState(t *testing.T) {
	controller.ScenarioNativeClockAuthorityOriginalNativeAndEveryReconcileState(t, httpConstructors())
}

func TestNativeClockAuthorityBoundedAndUnregisteredCannotBorrowOmission(t *testing.T) {
	controller.ScenarioNativeClockAuthorityBoundedAndUnregisteredCannotBorrowOmission(t, httpConstructors())
}

func TestNativeControlOnlyCompositionDrainAndReopenPreservesAcceptedPrefix(t *testing.T) {
	controller.ScenarioNativeControlOnlyCompositionDrainAndReopenPreservesAcceptedPrefix(t, httpConstructors())
}

func TestNativeControlOnlyOriginalAssignmentSidecar(t *testing.T) {
	controller.ScenarioNativeControlOnlyOriginalAssignmentSidecar(t, httpConstructors())
}

func TestNativeIssuanceFiniteExportKeepsExplicitRequestClocks(t *testing.T) {
	controller.ScenarioNativeIssuanceFiniteExportKeepsExplicitRequestClocks(t, httpConstructors())
}

func TestNativeRetainedTerminationUsesOrdinaryFinalWithoutLoss(t *testing.T) {
	controller.ScenarioNativeRetainedTerminationUsesOrdinaryFinalWithoutLoss(t, httpConstructors())
}

func TestNativeRetainedTerminationRejectsContradictions(t *testing.T) {
	controller.ScenarioNativeRetainedTerminationRejectsContradictions(t, httpConstructors())
}

func TestNativeRetainedTerminationRejectsFiniteMembership(t *testing.T) {
	controller.ScenarioNativeRetainedTerminationRejectsFiniteMembership(t, httpConstructors())
}

func TestControllerOutageLeavesIssuedLeafExecutionIndependent(t *testing.T) {
	controller.ScenarioControllerOutageLeavesIssuedLeafExecutionIndependent(t, httpConstructors())
}

func TestAgentProcessRestartReportsUncertaintyWithoutReplaying(t *testing.T) {
	controller.ScenarioAgentProcessRestartReportsUncertaintyWithoutReplaying(t, httpConstructors())
}

func TestTwoLogicalWorkersDrainAndResume(t *testing.T) {
	controller.ScenarioTwoLogicalWorkersDrainAndResume(t, httpConstructors())
}

func TestReconcileRevisionsAndLostSpool(t *testing.T) {
	controller.ScenarioReconcileRevisionsAndLostSpool(t, httpConstructors())
}

func TestPerryUnitHTTPUsesOperatorBoundaryAndCachedRepair(t *testing.T) {
	controller.ScenarioPerryUnitHTTPUsesOperatorBoundaryAndCachedRepair(t, httpConstructors())
}

func TestPerryWorkflowBlockersPreserveRecordedReasonsAndApproval(t *testing.T) {
	controller.ScenarioPerryWorkflowBlockersPreserveRecordedReasonsAndApproval(t, httpConstructors())
}

func TestEmptyPollsDoNotPersistOutcomes(t *testing.T) {
	controller.ScenarioEmptyPollsDoNotPersistOutcomes(t, httpConstructors())
}

func TestLivePreparationHTTPClosedPresenceAndOperatorBoundary(t *testing.T) {
	controller.ScenarioLivePreparationHTTPClosedPresenceAndOperatorBoundary(t, httpConstructors())
}

func TestLivePreparationProjectionRetirementPreservesUnrelatedUnknownAndSecrets(t *testing.T) {
	controller.ScenarioLivePreparationProjectionRetirementPreservesUnrelatedUnknownAndSecrets(t, httpConstructors())
}

func TestPythonStudyConnected(t *testing.T) {
	controller.ScenarioPythonStudyConnected(t, httpConstructors())
}

func TestValidatorPinAndDurableRegistration(t *testing.T) {
	controller.ScenarioValidatorPinAndDurableRegistration(t, httpConstructors())
}

func TestControllerProcessLoss(t *testing.T) {
	controller.ScenarioControllerProcessLoss(t, httpConstructors())
}

func TestRedundantAttemptControlRequiresEveryMemberAccepted(t *testing.T) {
	controller.ScenarioRedundantAttemptControlRequiresEveryMemberAccepted(t, httpConstructors())
}

func TestFreshRegistrationRequiresFullSpoolTotal(t *testing.T) {
	controller.ScenarioFreshRegistrationRequiresFullSpoolTotal(t, httpConstructors())
}

func TestRereviewMixedWinnerSourceDrainsRunningDuplicate(t *testing.T) {
	controller.ScenarioRereviewMixedWinnerSourceDrainsRunningDuplicate(t, httpConstructors())
}

func TestPolicyRevisionChangesUnassignedNotIssuedAllocation(t *testing.T) {
	controller.ScenarioPolicyRevisionChangesUnassignedNotIssuedAllocation(t, httpConstructors())
}

func TestAggregateHostCPUStopsFourthReservation(t *testing.T) {
	controller.ScenarioAggregateHostCPUStopsFourthReservation(t, httpConstructors())
}

func TestUnknownHardEnforcementDoesNotStarveIndependentSoftWork(t *testing.T) {
	controller.ScenarioUnknownHardEnforcementDoesNotStarveIndependentSoftWork(t, httpConstructors())
}

func TestControllerHelperStagingCountsEveryPathBeforeLaunch(t *testing.T) {
	controller.ScenarioControllerHelperStagingCountsEveryPathBeforeLaunch(t, httpConstructors())
}

func TestControllerUnknownChildHoldsSlotAndScratchAcrossRestart(t *testing.T) {
	controller.ScenarioControllerUnknownChildHoldsSlotAndScratchAcrossRestart(t, httpConstructors())
}

func TestControllerObservedWaitDoesNotFreeScratchUntilCleanup(t *testing.T) {
	controller.ScenarioControllerObservedWaitDoesNotFreeScratchUntilCleanup(t, httpConstructors())
}

func TestControllerRuntimeCopiesAreChargedPerPath(t *testing.T) {
	controller.ScenarioControllerRuntimeCopiesAreChargedPerPath(t, httpConstructors())
}

func TestFailedStartHasPositiveNoChildProofAndRetainsScratchUntilCleanup(t *testing.T) {
	controller.ScenarioFailedStartHasPositiveNoChildProofAndRetainsScratchUntilCleanup(t, httpConstructors())
}

func TestTypedResourceRetryIndependentOfRejectedValidationEvidenceOrder(t *testing.T) {
	controller.ScenarioTypedResourceRetryIndependentOfRejectedValidationEvidenceOrder(t, httpConstructors())
}

func TestResourcePolicyHTTPPreservesOperatorReplayAndWire(t *testing.T) {
	controller.ScenarioResourcePolicyHTTPPreservesOperatorReplayAndWire(t, httpConstructors())
}

func TestTypedResourceAttemptsExhaustPersistently(t *testing.T) {
	controller.ScenarioTypedResourceAttemptsExhaustPersistently(t, httpConstructors())
}

func TestOrdinaryRejectionAfterResourceRetryDoesNotAuthorizeAnotherCalculation(t *testing.T) {
	controller.ScenarioOrdinaryRejectionAfterResourceRetryDoesNotAuthorizeAnotherCalculation(t, httpConstructors())
}

func TestTypedSyntheticResourceStopAutomaticallyGetsSufficientAllocation(t *testing.T) {
	controller.ScenarioTypedSyntheticResourceStopAutomaticallyGetsSufficientAllocation(t, httpConstructors())
}

func TestApplicationFailureTextCannotAuthorizeResourceRetry(t *testing.T) {
	controller.ScenarioApplicationFailureTextCannotAuthorizeResourceRetry(t, httpConstructors())
}

func TestRunDrainFansOutToTwoReservedWorkers(t *testing.T) {
	controller.ScenarioRunDrainFansOutToTwoReservedWorkers(t, httpConstructors())
}

func TestTerminalFiniteOverlapExplicitMissingOnlyAndSingleConsumption(t *testing.T) {
	controller.ScenarioTerminalFiniteOverlapExplicitMissingOnlyAndSingleConsumption(t, httpConstructors())
}

func TestUncertainRestartStillPublishesRetainedCandidate(t *testing.T) {
	controller.ScenarioUncertainRestartStillPublishesRetainedCandidate(t, httpConstructors())
}

func TestOfflineOriginalStartDeadlineRetainsRemainder(t *testing.T) {
	controller.ScenarioOfflineOriginalStartDeadlineRetainsRemainder(t, httpConstructors())
}

func TestRunValidatorsCancellationCommitContract(t *testing.T) {
	controller.ScenarioRunValidatorsCancellationCommitContract(t, httpConstructors())
}

func TestOversizedPerPathValidatorWorkDoesNotStarveIndependentCandidate(t *testing.T) {
	controller.ScenarioOversizedPerPathValidatorWorkDoesNotStarveIndependentCandidate(t, httpConstructors())
}

func TestWorkerBudgetReadsOnlyCurrentHeldOwnNativeReservation(t *testing.T) {
	controller.ScenarioWorkerBudgetReadsOnlyCurrentHeldOwnNativeReservation(t, httpConstructors())
}

func TestWorkerBudgetClosedSelectionUsesOrdinaryReconciliationPublicationAndFinal(t *testing.T) {
	controller.ScenarioWorkerBudgetClosedSelectionUsesOrdinaryReconciliationPublicationAndFinal(t, httpConstructors())
}

func TestWorkflowHTTPRegistrationReplayAndNoServerApproval(t *testing.T) {
	controller.ScenarioWorkflowHTTPRegistrationReplayAndNoServerApproval(t, httpConstructors())
}

func TestWorkflowHTTPRejectsMalformedAndOversizeBodies(t *testing.T) {
	controller.ScenarioWorkflowHTTPRejectsMalformedAndOversizeBodies(t, httpConstructors())
}

func TestWorkflowHTTPStatusAndControlWithoutRuntime(t *testing.T) {
	controller.ScenarioWorkflowHTTPStatusAndControlWithoutRuntime(t, httpConstructors())
}

func TestWorkflowMTLSDispatchAndRealCLI(t *testing.T) {
	controller.ScenarioWorkflowMTLSDispatchAndRealCLI(t, httpConstructors())
}

func TestProductionControllerWorkflowStartupAndUnconfiguredRestart(t *testing.T) {
	controller.ScenarioProductionControllerWorkflowStartupAndUnconfiguredRestart(t, httpConstructors())
}

func TestWorkerBudgetHTTPBeginFailureReturnsUnavailable(t *testing.T) {
	controller.ScenarioWorkerBudgetHTTPBeginFailureReturnsUnavailable(t, httpConstructors())
}
