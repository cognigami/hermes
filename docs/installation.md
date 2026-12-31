# Installing Hermes

For a first foreground calculation, use [Getting Started](getting-started.md). This guide covers prerequisites, trust, Darwin service installation, and lifecycle. Contributor builds belong in [Development](development.md); tested environments and limits belong in the [project README](../README.md#capabilities-and-evidence).

Installation, host access, credential changes, and service operations require separate operator authority. The examples below do not grant it.

## Prerequisites

Choose the exact host, account, native architecture, application, paths, and resource approval before installation.

- **Infrastructure:** supplied persistent-service packages target `darwin/amd64` (`GOAMD64=v1`) and `darwin/arm64` (`GOARM64=v8.0`). They are cgo-free. No Linux persistent-service, Windows, or WSL package is supplied. A Linux finite worker is a separate execution mode, not a requirement for a Linux controller.
- **Target host:** macOS utilities and `/bin/sh`; no Go, compiler, `just`, or source checkout is needed to run a package. Check the selected target against the actual host. Compilation alone does not qualify it.
- **Application:** provision the approved runtime and validator separately at absolute executable paths. Protect their scripts, libraries, and data dependencies. For the Python example, provision a persistent Python environment with NumPy and retain the supplied wrapper/validator files; do not copy the interpreter into an archive. See the [example prerequisites](../examples/python-study/README.md).
- **Identity and budget:** use stable worker, session, and host IDs, one agent authority and one approved aggregate budget per physical host. Include co-located controller overhead. CPU count, observed RAM, and free disk do not grant capacity. See the [policy example](operations.md#resource-policy-example).
- **Storage:** use separate dedicated controller and agent roots. Preserve initialized roots, spools, identities, issued artifacts, and retained results through upgrades. There is no purge or automatic garbage collector.

A package contains its executable, `install.sh`, `uninstall.sh`, `lifecycle.sh`, `service.plist`, `service.sh`, `build-info.txt`, and `SHA256SUMS`. Controller and agent packages are separate. The plist is an installer-completed escaped scalar/argv template, not directly loadable. Obtain approved packages through the [explicit target build workflow](development.md#explicit-darwin-packages); this is not an instruction to rebuild operational outputs.

`--version` reports build, protocol, target, ISA, CGO, and explicit capabilities. It discovers no resources and admits no work. Preserve issued artifact identities and live/recoverable dependencies; unused exports need [explicit scoped retirement](development.md#generated-outputs-and-preservation), not blanket binary retention.

## Credentials and trust

Hermes consumes externally provisioned PEM files. It has no certificate-generation command. Obtain these from the operator's approved CA or local test-PKI procedure before starting the foreground example:

| File/identity | Required use |
|---|---|
| CA PEM | Trust roots for the controller's server certificate and the clients it accepts; distribute the appropriate CA file to each participant |
| Controller certificate and matching private key | Server authentication; subject alternative name must match the operator/agent URL, such as DNS `localhost` for `https://localhost:8443` or the exact IP SAN for an IP URL |
| Operator certificate and matching private key | Client authentication, common name exactly `operator` |
| Worker certificate and matching private key | Client authentication, common name exactly `worker:<configured-worker-ID>`; the synthetic example uses `worker:synthetic-local` |

Use certificates valid for their TLS purposes and validity interval, signed by the configured trusted CA. TLS 1.3, hostname verification, and verified client certificates are mandatory. A common name does not replace the server SAN. The controller's `--workers` allowlist must include the exact worker ID; a worker certificate is not an operator certificate. There is no plaintext mode or remote shell.

Protect private keys, configuration, state, and logs. Do not place secrets in command arguments. Credential rotation needs a separately approved lifecycle change; there is no general hot reload. Kaggle API credentials are separate and remain controller-side; see [Kaggle credentials](kaggle.md#credentials-origins-and-startup).

## Foreground setup

A foreground run needs no service installation or privileged account. Provision the trust files above, approved absolute runtime/validator paths, a complete [startup resource policy](operations.md#resource-policy-example), and fresh dedicated private roots for the selected synthetic example. Use the supported [controller](reference.md#hermes-controller), [agent](reference.md#hermes-agent), and [operator](reference.md#hermes) flags.

The [Getting Started](getting-started.md) sequence supplies the Python-specific identities and literal arguments. The broader [operator procedure](operations.md#operator-start-status-stop-and-recovery) covers publication, submission, observation, drain, and same-original recovery. Do not substitute an internal integration fixture for public setup or treat an unexecuted command sequence as qualification.

## Darwin service installation

These are privileged **operator-run** operations. Use an already provisioned non-root account, such as `_hermes`; the installer does not create it. System-domain labels are `org.hermes.controller` and `org.hermes.agent`. The plist uses `UserName`, `RunAtLoad=true`, `KeepAlive=true`, and a ten-second crash-restart throttle. The selected semantics are login-independent; actual reboot/logout behavior needs its own qualification.

From the appropriate extracted package:

```sh
sudo sh ./install.sh USER INSTALL_DIR STATE_ROOT CA_SOURCE CERT_SOURCE KEY_SOURCE [entrypoint arguments...]
```

Before invoking it:

1. Provision clean absolute dedicated install and state paths, neither containing the other. Use separate controller/agent directories. Neither root may be a symlink; normal macOS `/var` ancestors are permitted for state only.
2. Make the install parent and all ancestors root-owned, non-group/world-writable, and symlink-free. A writable home ancestor fails even with a root-owned child. The installer does not recursively create or chown the parent. The state parent must exist and be traversable by the service account.
3. Supply protected source credentials and approved entrypoint arguments. The installer supplies `--root`, `--ca`, `--cert`, and `--key`; do not duplicate them. Remaining arguments become literal plist strings, not shell expressions. Control/newline arguments fail.

Only known leaf directories are created under umask `077`, with ownership and modes rechecked before copy/registration. State is service-owned mode `0700` and retained. The installed binary and marker are root-owned and not group/world-writable. Copied credentials are service-owned mode `0600` in mode `0700` `credentials/`; the plist is root:wheel mode `0644`, containing paths, not secrets.

The following **synthetic command shapes** require real approved files and capacities. They are not a ready-to-run installation script:

```sh
# Controller package; server certificate matches https://localhost:8443.
sudo sh ./install.sh _hermes /opt/hermes-controller /var/lib/hermes-controller \
  /secure/controller-ca.pem /secure/controller-cert.pem /secure/controller-key.pem \
  --listen 127.0.0.1:8443 --workers synthetic-local \
  --validator /opt/apps/hermes-synthetic-validator \
  --resource-policy /secure/controller-resource-policy.json

# Agent package; certificate CN is worker:synthetic-local.
sudo sh ./install.sh _hermes /opt/hermes-agent /var/lib/hermes-agent \
  /secure/agent-ca.pem /secure/agent-cert.pem /secure/agent-key.pem \
  --worker synthetic-local --session synthetic-session --host-id synthetic-host \
  --url https://localhost:8443 --runtime /opt/apps/hermes-synthetic
```

The policy must approve the matching host/worker, baseline, profiles, process limit, and helper/transfer reservations. No runtime discovery or synthetic-backend override supplies missing approval.

Nonempty unmanaged directories and foreign labels/plists are refused. An identical repeat install preserves registration/disable intent. Changed bytes, credentials, or configuration require verified uninstall before replacement; never overwrite a running binary. Partial failure retains known recovery files and does not delete unknown content.

## Intentional stop, start and uninstall

Serialize lifecycle operations against manual starts, installers, and managed-file edits. There is no atomic check/delete or orchestration lock.

```sh
sudo sh ./lifecycle.sh stop INSTALL_DIR STATE_ROOT
sudo sh ./lifecycle.sh start INSTALL_DIR STATE_ROOT
sudo sh ./uninstall.sh INSTALL_DIR STATE_ROOT
```

For a planned managed controller change, first complete the [closed-and-drained handoff](kaggle.md#live-managed-preparation-drain-and-exact-owner-recovery). Raw lifecycle stop does not perform it. Start the same-root replacement closed, verify its configuration and current-generation closed state, then explicitly resume under separate authority. Native application/helper quiescence remains a separate obligation.

Choose replacement readers for the retained state, not only the new configuration. Once v1 memory-diagnostic sources or standing ordinary-retry receipts have been issued, pre-feature binaries are not a validated rollback. Preserve [issued-feature compatibility](kaggle-adapter-design.md#issued-feature-compatibility) even when optional configuration is disabled. Never replace bytes behind an issued agent/scientific digest.

`stop` disables the exact service, issues at most one bootout when registered, and checks absence. After successful bootout it permits at most ten 0.1-second waits while registration is positively observed. Unknown fails immediately; persistent registration fails without deletion. Under `LC_ALL=C`, only successful `launchctl print` is registered, and only exit `113` with the exact-label two-line `Bad request.` / `Could not find service "<exact-label>" in domain for system` is qualified absence. Other OS, IPC, or permission diagnostics are unknown. This bounds polling, not utility execution.

Do not substitute `launchctl stop` or bare signals for persistent stop. Explicit start enables/registers the same plist; it does not reopen run, worker, workflow, or managed-preparation controls.

Before agent uninstall, perform authenticated drain and confirm execution/result reconciliation. Controller uninstall needs positive local helper exit, not remote-agent quiescence. The controller owns validators/adapters, not agent application processes. Launchd process-group cleanup remains enabled (`AbandonProcessGroup=false`), but does not prove every child exited. Unpublished bytes may coexist with proven quiescence and must remain.

Both uninstallers boot out, then invoke installed core `check-quiescence --root STATE_ROOT`. **Only exit 0 licenses removal.** Busy state, missing/incomplete metadata, unknown schema, started/unproven children, or inaccessible committed WAL remain nonzero uncertainty. Inspection holds exclusive authority; it neither initializes/repairs state nor signals discovered PIDs. A checkpointed-main read without sidecar writes requires absent/empty WAL and no nonempty rollback journal. Never ignore committed WAL with `immutable`.

Unknown/busy preserves the executable, copied credentials, plist, marker, and state. Success removes only the known executable, copied credentials, marker, exact plist, and possibly empty install directories. Unknown files, state, spool, results, identities, journals, and database remain. Source keys remain too. Repeated absence is idempotent only with qualified registration evidence. Never clear metadata to make inspection pass; lock release before deletion relies on operator serialization against restart.
