# Rhiza KV Kubernetes validation

## Standalone Local deployment with S3 backup

`deploy/rhiza-k8s/local` is a separate, single-writer production template for
Rhiza Local mode. It runs one `velorix-meta` Deployment replica with
`strategy: Recreate`, uses the same Velorix image for both init and main
containers, enables native mTLS and bearer authentication, and configures S3
backup with `before-ack` durability. It does not install or use the Rhiza
operator.

The initContainer runs the application-owned `velorix-meta init-local`
command, with the same immutable Velorix image, ConfigMap, Secrets, TLS files,
object-store settings, and mounted `VELORIX_RHIZA_DATA_DIR` as the main
container. It opens Rhiza, waits for recovery and reconciliation to finish,
then closes the database before exiting. The `serve` process subsequently opens
Rhiza with the same configuration and same `DataDir`. Rhiza has no dedicated
init CLI or image; both commands belong to the Velorix application. The
initContainer does not start the Meta service or report its readiness.
Its CPU, memory, and ephemeral-storage requests and limits are set comparable
to the main process because opening Rhiza and reconciling an archive is native
database work, not a lightweight configuration parse. These are initial
resource settings, not a measured budget: no image build or Kubernetes run was
performed, so peak init resource use is unqualified. `check-config` remains a
separate, non-opening preflight command and is not used for recovery.

For the standalone binary, the command sequence is `velorix-meta init-local`
followed by `velorix-meta serve` in the main container, with identical Rhiza
configuration and the same mounted data directory. The all-in-one image
uses the `meta` argument to dispatch to `velorix-meta`; `velorix-all` is the
image name, not a native executable. For example, invoke the image with
`meta init-local`, then run it again with `meta serve`, keeping the same
environment and volume options on both invocations:

```sh
docker run --rm --env-file ./meta.env -v velorix-meta-data:/var/lib/velorix-meta \
  ghcr.io/mrchypark/velorix-all@sha256:REPLACE_WITH_DIGEST meta init-local
docker run --rm --env-file ./meta.env -v velorix-meta-data:/var/lib/velorix-meta \
  ghcr.io/mrchypark/velorix-all@sha256:REPLACE_WITH_DIGEST meta serve
```

All-in-one `all` mode already starts Meta and opens Rhiza as part of the
combined service; it does not need a separate init container. Local mode is
explicitly selected and this deployment does not change existing
operator-managed cluster users to Local mode.

This contract follows the official [Rhiza v0.21.1 Local init-container
recovery guide](https://raw.githubusercontent.com/mrchypark/rhiza/v0.21.1/docs/local-init-container-recovery.md),
introduced by upstream commit
[`66e2416b52e3d64aa86134b7b0c8b70c5ace88be`](https://github.com/mrchypark/rhiza/commit/66e2416b52e3d64aa86134b7b0c8b70c5ace88be).
The active Cargo pin is v0.49.2; CI and Rhiza-enabled Docker source builds
use Go 1.27.5. Published macOS ARM64 and Linux AMD64/ARM64 native archives
match their checksum sidecars. The existing embedded `Db` path is retained;
neither the new `App` facade nor a new operator/CRD is enabled by this update.
Keep a pre-upgrade backup: in-place binary rollback and mixed-version operation
are not qualified. Existing user data and GCS archives are outside local test
scope. See the [upgrade assessment](../architecture/rhiza-migration.md).

The historical v0.21.2 Local maintenance fix accepts a release only after
bounded stable readback sees the exact expected free control at a changed
object version; uncertain work, errors, cancellation, and held controls remain
fail-closed. It does not add archive/API changes or a manual unlock for an
orphaned held token. External exclusion of concurrent writers remains
required.

For each init-local/serve lifecycle, use the same Rhiza configuration and the
same mounted `DataDir`; init-local must complete native open/recovery and
reconciliation and successfully close before acknowledging completion. The
main process then opens the same directory and configuration. This sequence
does not provide a lock against another external writer: deployment operations
must still enforce single-writer exclusion. The historical runtime evidence
below remains attributed to v0.21.1. Separate v0.21.2 evidence is recorded in
the current architecture assessment; it does not qualify a Kubernetes
deployment or live-cloud behavior.

The main container deliberately uses `emptyDir` for its working directory, so
Pod replacement depends on Rhiza's S3 recovery path. The manifest configures
`before-ack`. A successful Kubernetes render or `check-config` result alone
does not prove that data was restored. The native Local recovery test has now
passed against Rhiza 0.21.0; its evidence and limits are recorded below. That
test did not run this Kubernetes manifest.

### Native Local S3 recovery evidence

The local service recovery run used Rhiza 0.21.0 in Local mode, Velorix Meta
production admission with native mTLS, and a pinned local Versity Gateway. It
restored twice from a fresh local data directory: first the existing output remained
sum/count `2.5/1`; after a new input it became `4/2`, and the same-offset
duplicate retry left it unchanged. The second empty-directory restore retained
`4/2`. The run also recorded eight checkpoint bodies with the Arrow IPC ZSTD
codec, zero old-source batch GETs during first-restore boot, and one GET for the
new source batch. The run-local result, cleanup record, and query audit are not
checked-in artifacts and are not public proof. The source path is implemented
in [rhiza_recovery.rs](../../crates/velorix-meta/tests/rhiza_recovery.rs); this
historical local run does not qualify a Kubernetes deployment or live cloud.

This proves the tested local service path only. The API and worker in that run
used local-development mode and logical fencing; the evidence explicitly says
production bounded failover and production multi-writer safety are false. It
was not a Kubernetes deployment test and does not validate a built or pinned
container image, Kubernetes Secret wiring, cluster scheduling, or production
cloud S3 behavior.
The API/worker checkpoint objects in S3 are separate from Rhiza's own Local
archive; configuring one does not configure or qualify the other.

This template is greenfield. Before first use, replace the placeholder image
with an immutable image digest built from the current Velorix source; both
containers must use the same digest. `imagePullPolicy: IfNotPresent` allows the
cluster to pull that digest when it is absent locally. Replace the S3 endpoint,
bucket, and prefix placeholders. Use a new dedicated bucket or prefix for this
Local store; do not point it at an existing Rhiza cluster archive. Preserve the
same `VELORIX_RHIZA_CLUSTER_ID`, node ID, S3 bucket, and prefix for the life of
this store. Do not reuse that archive namespace for a replacement store.

Provision these Secrets in the target namespace before applying the Kustomize
directory:

- `velorix-meta-local-auth`, with key `token` for the Velorix gRPC bearer
  credential.
- `velorix-meta-local-s3`, with keys `access_key` and `secret_key`; add
  `session_token` when using temporary S3 credentials. A workload identity
  configuration may replace static credentials if its SDK credential chain is
  verified for the target environment.
- `velorix-meta-local-tls`, with `tls.crt`, `tls.key`, and `ca.crt`. The
  certificate must cover the Service DNS name `velorix-meta-local` and the
  namespace-qualified Service name used by clients.

Set the image to a digest in `deploy/rhiza-k8s/local/deployment.yaml` and fill
the endpoint, bucket, and unique prefix in `configmap.yaml`. Then render and
inspect the result with `kustomize build deploy/rhiza-k8s/local`. Apply only
with an explicit target context, for example
`kubectl --context "<isolated-context>" --namespace "<dedicated-namespace>" apply -k deploy/rhiza-k8s/local`.
Never apply this template using an implicit context.

The checked-in image value `velorix-meta:PIN_REQUIRED` is deliberately a
placeholder. No Velorix image was built or digest-pinned for this template.
After building and publishing an image from the current source, replace both
container references with its resolved immutable digest. From the repository
root, the command has this form:

```sh
cd deploy/rhiza-k8s/local
kustomize edit set image velorix-meta=registry.example.com/velorix/velorix-meta@sha256:REPLACE_WITH_RESOLVED_DIGEST
cd ../../..
```

Create the namespace and Secrets with an explicit isolated context. The
`--from-file` inputs must be outside the repository and contain only their
corresponding token, credential, or certificate material:

```sh
kubectl --context "<isolated-context>" create namespace "<dedicated-namespace>"
kubectl --context "<isolated-context>" --namespace "<dedicated-namespace>" create secret generic velorix-meta-local-auth --from-file=token=/secure/path/meta-bearer-token
kubectl --context "<isolated-context>" --namespace "<dedicated-namespace>" create secret generic velorix-meta-local-s3 --from-file=access_key=/secure/path/s3-access-key --from-file=secret_key=/secure/path/s3-secret-key
kubectl --context "<isolated-context>" --namespace "<dedicated-namespace>" create secret generic velorix-meta-local-tls --from-file=tls.crt=/secure/path/server.crt --from-file=tls.key=/secure/path/server.key --from-file=ca.crt=/secure/path/client-ca.crt
sh scripts/check-rhiza-local-k8s-contract.sh
kustomize build deploy/rhiza-k8s/local
kubectl --context "<isolated-context>" --namespace "<dedicated-namespace>" apply -k deploy/rhiza-k8s/local
```

The apply command is an example only; this task did not build an image or apply
the template to Kubernetes. Init resource sizing has not been measured against
a built image or a live cluster.

`Recreate` and `replicas: 1` serialize rollouts managed by this Deployment;
they do not fence another workload or an operator that uses the same S3
namespace. Enforce external single-writer quiescence for maintenance, restore,
or any second process that could open this archive. The Local archive identity
is independent of the old three-voter operator deployment below; do not reuse
its manifests, cluster membership, or S3 prefix.

Never use `kubectl delete --force --grace-period=0` as a recovery or fencing
step. Removing a Pod object does not prove
the process stopped on an unreachable node. Before any restore or second writer
starts, confirm the old process/container has terminated and externally fence
the node if its state is uncertain. Do not run two Velorix processes against
the same Local archive.

Run `sh scripts/check-rhiza-local-k8s-contract.sh` for an offline Kustomize
render and local YAML structural check. It uses Kustomize, Mike Farah `yq`,
and `jq`; it does not call `kubectl` or contact a Kubernetes API server.
This contract proves the manifest shape only, not Rhiza recovery or production
cloud behavior. CI runs the Rhiza backend/recovery jobs and managed timeline test, but does not invoke this Local manifest contract script. The successful local run is therefore not a CI gate.

## Operator-managed HA deployments (RhizaCluster)

Legacy Rhiza 0.19.0 manifests, operator files, and gate scripts have been
removed.

For three-voter Operator-managed Kubernetes deployments and recovery on
`v1alpha2 RhizaCluster`, see
[`deploy/rhiza-k8s/managed/README.md`](../../deploy/rhiza-k8s/managed/README.md).
