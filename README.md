# suse-observability-migration-controller

Owns the SUSE Observability chart's PVC-backed StatefulSets and runs chart migrations. Tracking: [#1](https://github.com/StackVista/suse-observability-migration-controller/issues/1).

Each StatefulSet the controller owns is described by a desired-spec ConfigMap that the chart renders. The controller creates and server-side applies the StatefulSets, and grows their PVCs when a volumeClaimTemplate size goes up. It is not a reconciler: it makes one pass each time its pod starts, and a change to any desired spec restarts the pod through a checksum on its template. Design: [#1](https://github.com/StackVista/suse-observability-migration-controller/issues/1).

## Build and test

```sh
mise install
go vet ./...
golangci-lint run
go test -race ./...
docker build -t local/migration-controller .
go run ./cmd/migration-controller version
```

## Run locally

```sh
NAMESPACE=my-ns go run ./cmd/migration-controller run --kubeconfig ~/.kube/config
```

In-cluster config is used when available; otherwise the standard kubeconfig rules apply.

| Variable | Meaning |
|---|---|
| `NAMESPACE` | Namespace to manage (required) |
| `POD_NAME` | Lease holder and Event source; defaults to the hostname |
| `LISTEN_ADDRESS` | Address of `/healthz` and `/readyz`; default `:8080` |
| `STORAGECLASS_CHECK` | Refuse to expand PVCs whose StorageClass disallows expansion |
| `OFFLINE_STORAGE_CLASSES` | Comma-separated classes whose driver only expands detached volumes |
| `FS_RESTART_AFTER` | Restart a pod whose filesystem resize is still pending after this long (seconds or a Go duration) |
| `NO_PROGRESS_TIMEOUT` | Fail a resize whose PVC status stops changing for this long |

## Desired-spec contract

The chart renders one ConfigMap per owned StatefulSet:

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: suse-observability-kafka-desired-spec
  labels:
    migration-controller.observability.suse.com/desired-spec: "true"
data:
  statefulset.yaml: |
    apiVersion: apps/v1
    kind: StatefulSet
    metadata:
      name: suse-observability-kafka
    spec:
      ...
```

- `statefulset.yaml` holds the StatefulSet exactly as the chart would render it, `volumeClaimTemplates` included. Its namespace is the ConfigMap's.
- Every StatefulSet needs at least one volumeClaimTemplate with `accessModes` and a storage request.
- Two ConfigMaps naming the same StatefulSet fail the pass.
- The ConfigMap must never carry Argo CD `Replace=true,Force=true`: recreating it changes its UID, and Kubernetes then deletes the StatefulSet it owns.

## Execution

Startup serves `/healthz` (always OK) and `/readyz` (OK once the pre-ready steps finish; it then stays OK). A pass takes the Lease `suse-observability-migration-controller`, runs the pre-ready steps, latches Ready, then runs the post-ready steps. A failed pre-ready step records an Event, releases the Lease and retries with backoff; the pod stays not-Ready. Post-ready failures are only logged and recorded. Iteration 1 has one pre-ready step, `statefulsets`:

1. **Restore lock.** If any Deployment or StatefulSet in the namespace has `stackstate.com/restore-in-progress`, the step writes nothing and fails.
2. **Ownership.** A live StatefulSet without a controller ownerReference to its ConfigMap (matched by UID) is never written. The step fails with `StatefulSetNotOwned`.
3. **Resize.** PVCs below the desired size are expanded and settled first, then every StatefulSet whose volumeClaimTemplates differ is orphan-deleted. A smaller size only changes the template (`TemplateSmallerThanPVC`); PVCs are never shrunk. StorageClass or access-mode changes fail pre-flight and nothing is changed. Offline classes are resized while their StatefulSet is stopped, before any online StatefulSet is deleted.
4. **Apply.** Each StatefulSet is server-side applied as field manager `migration-controller`, without force, with an ownerReference to its ConfigMap. Missing ones are created. A live StatefulSet keeps its volumeClaimTemplates, since they are immutable. `KAFKA_CFG_INTER_BROKER_PROTOCOL_VERSION` always takes its live value, or the value from before a resize recreate, because kafkaup-operator sets it. When another manager (backup-cli's `sts-backup`) owns `spec.replicas`, the main apply leaves it out and `migration-controller-replicas` force-applies only `replicas`. Any other conflict records `ApplyConflict` with the managers and fields, and fails the step after the remaining StatefulSets are applied.
5. **Rollout.** The step waits until every StatefulSet has all replicas ready on its current revision; old pods still terminating keep it waiting.

Progress lives in annotations under `migration-controller.observability.suse.com/`, so a pass interrupted at any point converges when the pod starts again.

### Events

| Reason | Type | On |
|---|---|---|
| `StatefulSetCreated` | Normal | StatefulSet |
| `WaitingForRollout` | Normal | StatefulSet |
| `MigrationReady` | Normal | controller Pod |
| `MigrationStepFailed` | Warning | controller Pod |
| `RestoreInProgress` | Warning | locked Deployment or StatefulSet |
| `StatefulSetNotOwned` | Warning | StatefulSet |
| `ApplyConflict` | Warning | StatefulSet |
| `VolumeResized`, `PodRestartedForResize`, `StatefulSetOrphaned` | Normal | PVC, Pod, StatefulSet |
| `TemplateSmallerThanPVC`, `VolumeLargerThanDesired`, `UnsupportedTemplateChange`, `PreflightFailed` and other pre-flight reasons | Warning | StatefulSet or PVC |
| `VolumeResizeFailed`, `VolumeResizeRetrying`, `VolumeResizeInfeasible`, `ReplicasNotReady` | Warning | PVC or StatefulSet |

## RBAC

Namespaced Role:

| Resource | Verbs |
|---|---|
| `statefulsets` | get, list, watch, create, patch, delete (patch and delete may be limited to the owned names) |
| `persistentvolumeclaims` | get, list, patch |
| `pods` | get, list, delete |
| `configmaps` | get, list |
| `deployments` | list |
| `events` (`events.k8s.io`) | create |
| `events` (core) | list (driver messages for infeasible resizes) |
| `leases` | get, create, update, delete |

ClusterRole: `storageclasses` get, for `STORAGECLASS_CHECK`.

## Images

Every build of main publishes `quay.io/stackstate/suse-observability-migration-controller:<sha8>-<run>-release` for linux amd64 and arm64 through [image-pipeline](https://github.com/StackVista/image-pipeline), with SBOM, provenance and cosign signatures. A weekly rebuild picks up base-image fixes. There are no versioned releases.
