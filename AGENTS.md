# AGENTS.md

Go controller that owns the SUSE Observability chart's PVC-backed StatefulSets and runs chart migrations. Tracking issue: https://github.com/StackVista/suse-observability-migration-controller/issues/1

## Build, lint and test

```bash
mise install
go build ./cmd/migration-controller
go vet ./...
golangci-lint run
go test -race ./...
docker build -t local/migration-controller .
mise exec -- zizmor --collect=workflows,actions,dependabot --strict-collection .
```

Module path is `github.com/stackvista/suse-observability-migration-controller`. Imports use three groups: standard library, external, internal.

See README.md for the pass, the desired-spec contract and RBAC. The chart side lives in `helm-charts-internal`.

## Layout

- `internal/controller`: the pass, Lease, readiness latch and health endpoints. New migrations are `Step`s (pre- or post-ready) and must be safe to re-run.
- `internal/statefulsets`: the iteration-1 step (restore lock, ownership, resize, apply, rollout). `Handover` is the seam for taking over Helm- or Argo-created StatefulSets.
- `internal/apply`: server-side apply and its ownership rules.
- `internal/resize` and `plan`, `preflight`, `execute`, `state`, `storageclass`, `lease`, `events`, `live`, `testutil`: the PVC resize, reused from pvc-resizer.

Tests use the client-go fake clientset, which models server-side apply field managers and conflicts.

## CI and images

- `migration-controller.yml` follows workload-observer: build and tests, govulncheck, golangci-lint, go-licenses, Zizmor, then an amd64 image build with a smoke test and the image-pipeline scan. `Required CI gate` fails unless every validation job succeeded.
- On main (push, weekly rebuild, manual dispatch) image-pipeline publishes `quay.io/stackstate/suse-observability-migration-controller:<sha8>-<run>-release`, signed with cosign. PRs publish nothing.
- The `Dockerfile` builds in a BCI golang stage onto BCI micro; `VERSION` is the image tag.
- Main failures notify Slack through Cerberus (`action: notify`).
- Keep workflow YAML free of comments except renovate/zizmor directives. Pin every action by SHA with the tag in a trailing comment.
- Every commit is signed; never use `--no-gpg-sign`.
