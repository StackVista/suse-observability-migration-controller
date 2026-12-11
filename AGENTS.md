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

## CI and images

- `migration-controller.yml` follows workload-observer: build and tests, govulncheck, golangci-lint, go-licenses, Zizmor, then an amd64 image build with a smoke test and the image-pipeline scan. `Required CI gate` fails unless every validation job succeeded.
- On main (push, weekly rebuild, manual dispatch) image-pipeline publishes `quay.io/stackstate/suse-observability-migration-controller:<sha8>-<run>-release`, signed with cosign. PRs publish nothing.
- The `Dockerfile` builds in a BCI golang stage onto BCI micro; `VERSION` is the image tag.
- Main failures notify Slack through Cerberus (`action: notify`).
- Keep workflow YAML free of comments except renovate/zizmor directives. Pin every action by SHA with the tag in a trailing comment.
- Every commit is signed; never use `--no-gpg-sign`.
