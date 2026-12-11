# suse-observability-migration-controller

Owns the SUSE Observability chart's PVC-backed StatefulSets and runs chart migrations. Tracking: [#1](https://github.com/StackVista/suse-observability-migration-controller/issues/1).

The controller is not implemented yet; this repository currently builds and publishes a placeholder binary.

## Build and test

```sh
mise install
go vet ./...
golangci-lint run
go test -race ./...
docker build -t local/migration-controller .
go run ./cmd/migration-controller version
```

## Images

Every build of main publishes `quay.io/stackstate/suse-observability-migration-controller:<sha8>-<run>-release` for linux amd64 and arm64 through [image-pipeline](https://github.com/StackVista/image-pipeline), with SBOM, provenance and cosign signatures. A weekly rebuild picks up base-image fixes. There are no versioned releases.
