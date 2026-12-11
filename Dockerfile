ARG BASE_IMAGE=registry.suse.com/bci/bci-micro:16.1@sha256:fefab9e733eb35ae19294ed3db2a408794f297d765c472199a1cac0ec00f39af

FROM registry.suse.com/bci/golang:1.26.11@sha256:cb121a8ecf69f958a880836a5a163a91db3afb5c8c42976b8aa69bbefc5b5108 AS builder
ENV GOTOOLCHAIN=local CGO_ENABLED=0
ARG VERSION=dev
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN go build -trimpath -ldflags="-w -X main.version=${VERSION}" -o /migration-controller ./cmd/migration-controller

FROM ${BASE_IMAGE}
COPY --from=builder /migration-controller /usr/local/bin/migration-controller
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/migration-controller"]
