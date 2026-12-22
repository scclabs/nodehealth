# Build the standalone nodehealth manager binary.
ARG BASE_IMAGE=golang:1.27.5
FROM --platform=$BUILDPLATFORM ${BASE_IMAGE} AS builder
ARG TARGETOS
ARG TARGETARCH
ARG VERSION=dev
ARG COMMIT=none
ARG BUILD_DATE=unknown

WORKDIR /workspace
COPY go.mod go.mod
COPY go.sum go.sum
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH} \
    go build -trimpath \
    -ldflags="-s -w -X github.com/scclabs/nodehealth/internal/version.Version=${VERSION} -X github.com/scclabs/nodehealth/internal/version.Commit=${COMMIT} -X github.com/scclabs/nodehealth/internal/version.BuildDate=${BUILD_DATE}" \
    -o nodehealth ./cmd && \
    CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH} \
    go build -trimpath \
    -ldflags="-s -w -X github.com/scclabs/nodehealth/internal/version.Version=${VERSION} -X github.com/scclabs/nodehealth/internal/version.Commit=${COMMIT} -X github.com/scclabs/nodehealth/internal/version.BuildDate=${BUILD_DATE}" \
    -o nodehealth-straggler ./cmd/nodehealth-straggler

FROM gcr.io/distroless/static:nonroot
WORKDIR /
COPY --from=builder /workspace/nodehealth .
COPY --from=builder /workspace/nodehealth-straggler .
USER 65532:65532

LABEL org.opencontainers.image.source="https://github.com/scclabs/nodehealth"
LABEL org.opencontainers.image.description="Standalone GPU/RDMA node health quarantine and active diagnostic controller"

ENTRYPOINT ["/nodehealth"]
