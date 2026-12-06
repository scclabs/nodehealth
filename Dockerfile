# Build the standalone nodehealth manager binary.
ARG BASE_IMAGE=golang:1.27
FROM --platform=$BUILDPLATFORM ${BASE_IMAGE} AS builder
ARG TARGETOS
ARG TARGETARCH

WORKDIR /workspace
COPY go.mod go.mod
COPY go.sum go.sum
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH} go build -a -o nodehealth cmd/main.go

FROM gcr.io/distroless/static:nonroot
WORKDIR /
COPY --from=builder /workspace/nodehealth .
USER 65532:65532

LABEL org.opencontainers.image.source="https://github.com/scclabs/nodehealth"
LABEL org.opencontainers.image.description="Standalone GPU/RDMA node health quarantine and active diagnostic controller"

ENTRYPOINT ["/nodehealth"]
