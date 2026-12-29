# Build the standalone nodehealth webhook adapter.
# Build context: docs/integrations/webhook-adapter
#   docker build -t <registry>/nodehealth-webhook-adapter:0.1.0 docs/integrations/webhook-adapter
ARG BASE_IMAGE=golang:1.27.5
FROM --platform=$BUILDPLATFORM ${BASE_IMAGE} AS builder
ARG TARGETOS
ARG TARGETARCH

WORKDIR /src
COPY go.mod ./
COPY main.go format.go ./
RUN CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o webhook-adapter .

FROM gcr.io/distroless/static:nonroot
WORKDIR /
COPY --from=builder /src/webhook-adapter .
USER 65532:65532

ENTRYPOINT ["/webhook-adapter"]
