FROM --platform=$BUILDPLATFORM golang:1.27.5@sha256:69a66737734b5ce5a8fd0d5f4a6f2cfa052d4c5771d9617947b0603680551deb AS builder
ARG TARGETOS
ARG TARGETARCH

WORKDIR /project
COPY go.mod go.sum ./
COPY test/k8s/go.mod test/k8s/go.sum ./test/k8s/
RUN cd test/k8s && go mod download

COPY . .
RUN cd test/k8s && CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /cdc-node ./cmd/cdc-node

FROM gcr.io/distroless/static:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5
WORKDIR /app
COPY --from=builder /cdc-node ./cdc-node
USER 65532:65532

ENTRYPOINT ["./cdc-node"]
