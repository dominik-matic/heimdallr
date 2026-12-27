# syntax=docker/dockerfile:1

FROM --platform=$BUILDPLATFORM golang:1.25.6 AS build
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .

ARG VERSION=dev
ARG TARGETOS TARGETARCH
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build \
    -ldflags "-s -w -X main.Version=${VERSION}" \
    -o /heimdallr ./cmd/heimdallr

FROM gcr.io/distroless/static:nonroot
COPY --from=build /heimdallr /heimdallr
COPY policy.yml /etc/heimdallr/policy.yml
ENV HEIMDALLR_POLICY_PATH=/etc/heimdallr/policy.yml
EXPOSE 50051 9090
USER nonroot:nonroot
ENTRYPOINT ["/heimdallr"]
