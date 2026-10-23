# One Dockerfile builds every binary: --build-arg CMD=gateway|mockllm|worker|metering
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG CMD=gateway
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/app ./cmd/${CMD}
# The gateway's metering spool (DESIGN.md §17.3): created here owned by nonroot, so a volume mounted on it inherits that.
RUN mkdir -p /out/spool

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/app /app
COPY --from=build --chown=65532:65532 /out/spool /var/lib/gateway/spool
COPY configs /configs
USER nonroot:nonroot
ENTRYPOINT ["/app"]
