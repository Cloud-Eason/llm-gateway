# 同一个 Dockerfile 构建所有二进制：--build-arg CMD=gateway|mockllm|worker|metering
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG CMD=gateway
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/app ./cmd/${CMD}

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/app /app
COPY configs /configs
USER nonroot:nonroot
ENTRYPOINT ["/app"]
