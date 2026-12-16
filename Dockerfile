# Build stage: static (CGO-free) cronos binary. GOTOOLCHAIN=local makes the build fail instead of downloading a toolchain if go.mod ever needs a newer Go than this image's 1.26.
FROM golang:1.26-alpine3.25 AS build
WORKDIR /src
ENV CGO_ENABLED=0 GOTOOLCHAIN=local
COPY go.mod go.sum ./
RUN go mod download
COPY cmd/ cmd/
COPY internal/ internal/
RUN --mount=type=cache,target=/root/.cache/go-build \
    go build -trimpath -ldflags="-s -w" -o /out/cronos ./cmd/cronos

# Runtime stage: one image for both roles, chosen at run time with --role=api or --role=worker.
FROM alpine:3.25
RUN addgroup -S -g 10001 cronos \
    && adduser -S -D -H -u 10001 -G cronos -s /sbin/nologin cronos
COPY --from=build /out/cronos /usr/local/bin/cronos
USER 10001:10001
ENTRYPOINT ["/usr/local/bin/cronos"]
