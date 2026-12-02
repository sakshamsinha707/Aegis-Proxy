# syntax=docker/dockerfile:1

FROM golang:1.25-alpine AS builder

WORKDIR /src
COPY . .

# Ensure dependencies are resolved and build static binaries.
RUN go mod tidy && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/aegis-proxy ./cmd/proxy && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/mock-upstream ./cmd/mock-upstream

FROM alpine:3.20

RUN adduser -D -u 10001 aegis
COPY --from=builder /out/aegis-proxy /usr/local/bin/aegis-proxy
COPY --from=builder /out/mock-upstream /usr/local/bin/mock-upstream

USER aegis
EXPOSE 8080 9100

ENTRYPOINT ["/usr/local/bin/aegis-proxy"]
CMD ["-config", "/etc/aegis/config.json"]
