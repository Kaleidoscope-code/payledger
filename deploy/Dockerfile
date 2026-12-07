FROM golang:1.26-alpine AS builder
WORKDIR /app
ARG GOPROXY=https://goproxy.cn,https://proxy.golang.org,direct
ENV GOPROXY=${GOPROXY}

COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download

COPY . .
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/order-api ./cmd/order-api \
 && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/ledger-rpc ./cmd/ledger-rpc \
 && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/mock-paygw ./cmd/mock-paygw

FROM alpine:3.20
RUN apk add --no-cache ca-certificates tzdata
WORKDIR /app
COPY --from=builder /out/order-api /app/order-api
COPY --from=builder /out/ledger-rpc /app/ledger-rpc
COPY --from=builder /out/mock-paygw /app/mock-paygw
COPY configs/config.yaml /app/config.yaml
EXPOSE 8080 9090 8089
ENTRYPOINT ["/app/order-api", "-config", "/app/config.yaml"]
