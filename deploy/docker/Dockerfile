FROM golang:1.26.5-bookworm AS build
WORKDIR /src/backend
COPY backend/go.mod backend/go.sum ./
RUN go mod download
COPY backend/ ./
RUN CGO_ENABLED=0 go build -trimpath -o /out/node ./cmd/node && \
    CGO_ENABLED=0 go build -trimpath -o /out/client ./cmd/client

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends iproute2 stress-ng ca-certificates && \
    rm -rf /var/lib/apt/lists/* && useradd --uid 10001 --create-home cluster && \
    mkdir /data && chown cluster:cluster /data
COPY --from=build /out/node /usr/local/bin/node
COPY --from=build /out/client /usr/local/bin/client
COPY dashboard/ /app/dashboard/
USER cluster
EXPOSE 5001 8001
ENTRYPOINT ["node"]