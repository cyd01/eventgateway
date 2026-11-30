FROM golang:1.23-alpine AS build
WORKDIR /src
COPY go.mod ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/event-gateway ./cmd/event-gateway
FROM alpine:3.21
RUN adduser -D -H -u 10001 app && mkdir -p /app/data && chown -R app:app /app
WORKDIR /app
COPY --from=build /out/event-gateway /usr/local/bin/event-gateway
COPY configs ./configs
USER app
EXPOSE 8080
ENTRYPOINT ["event-gateway", "configs/config.yaml"]
