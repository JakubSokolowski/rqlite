FROM golang:alpine AS builder

RUN apk add --no-cache \
    gcc \
    linux-headers \
    musl-dev

WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download

COPY . .

ENV CGO_ENABLED=1
RUN go build -ldflags="-w -s -X github.com/rqlite/rqlite/v10/cmd.CompilerCommand=musl-gcc" ./cmd/rqlited/.

FROM alpine:latest

COPY --from=builder /app/rqlited /bin/rqlited

RUN mkdir -p /rqlite/file

VOLUME /rqlite/file

EXPOSE 4001 4002

ENTRYPOINT ["/bin/rqlited"]
