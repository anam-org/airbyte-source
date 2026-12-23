# syntax=docker/dockerfile:1

ARG GO_VERSION=1.26.12
FROM golang:${GO_VERSION} AS build

WORKDIR /airbyte-source
COPY . .

RUN go mod download
RUN CGO_ENABLED=0 go build -ldflags="-s -w" -trimpath -o /connect

FROM alpine:latest

RUN apk add --no-cache ca-certificates
COPY --from=build /connect /usr/local/bin/
ENV AIRBYTE_ENTRYPOINT "/usr/local/bin/connect"
ENTRYPOINT ["/usr/local/bin/connect"]
