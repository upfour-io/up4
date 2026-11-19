# up4 listen in a container, for a NAS or any Docker host.
# Build from this directory:  docker build -t up4 .
# Example setup: packaging/docker/compose.yaml

FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /out/up4 .

FROM alpine:3.22
# Handlers are often small shell scripts; curl and the CA bundle let them
# call other local services.
RUN apk add --no-cache ca-certificates curl tzdata \
 && addgroup -S -g 10001 up4 \
 && adduser -S -D -H -u 10001 -G up4 -h /var/lib/up4 up4 \
 && install -d -m 0700 -o up4 -g up4 /var/lib/up4 \
 && install -d -m 0755 /etc/up4
COPY --from=build /out/up4 /usr/local/bin/up4
# /etc/up4/config.yaml (mount read-only) and /var/lib/up4 (machine ID and
# limits; keep it, or every new container is a new machine in up4).
ENV XDG_CONFIG_HOME=/etc XDG_STATE_HOME=/var/lib
VOLUME ["/var/lib/up4"]
USER up4
ENTRYPOINT ["/usr/local/bin/up4"]
CMD ["listen"]
