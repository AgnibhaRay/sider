# Upgrading a container made from an image of Sider 2.1 or earlier:
#
# That image ran as root in /root. Its tables were in /root/data, which the
# README said to mount, but its write-ahead log was /root/sider.wal, inside the
# container. Removing the old container deletes the log and every write that is
# only in it, so copy both out first ("old" is the container's name):
#
#   docker stop old
#   mkdir -p sider-data/tables
#   docker cp old:/root/data/. sider-data/tables/
#   docker cp old:/root/sider.wal sider-data/sider.wal
#   sudo chown -R 10001:10001 sider-data
#   docker run -d -p 127.0.0.1:4000:4000 -p 127.0.0.1:4001:4001 \
#     -v "$PWD/sider-data:/data" -e SIDER_AUTH_TOKEN=... sider
#
# The first start converts the files and keeps the originals in
# /data/tables/legacy-backup.

FROM golang:1.27-alpine3.24 AS build
WORKDIR /src
COPY go.mod main.go ./
COPY engine ./engine
COPY internal ./internal
ARG VERSION=
# An empty VERSION keeps the one in the source.
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w ${VERSION:+-X main.version=${VERSION}}" -o /out/sider main.go

FROM alpine:3.24
RUN addgroup -S -g 10001 sider \
 && adduser -S -D -H -h /data -u 10001 -G sider sider \
 && mkdir -p /data/tables /backups \
 && chown -R 10001:10001 /data /backups \
 && chmod 700 /data /data/tables /backups
COPY --from=build /out/sider /usr/local/bin/sider

# Numeric, so that Kubernetes can verify runAsNonRoot.
USER 10001:10001
WORKDIR /data
# A new named volume takes over the ownership set above. A bind-mounted
# directory must be writable by uid 10001. The same goes for /backups, which is
# only used if you mount it and set SIDER_BACKUP_DIR=/backups.
VOLUME /data
EXPOSE 4000 4001
STOPSIGNAL SIGTERM

# /ready fails while the engine cannot accept writes. With --tls-cert, or with
# the HTTP port moved or disabled, replace this check.
HEALTHCHECK --interval=10s --timeout=3s --start-period=30s --retries=3 \
  CMD ["wget", "-q", "-O", "/dev/null", "http://127.0.0.1:4001/ready"]

# Inside a container loopback is unreachable from outside, so this listens on
# every interface: set SIDER_AUTH_TOKEN. Arguments given to "docker run" are
# added, and win over these.
ENTRYPOINT ["/usr/local/bin/sider", "--port", "0.0.0.0:4000", "--http-port", "0.0.0.0:4001", "--data-dir", "/data/tables", "--wal-file", "/data/sider.wal"]
