FROM oven/bun:1.5.0@sha256:01967713f1169462f5d7a800801b3371a1061262bb44b9425a9049cee5d8eed8 AS frontend
WORKDIR /src
COPY htdocs-deps/package.json htdocs-deps/bun.lock htdocs-deps/bunfig.toml htdocs-deps/
RUN bun install --cwd htdocs-deps --frozen-lockfile
COPY htdocs-deps/ htdocs-deps/
COPY htdocs/ htdocs/
RUN bun run --cwd htdocs-deps build \
    && mkdir -p /out/htdocs \
    && cp -aL htdocs/. /out/htdocs/

FROM golang:1.27.5-trixie@sha256:9e90ede802d84ae4c908cea5ebd9751386bd5c925d94e51c45b38844341e4e50 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/owlcron-engine . \
    && CGO_ENABLED=0 go build -trimpath -o /out/owlcron-script ./cmd/owlcron-script \
    && cd bin/echo-plugin && CGO_ENABLED=0 go build -trimpath -o /out/echo-plugin .

FROM debian:trixie-slim@sha256:faa19aad47c2bab02ff384beff2e98af8a452d6a089015a639b502e123d48979
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates tzdata procps passwd \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 owlcron \
    && useradd --uid 10001 --gid 10001 --no-create-home --shell /usr/sbin/nologin owlcron \
    && mkdir -p /var/lib/owlcron /etc/owlcron /opt/owlcron/bin/echo-plugin \
    && chown 10001:10001 /var/lib/owlcron
WORKDIR /opt/owlcron
COPY --from=build /out/owlcron-engine ./owlcron-engine
COPY --from=build /out/owlcron-script ./owlcron-script
COPY --from=build /out/echo-plugin ./bin/echo-plugin/echo-plugin
COPY --from=frontend /out/htdocs/ ./htdocs/
COPY deploy/container-config.json /etc/owlcron/config.json
COPY LICENSE THIRD_PARTY_NOTICES.md /usr/share/licenses/owlcron/
COPY licenses/ /usr/share/licenses/owlcron/third-party/
USER 10001:10001
EXPOSE 3012
STOPSIGNAL SIGTERM
ENTRYPOINT ["/opt/owlcron/owlcron-engine", "--config", "/etc/owlcron/config.json"]
