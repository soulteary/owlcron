FROM oven/bun:1.5.0@sha256:01967713f1169462f5d7a800801b3371a1061262bb44b9425a9049cee5d8eed8 AS frontend
WORKDIR /src
COPY htdocs-deps/package.json htdocs-deps/bun.lock htdocs-deps/bunfig.toml htdocs-deps/
RUN bun install --cwd htdocs-deps --frozen-lockfile
COPY htdocs-deps/ htdocs-deps/
COPY htdocs/ htdocs/
RUN bun run --cwd htdocs-deps build \
    && mkdir -p /out/htdocs \
    && cp -aL htdocs/. /out/htdocs/

FROM golang:1.27.5-trixie@sha256:0927a69e8e51ee2a7c8a9eebd81faf0dc9b363f3192a7e84f8c9b41635565f3c AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/owlcron-engine . \
    && CGO_ENABLED=0 go build -trimpath -o /out/owlcron-script ./cmd/owlcron-script \
    && cd bin/echo-plugin && CGO_ENABLED=0 go build -trimpath -o /out/echo-plugin .

FROM debian:trixie-slim@sha256:8aa5a7bf5a1955bddbe7d74fcdd0b91ab30e74362a8b73af672b0481b35b44a0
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
