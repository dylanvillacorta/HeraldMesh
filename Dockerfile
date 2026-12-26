# syntax=docker/dockerfile:1

FROM --platform=$BUILDPLATFORM node:24.24.0-alpine@sha256:deb5d6677935319519001805859a80efb24b45a7e9e291f574809f3b938eba6f AS panel
WORKDIR /src/web
COPY web/package.json web/package-lock.json web/.npmrc ./
RUN npm ci
COPY web/index.html web/svelte.config.js web/vite.config.js ./
COPY web/public ./public
COPY web/src ./src
RUN npm run build

FROM --platform=$BUILDPLATFORM golang:1.27.5-alpine@sha256:8a75a689dd0c842764e6df05ff6d8a06fd2c2824f3668352f747bef28e6b39fa AS builder
ARG TARGETOS
ARG TARGETARCH
ARG VERSION=dev
RUN apk add --no-cache ca-certificates
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY web/embed.go ./web/embed.go
COPY --from=panel /src/web/dist ./web/dist
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 GOOS="${TARGETOS}" GOARCH="${TARGETARCH}" \
    go build -trimpath -ldflags="-s -w -X main.version=${VERSION}" -o /out/heraldmesh ./cmd/heraldmesh \
    && mkdir -p /out/data /out/raiz/tmp \
    && chown 65532:65532 /out/data \
    && chmod 1777 /out/raiz/tmp

FROM scratch
ARG VERSION=dev
ARG CREATED=""
ARG REVISION=""
LABEL org.opencontainers.image.title="HeraldMesh" \
      org.opencontainers.image.description="Servicio de notificaciones multicanal con replicación entre nodos" \
      org.opencontainers.image.source="https://github.com/dylanvillacorta/heraldmesh" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.created="${CREATED}" \
      org.opencontainers.image.revision="${REVISION}"
COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=builder /out/heraldmesh /heraldmesh
COPY --from=builder --chown=65532:65532 /out/data /data
# S3: con /data en solo lectura, la base y su -wal se leen desde una copia temporal.
# Se copia la carpeta padre porque COPY no conserva el modo de la carpeta que se nombra.
COPY --from=builder /out/raiz/ /
USER 65532:65532
VOLUME ["/data"]
EXPOSE 8080 8081
HEALTHCHECK --interval=30s --timeout=5s --start-period=5s --retries=3 CMD ["/heraldmesh", "health", "-url", "http://127.0.0.1:8080/health"]
ENTRYPOINT ["/heraldmesh"]
CMD ["serve", "-admin", "0.0.0.0:8081", "-data", "/data"]
