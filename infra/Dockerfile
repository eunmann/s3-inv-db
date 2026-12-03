# Slim production image for s3-inv-db-server.
# Stage 1 builds a static binary; stage 2 runs it from a minimal alpine base
# with a non-root user.

# The builder runs on the build host's platform and cross-compiles, so a
# multi-arch build never compiles Go under emulation.
FROM --platform=$BUILDPLATFORM golang:1.27.4-alpine AS builder

WORKDIR /src

# The binary embeds the checked-in tailwind.css (kept current by
# `make css-check` in PR Validation; `make docker-build` and
# `make docker-prod` regenerate it on the host first), so no downloaded
# tool runs here.
COPY . .

ARG TARGETOS=linux TARGETARCH
# Version metadata for --version (internal/buildinfo). The build context
# has no .git, so unset values report as dev/unknown.
ARG VERSION COMMIT DATE
# A cache mount instead of a `go mod download` layer: in a workspace that
# command fetches the whole module graph, test-only modules included,
# while the build fetches only the modules its packages import.
RUN --mount=type=cache,target=/go/pkg/mod \
    BUILDINFO=github.com/eunmann/s3-inv-db/internal/buildinfo && \
    CGO_ENABLED=0 GOOS="$TARGETOS" GOARCH="$TARGETARCH" \
    go build -trimpath \
        -ldflags="-s -w -X $BUILDINFO.version=$VERSION -X $BUILDINFO.commit=$COMMIT -X $BUILDINFO.date=$DATE" \
        -o /out/ ./cmd/s3-inv-db-server ./cmd/s3-inv-db

FROM alpine:3.24

# The default --cache-dir must be writable by the non-root user, and a
# named volume mounted there inherits this ownership.
RUN apk add --no-cache ca-certificates wget tini && \
    adduser -D -u 1000 -h /home/app app && \
    install -d -o app -g app /var/cache/s3inv

# The CLI ships too, so the image can run build jobs that publish
# indexes for a server's index_source (--entrypoint s3-inv-db).
COPY --from=builder /out/s3-inv-db-server /out/s3-inv-db /usr/local/bin/
COPY LICENSE /usr/share/licenses/s3-inv-db/LICENSE

USER app
WORKDIR /home/app

EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
    CMD wget -q -O /dev/null http://localhost:8080/healthz || exit 1

ENTRYPOINT ["/sbin/tini", "--", "s3-inv-db-server"]
CMD ["--addr", ":8080"]
