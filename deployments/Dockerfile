FROM golang:1.26.12-alpine3.24 AS build

# Use buildx automatic platform args
ARG TARGETOS=linux
ARG TARGETARCH=amd64

WORKDIR /app
COPY go.mod go.sum ./

RUN go mod download
RUN go mod verify

# we only need app, cmd, and internal dir contents
# then test modifications won't affect the cached image
COPY app/ ./app/
COPY cmd/ ./cmd/
COPY internal/ ./internal/
COPY extensions/ ./extensions/
COPY deployments/tn-entrypoint.sh ./deployments/tn-entrypoint.sh

# The TN release, commit and commit time that kwild version, kwild --version, the
# startup log and user.version report. The image workflow passes them; a local
# build without them reports 0.0.0-dev.
ARG TN_VERSION=0.0.0-dev
ARG TN_COMMIT=unknown
ARG TN_BUILD_TIME=

# Use build cache mounts for faster rebuilds
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    pkg=github.com/trufnetwork/node/cmd/version && \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build \
    -ldflags "-X ${pkg}.TNVersion=${TN_VERSION} -X ${pkg}.TNCommit=${TN_COMMIT} -X ${pkg}.TNBuildTime=${TN_BUILD_TIME}" \
    -o /app/.build/kwild /app/cmd/kwild/main.go

# Pin to alpine3.21 to match the final runtime stage below: the floating
# `postgres:16-alpine` tag has moved to Alpine 3.24, which dropped the clang19/llvm19
# packages this stage installs (and built a pg_repack against a newer libc than the
# alpine:3.21 runtime). Keeping both stages on Alpine 3.21 restores the build and the ABI match.
FROM postgres:16-alpine3.21 AS pg_repack_builder

# build pg_repack against postgres 16 client libraries
RUN apk add --no-cache build-base clang19 gawk llvm19 curl zlib-dev readline-dev openssl-dev lz4-dev zstd-dev && \
    curl -fsSL -o /tmp/pg_repack.tar.gz https://codeload.github.com/reorg/pg_repack/tar.gz/refs/tags/ver_1.5.3 && \
    tar -xzf /tmp/pg_repack.tar.gz && rm /tmp/pg_repack.tar.gz && \
    cd pg_repack-ver_1.5.3 && \
    make USE_PGXS=1 PG_CONFIG=/usr/local/bin/pg_config && \
    make USE_PGXS=1 PG_CONFIG=/usr/local/bin/pg_config install && \
    PG_BINDIR="$(/usr/local/bin/pg_config --bindir)" && \
    install -Dm755 "$PG_BINDIR/pg_repack" /opt/pg_repack/bin/pg_repack && \
    cd .. && rm -rf pg_repack-ver_1.5.3

FROM alpine:3.21

ENV SETUP_CHAIN_ID=truflation-dev
ENV SETUP_DB_OWNER=
# Provide SETUP_DB_OWNER at runtime to override the derived owner; otherwise kwild derives one from the generated node key
ENV CONFIG_PATH=/root/.kwild

WORKDIR /app

# add postgres client tools and the pg_repack binary used by tn_vacuum
RUN apk add --no-cache postgresql16-client

# copy pg_repack CLI from build stage
COPY --from=pg_repack_builder /opt/pg_repack/bin/pg_repack /usr/local/bin/pg_repack

# move .build content to /app
COPY --from=build /app/.build/* /app/

# move the entrypoint script to /app
COPY --from=build /app/deployments/tn-entrypoint.sh /app/entrypoint.sh

# the script that sets up the Postgres roles kwild and tn_vacuum connect as. The composes run it with psql before kwild starts
COPY deployments/postgres-roles.sql /app/postgres-roles.sql

RUN chmod +x /app/entrypoint.sh

# create the configuration script; note that we are NOT running it here
RUN echo "#!/bin/sh" > /app/config.sh && \
    echo "set -xe" >> /app/config.sh && \
    echo "if [ ! -f $CONFIG_PATH/config.toml ]; then" >> /app/config.sh && \
    echo "    echo 'Configuration does not exist';" >> /app/config.sh && \
    echo "    echo 'Creating configuration';" >> /app/config.sh && \
    echo "    ./kwild setup init --chain-id \"\$SETUP_CHAIN_ID\" --db-owner \"\$SETUP_DB_OWNER\" -r '/root/.kwil-new';" >> /app/config.sh && \
    echo "    mkdir -p $CONFIG_PATH;" >> /app/config.sh && \
    echo "    cp /root/.kwil-new/* $CONFIG_PATH;" >> /app/config.sh && \
    echo "    rm -rf /root/.kwil-new;" >> /app/config.sh && \
    echo "    echo 'Configuration created';" >> /app/config.sh && \
    echo "else" >> /app/config.sh && \
    echo "    echo 'Configuration already exists';" >> /app/config.sh && \
    echo "fi" >> /app/config.sh

RUN chmod +x /app/config.sh

EXPOSE 50051 50151 8080 8484 26656 26657
ENTRYPOINT /app/entrypoint.sh
