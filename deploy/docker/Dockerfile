# NOTE: no `# syntax=` line on purpose. Nothing here needs a frontend image, and
# asking for one makes the build depend on pulling docker/dockerfile from Docker
# Hub before it can even start — a restricted network fails at step zero with an
# error about the frontend rather than about moonflux (measured: "failed to
# resolve source metadata for docker.io/docker/dockerfile:1: EOF" on a machine
# that could still build from a locally present base image).
#
# moonflux, in a container: the platform plus the SDF example catalog.
#
# WHY THE IMAGE PRESERVES THE REPO LAYOUT
#
# The catalog's specs reference operator wasm modules by REPO-RELATIVE path
# (_build/wasm/debug/build/apps/operator-*/…​.wasm, 77 references across
# examples/sdf). Rewriting those paths to suit an image would put the image in
# charge of the catalog, so the image keeps the layout instead: /opt/moonflux is
# the repository root, and a case runs from there with the same spec files a
# gate would use. That is also why the runtime stage copies the DEBUG wasm
# modules: they are the paths the catalog names.
#
# Two facts this Dockerfile inherits rather than re-decides:
#   * the MoonBit toolchain comes from the dated community image
#     ghcr.io/gaato/moonbit:nightly-20261218-bookworm (the upstream CDN refuses
#     versioned binaries and its installer only follows "latest"; this image is
#     the same 0.1.20261218 generation the host/CI installs). Only /opt/moon is
#     taken from it — the rest of the builder stays debian:bookworm-slim, so
#     the wasmtime/C toolchain layers are the ones measured here;
#   * the operator host dlopens libwasmtime (no link-time dependency), so the
#     runtime image carries the shared library and names it in
#     MOONFLUX_WASMTIME_LIB, the same variable CI sets.

# ---- toolchain -----------------------------------------------------------
# Pinned by date. Override with --build-arg MOONBIT_IMAGE=... if the date needs
# to move; the moon version printed in the builder makes the choice visible.
ARG MOONBIT_IMAGE=ghcr.io/gaato/moonbit:nightly-20261218-bookworm
FROM ${MOONBIT_IMAGE} AS moonbit

# ---- builder -------------------------------------------------------------
FROM debian:bookworm-slim AS builder
ARG WASMTIME_VERSION=48.0.2
# A C toolchain is not optional, and it must be CLANG:
#
#   * scripts/build-operators.sh's third step runs the operator behavior tests on
#     the native target, which needs a C compiler at all (the first CI run of
#     this image failed there: "no system C compiler found; tried cc, gcc,
#     clang");
#   * constructing the CLI then needs clang BY NAME — the wasmtime adapter is a
#     native-stub package, and MoonBit resolves `clang` for it (`failed to
#     resolve native compiler executable 'clang'` with gcc present). binutils
#     comes along for the linker, libc6-dev for the headers.
#
# Both messages were read off a build, not guessed; the second one only appeared
# after the first was fixed.
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      ca-certificates curl xz-utils python3 git clang binutils libc6-dev \
 && rm -rf /var/lib/apt/lists/*

# The wasmtime C API, at the version and prefix CI uses (/usr/local/include is
# what adapters/wasmtime-native/moon.pkg names in its stub-cc-flags).
ARG TARGETARCH
RUN set -eux; \
    ARCH="${TARGETARCH:-$(uname -m)}"; \
    case "$ARCH" in \
      amd64|x86_64) WARCH=x86_64 ;; \
      arm64|aarch64) WARCH=aarch64 ;; \
      *) echo "no wasmtime C API mapping for architecture $ARCH" >&2; exit 1 ;; \
    esac; \
    W="wasmtime-v${WASMTIME_VERSION}-${WARCH}-linux-c-api"; \
    curl -sSfL -o /tmp/wasmtime.tar.xz \
      "https://github.com/bytecodealliance/wasmtime/releases/download/v${WASMTIME_VERSION}/${W}.tar.xz"; \
    tar -xJf /tmp/wasmtime.tar.xz -C /tmp; \
    mkdir -p /usr/local/include /usr/local/lib; \
    cp -R "/tmp/${W}/include/." /usr/local/include/; \
    cp -R "/tmp/${W}/lib/." /usr/local/lib/; \
    rm -rf /tmp/wasmtime.tar.xz "/tmp/${W}"; \
    test -f /usr/local/include/wasmtime.h; \
    test -f /usr/local/lib/libwasmtime.so; \
    ldconfig

COPY --from=moonbit /opt/moon /opt/moon
ENV PATH="/opt/moon/bin:${PATH}"
RUN moon version --all

WORKDIR /src
# the registry index first, so a source change does not re-fetch the world
COPY moon.mod ./
COPY .mooncakes ./.mooncakes
RUN moon update
COPY . .

# the operator modules (wasm), the CLI (release), and the page's kernel (js)
RUN scripts/build-operators.sh \
 && moon build --target native --release \
 && moon build --target js --release apps/editor-kernel

# ---- runtime -------------------------------------------------------------
FROM debian:bookworm-slim AS runtime
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      ca-certificates curl python3 \
 && rm -rf /var/lib/apt/lists/*
# the shared library the operator host dlopens at runtime
COPY --from=builder /usr/local/lib/libwasmtime.so* /usr/local/lib/
RUN ldconfig

WORKDIR /opt/moonflux
COPY --from=builder /src/_build/native/release/build/apps/moonflux/moonflux.exe /usr/local/bin/moonflux
COPY --from=builder /src/_build/wasm/debug/build/apps/ /opt/moonflux/_build/wasm/debug/build/apps/
COPY --from=builder /src/examples/ /opt/moonflux/examples/
# The one-command way to run a catalog case on moonflux, inside this image:
#   docker run --rm --entrypoint moonflux-example <tag> --list
#   docker run --rm --entrypoint moonflux-example <tag> all
# It is a thin loop over `pipeline run --spec` + a byte comparison with each case's
# expected.txt - the same statement the p42 and p29 gates make, without requiring a
# host script to drive it.
COPY deploy/docker/example-runner.sh /usr/local/bin/moonflux-example
# 0755, not `chmod +x`: `+x` only ADDS execute bits, so a source file that lacks
# read for group/other stays unreadable - and a shebang script must be READ to be
# interpreted, which showed up as "Permission denied" for the non-root user the
# runtime stage switches to. Measured, not guessed.
RUN chmod 0755 /usr/local/bin/moonflux-example
COPY --from=builder /src/web/editor/index.html /opt/moonflux/web/editor/index.html
COPY --from=builder /src/_build/js/release/build/apps/editor-kernel/editor-kernel.js /opt/moonflux/web/editor/editor-kernel.js

ENV MOONFLUX_WASMTIME_LIB=/usr/local/lib/libwasmtime.so
ENV MOONFLUX_EXE=/usr/local/bin/moonflux

# a non-root user, and one volume for every data dir the platform keeps
RUN useradd --create-home --uid 10001 moonflux \
 && mkdir -p /data \
 && chown -R moonflux:moonflux /opt/moonflux /data
USER moonflux
VOLUME ["/data"]
EXPOSE 19801 19802 8080

# /healthz is the readiness answer (P35): it reads real state (metadata, the
# applied task set) and a standby control plane answers 503, which is exactly
# what an orchestrator needs to see.
HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=5 \
  CMD curl -fsS http://127.0.0.1:19802/healthz || exit 1

ENTRYPOINT ["/usr/local/bin/moonflux"]
CMD ["serve", "--data-dir", "/data", "--listen", "0.0.0.0:19801", \
     "--metrics-listen", "0.0.0.0:19802"]
