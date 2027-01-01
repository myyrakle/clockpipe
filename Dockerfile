# 빌더는 빌드 머신 아키텍처에서 네이티브로 돌리고, 타깃 아키텍처로 크로스 컴파일한다.
# (QEMU 에뮬레이션에서는 ring/zstd-sys 등의 C 컴파일 중 cc1 이 segfault 로 죽는다)
FROM --platform=$BUILDPLATFORM tonistiigi/xx:1.6.1 AS xx

FROM --platform=$BUILDPLATFORM rust:1.89.0-alpine AS builder
COPY --from=xx / /
RUN apk add --no-cache clang lld musl-dev
ARG TARGETPLATFORM
RUN xx-apk add --no-cache musl-dev gcc
WORKDIR /app
COPY . /app
RUN xx-cargo build --locked --release && \
    xx-verify ./target/$(xx-cargo --print-target-triple)/release/clockpipe && \
    cp ./target/$(xx-cargo --print-target-triple)/release/clockpipe /clockpipe

FROM alpine:3.22.1 AS deployer
# RUN apk add --no-cache ca-certificates libssl3
RUN mkdir /app
WORKDIR /app
COPY --from=builder /clockpipe /app/clockpipe
# COPY clockpipe-config.json /app/config.json
ENTRYPOINT ["/app/clockpipe", "run", "--config-file", "/app/config.json"]
