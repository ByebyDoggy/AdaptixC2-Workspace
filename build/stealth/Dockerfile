# AdaptixC2 stealth builder: Go plugins (Linux-only -buildmode=plugin), Windows beacons
# (mingw g++ / Kharon clang+nasm), local tor for end-to-end tests, node for Hardhat tests.
FROM golang:1.25.4-bookworm

# APT_MIRROR: set to a nearby mirror (e.g. mirrors.tencent.com) for builds in mainland China
ARG APT_MIRROR=deb.debian.org
RUN sed -i "s|deb.debian.org|${APT_MIRROR}|g" /etc/apt/sources.list.d/debian.sources \n    && apt-get update && apt-get install -y --no-install-recommends \
      mingw-w64 nasm clang llvm binutils tor python3 python3-pip make git ca-certificates openssl nodejs npm \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /w
