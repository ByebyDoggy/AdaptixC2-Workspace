# AdaptixC2 stealth builder: Go plugins (Linux-only -buildmode=plugin), Windows beacons
# (mingw g++ / Kharon clang+nasm), local tor for end-to-end tests, node for Hardhat tests.
FROM golang:1.25.4-bookworm

RUN apt-get update && apt-get install -y --no-install-recommends \
      mingw-w64 nasm clang llvm binutils tor python3 python3-pip make git ca-certificates openssl nodejs npm \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /w
