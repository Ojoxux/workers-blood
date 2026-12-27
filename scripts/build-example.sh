#!/bin/sh
# Builds one example's wasm module: scripts/build-example.sh hello
set -e
export PATH="$HOME/.blood/bin:$PATH"
export BLOOD_WASM_LD="$PWD/scripts/wasm-ld"
blood build "$1.main" --cdylib --target wasm32-unknown-unknown -o "examples/$1/worker.wasm"
