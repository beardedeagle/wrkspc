#!/bin/sh
# Install the sha256-pinned syft and cargo-sbom release binaries into
# the directory named by the single argument. Idempotent: an existing
# binary is kept only while its reported version matches the pin — a
# stale copy is replaced, never trusted. This is the single source for
# SBOM tool versions, pins, and URLs — both `just sbom` (local) and the
# image publish leg (CI) consume it.
#
# syft pins come from the upstream per-release checksums file
# (syft_<version>_checksums.txt). cargo-sbom ships no checksums file,
# so its pins are recorded from a one-time verified download of the
# release binaries — the same trust anchor as the release page itself.
#
# Usage: sbom-tools.sh <install-dir>
set -eu

syft_version='1.57.2'
cargo_sbom_version='0.10.0'
install_dir="${1:?usage: sbom-tools.sh <install-dir>}"

syft_platform=''
syft_checksum=''
csbom_platform=''
csbom_checksum=''
case "$(uname -s)" in
    Darwin)
        case "$(uname -m)" in
            arm64)
                syft_platform='darwin_arm64'
                syft_checksum='38afbcc03a9d9afac2d7572432fd2c435e051e03930582ea90f4710ffb515224'
                csbom_platform='aarch64-apple-darwin'
                csbom_checksum='59f0082e51ad9bf31e397412dfcebf189d4e6bfa38732c9c9da44fa18b7884b3'
                ;;
            *)
                syft_platform='darwin_amd64'
                syft_checksum='73c6100bc43fbcc1c99aed3428d859c6289c4076be7e296dde7e427324c15908'
                ;;
        esac
        ;;
    Linux)
        case "$(uname -m)" in
            x86_64)
                syft_platform='linux_amd64'
                syft_checksum='ad92bd3ec1b94a3df01d4d0aec199afa9c42b72e86da436ff5f837914d32706b'
                csbom_platform='x86_64-unknown-linux-gnu'
                csbom_checksum='860a50d3e009c72fefc12506869cc11ea34d240c65da65cda2c491ed2aaa34f3'
                ;;
            *) echo 'sbom-tools: unsupported Linux arch' >&2; exit 1 ;;
        esac
        ;;
    *) echo 'sbom-tools: unsupported platform' >&2; exit 1 ;;
esac

checksum_of() {
    if command -v sha256sum >/dev/null; then
        sha256sum "$1" | cut -d ' ' -f 1
    else
        shasum -a 256 "$1" | cut -d ' ' -f 1
    fi
}

temporary="$(mktemp -d)"
trap 'rm -rf "$temporary"' 0

if [ -x "$install_dir/syft" ] \
    && "$install_dir/syft" version 2>/dev/null | grep -qF "$syft_version"; then
    :
else
    rm -f "$install_dir/syft"
    curl --fail --silent --show-error --location --retry 3 \
        "https://github.com/anchore/syft/releases/download/v${syft_version}/syft_${syft_version}_${syft_platform}.tar.gz" \
        -o "$temporary/syft.tar.gz"
    actual="$(checksum_of "$temporary/syft.tar.gz")"
    [ "$actual" = "$syft_checksum" ] || { echo 'sbom-tools: syft checksum mismatch.' >&2; exit 1; }
    tar -xzf "$temporary/syft.tar.gz" -C "$temporary" syft
    mkdir -p "$install_dir"
    mv "$temporary/syft" "$install_dir/syft"
    chmod +x "$install_dir/syft"
fi
if [ -x "$install_dir/cargo-sbom" ] \
    && "$install_dir/cargo-sbom" --version 2>/dev/null | grep -qF "$cargo_sbom_version"; then
    :
else
    rm -f "$install_dir/cargo-sbom"
    [ -n "$csbom_platform" ] || {
        echo 'sbom-tools: cargo-sbom publishes no release binary for this macOS arch (use macOS arm64 or Linux x86_64)' >&2
        exit 1
    }
    curl --fail --silent --show-error --location --retry 3 \
        "https://github.com/psastras/sbom-rs/releases/download/cargo-sbom-v${cargo_sbom_version}/cargo-sbom-${csbom_platform}" \
        -o "$temporary/cargo-sbom"
    actual="$(checksum_of "$temporary/cargo-sbom")"
    [ "$actual" = "$csbom_checksum" ] || { echo 'sbom-tools: cargo-sbom checksum mismatch.' >&2; exit 1; }
    mkdir -p "$install_dir"
    mv "$temporary/cargo-sbom" "$install_dir/cargo-sbom"
    chmod +x "$install_dir/cargo-sbom"
fi
"$install_dir/syft" version >/dev/null
"$install_dir/cargo-sbom" --version
