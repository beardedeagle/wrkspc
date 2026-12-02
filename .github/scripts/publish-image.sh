#!/bin/sh
# Publish the wrkspc-hub container image to GHCR.
# Exit 0: published, 1: refused, 2: pipeline error.
# Args: VERSION (semver, optional leading 'v' stripped).
# Env:  GITHUB_TOKEN, GITHUB_ACTOR, GITHUB_REPOSITORY_OWNER (set by Actions).
set -eu

fail() {
    printf 'publish-image: %s\n' "$*" >&2
    exit 2
}

refuse() {
    printf 'publish-image: %s\n' "$*" >&2
    exit 1
}

[ "$#" -eq 1 ] || fail 'usage: publish-image.sh VERSION'
version="${1#v}"

# The image job runs independently of tarball publication, so it must
# enforce the same version policy as `release-publish` before touching
# the registry: stable X.Y.Z only (a prerelease like 0.1.0-rc.1 is
# refused — `latest` is never replaced by a non-release), and the tag
# must name the workspace's declared version (a tag naming one version
# must never wrap another's binaries). The shape whitelist requires
# digits between the dots — `1..3` and bare `.` runs are rejected, not
# just filtered by charset.
if ! printf '%s\n' "$version" | grep -Eq '^[0-9]+\.[0-9]+\.[0-9]+$'; then
    refuse "refusing non-stable version '$version' (want X.Y.Z, no prerelease)"
fi
declared=$(awk -F'"' '/^version = /{print $2; exit}' Cargo.toml)
if [ "$version" != "$declared" ]; then
    refuse "version '$version' does not match the workspace's declared version '$declared'"
fi

: "${GITHUB_TOKEN:?publish-image: GITHUB_TOKEN is unset}"
: "${GITHUB_ACTOR:?publish-image: GITHUB_ACTOR is unset}"
: "${GITHUB_REPOSITORY_OWNER:?publish-image: GITHUB_REPOSITORY_OWNER is unset}"

image="ghcr.io/${GITHUB_REPOSITORY_OWNER}/wrkspc-hub"
temporary=$(mktemp -d)
trap 'rm -rf "$temporary"' 0

mkdir -p "$temporary/amd64/data" "$temporary/arm64/data"
tar -xzf "dist/wrkspc-x86_64-unknown-linux-gnu.tar.gz" -C "$temporary/amd64"
tar -xzf "dist/wrkspc-aarch64-unknown-linux-gnu.tar.gz" -C "$temporary/arm64"
touch "$temporary/amd64/data/.keep" "$temporary/arm64/data/.keep"

printf '%s' "$GITHUB_TOKEN" | docker login ghcr.io -u "$GITHUB_ACTOR" --password-stdin >/dev/null

# Two single-platform pushes (plain manifests, no attestation layer),
# merged into one multi-arch manifest list below. The owner segment
# follows the repository, so an org transfer republishes under the new
# namespace on the next tagged build.
docker buildx build --platform linux/amd64 --provenance=false \
    -f deploy/Dockerfile.publish \
    -t "${image}:v${version}-amd64" --push "$temporary/amd64"
docker buildx build --platform linux/arm64 --provenance=false \
    -f deploy/Dockerfile.publish \
    -t "${image}:v${version}-arm64" --push "$temporary/arm64"
docker buildx imagetools create \
    -t "${image}:v${version}" -t "${image}:latest" \
    "${image}:v${version}-amd64" "${image}:v${version}-arm64"

# Keyless cosign signature over the manifest-list digest. The binary is
# sha256-pinned (v3.1.4, linux-amd64, from cosign_checksums.txt); the
# signature uses the ambient GitHub Actions OIDC identity.
cosign_sha256='424e2c97d0b45fd7a6b608a87f090f35633f4c23ece5f092d48bba11aaf4bbfa'
curl -fsSL -o "$temporary/cosign" \
    'https://github.com/sigstore/cosign/releases/download/v3.1.4/cosign-linux-amd64'
printf '%s  %s\n' "$cosign_sha256" "$temporary/cosign" | sha256sum -c -
chmod +x "$temporary/cosign"
digest="$(docker buildx imagetools inspect "${image}:v${version}" --format '{{.Manifest.Digest}}')"
"$temporary/cosign" sign --yes "${image}@${digest}"

# SBOM generation and attachment over the same keyless identity.
# Crate-level BOMs come from the workspace Cargo.lock (cargo-sbom) and
# attach to the manifest-list digest once. Image-level BOMs are scanned
# per platform child and attach to that child's digest: syft resolves a
# multi-arch index through the daemon to a single platform (the host),
# so an index-level scan would silently drop every other platform from
# the BOM. syft's default file selection only catalogs package-owned
# files, so SYFT_FILE_METADATA_SELECTION=all keeps the wrkspc binary
# itself in each BOM. The image-level pair rides the standard
# cyclonedx/spdxjson predicate types; the crate-level pair rides custom
# predicate types under the project namespace, passed to --type
# directly (cosign v3.x dropped --predicate-type). Both tools are
# sha256-pinned (syft: upstream per-release checksums file; cargo-sbom:
# recorded from a verified download, as sbom-rs publishes no checksums
# file).
syft_sha256='ad92bd3ec1b94a3df01d4d0aec199afa9c42b72e86da436ff5f837914d32706b'
csbom_sha256='860a50d3e009c72fefc12506869cc11ea34d240c65da65cda2c491ed2aaa34f3'
curl -fsSL -o "$temporary/syft.tar.gz" \
    'https://github.com/anchore/syft/releases/download/v1.57.2/syft_1.57.2_linux_amd64.tar.gz'
printf '%s  %s\n' "$syft_sha256" "$temporary/syft.tar.gz" | sha256sum -c -
tar -xzf "$temporary/syft.tar.gz" -C "$temporary" syft
curl -fsSL -o "$temporary/cargo-sbom" \
    'https://github.com/psastras/sbom-rs/releases/download/cargo-sbom-v0.10.0/cargo-sbom-x86_64-unknown-linux-gnu'
printf '%s  %s\n' "$csbom_sha256" "$temporary/cargo-sbom" | sha256sum -c -
chmod +x "$temporary/cargo-sbom"

"$temporary/cargo-sbom" --output-format cyclone_dx_json_1_6 > "$temporary/cargo.cyclonedx.json"
"$temporary/cargo-sbom" --output-format spdx_json_2_3 > "$temporary/cargo.spdx.json"
for child in $(docker buildx imagetools inspect "${image}:v${version}" \
    --format '{{range .Manifest.Manifests}}{{.Platform.OS}}/{{.Platform.Architecture}}@{{.Digest}}{{println}}{{end}}'); do
    platform="${child%@*}"
    child_digest="${child#*@}"
    docker pull --platform "$platform" "${image}@${child_digest}" >/dev/null
    SYFT_FILE_METADATA_SELECTION=all "$temporary/syft" "docker:${image}@${child_digest}" \
        -o "cyclonedx-json=$temporary/image-$platform.cyclonedx.json"
    SYFT_FILE_METADATA_SELECTION=all "$temporary/syft" "docker:${image}@${child_digest}" \
        -o "spdx-json=$temporary/image-$platform.spdx.json"
    "$temporary/cosign" attest --yes --type cyclonedx \
        --predicate "$temporary/image-$platform.cyclonedx.json" "${image}@${child_digest}"
    "$temporary/cosign" attest --yes --type spdxjson \
        --predicate "$temporary/image-$platform.spdx.json" "${image}@${child_digest}"
done

"$temporary/cosign" attest --yes --type 'https://wrkspc.dev/sbom/cargo-cyclonedx-1.6' \
    --predicate "$temporary/cargo.cyclonedx.json" "${image}@${digest}"
"$temporary/cosign" attest --yes --type 'https://wrkspc.dev/sbom/cargo-spdx-2.3' \
    --predicate "$temporary/cargo.spdx.json" "${image}@${digest}"
printf 'published %s:v%s (digest %s) with per-platform cyclonedx + spdxjson BOM attestations\n' "$image" "$version" "$digest"
