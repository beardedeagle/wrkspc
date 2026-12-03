# Distribution

Every stable release (`vX.Y.Z` tag) produces:

- **Platform binaries** — `wrkspc-<platform>.tar.gz` for macOS (arm64
  and x86_64), Linux x86_64 (gnu and musl), and Linux arm64; Windows
  x86_64 and arm64 ship as `wrkspc-<platform>.zip`. Every archive holds
  the single `wrkspc` binary plus the project license.
- **`SHA256SUMS`** — one file covering every tarball in the release.
- **Sigstore attestations** — every tarball and the checksums file carry
  an attestation over their digest, issued to the release workflow's
  ambient OIDC identity. Keyless: no long-lived signing key exists
  anywhere.
- **A container image** — `ghcr.io/beardedeagle/wrkspc-hub:<version>`,
  signed keyless with cosign over the same ambient GitHub OIDC identity.
- **SBOMs** — every published image carries SBOM attestations under the
  same keyless identity: a CycloneDX and an SPDX document per platform
  child manifest (the distroless runtime packages plus the wrkspc
  binary, scanned with `SYFT_FILE_METADATA_SELECTION=all`) and
  crate-level CycloneDX and SPDX documents generated from `Cargo.lock`
  over the manifest-list digest (custom predicate types under
  `https://wrkspc.dev/sbom/…`).
- **Release SBOMs** — the crate-level CycloneDX and SPDX documents also
  ship as attested release assets alongside the tarballs, covering the
  Rust dependency inventory of the cut itself.

## Verifying a release

Verify each archive against its attestation before use (the commands are
identical for `.tar.gz` and `.zip`):

```console
# 1. The archive's digest is attested by the release workflow.
gh attestation verify wrkspc-<platform>.<ext> --repo beardedeagle/wrkspc

# 2. The checksums file is attested too; verify it, then check the archive.
gh attestation verify SHA256SUMS --repo beardedeagle/wrkspc
sha256sum -c --ignore-missing SHA256SUMS

# 3. The release SBOMs (crate-level CycloneDX and SPDX) are attested
# release assets alongside the tarballs.
gh attestation verify wrkspc-cargo.cyclonedx.json --repo beardedeagle/wrkspc
gh attestation verify wrkspc-cargo.spdx.json --repo beardedeagle/wrkspc
```

A successful verification prints the attestation, the workflow identity,
and the artifact digest. Do not use a tarball that fails either check.

To verify the container image instead:

```console
cosign verify ghcr.io/beardedeagle/wrkspc-hub:<version> \
  --certificate-identity-regexp 'https://github.com/beardedeagle/wrkspc/.github/workflows/.*' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

To verify and retrieve the attached SBOMs, set the keyless identity on
every call (keyless verification refuses without it). Image-level BOMs
attach to each platform child digest; the crate-level pair attaches to
the manifest-list digest:

```console
identity='--certificate-identity-regexp https://github.com/beardedeagle/wrkspc/.github/workflows/.* --certificate-oidc-issuer https://token.actions.githubusercontent.com'

# manifest-list digest: crate-level pair (custom predicate URIs go to --type)
cosign verify-attestation --type https://wrkspc.dev/sbom/cargo-cyclonedx-1.6 \
  $identity ghcr.io/beardedeagle/wrkspc-hub:<version>
cosign verify-attestation --type https://wrkspc.dev/sbom/cargo-spdx-2.3 \
  $identity ghcr.io/beardedeagle/wrkspc-hub:<version>

# each platform child digest: image-level pair
for child in $(docker buildx imagetools inspect ghcr.io/beardedeagle/wrkspc-hub:<version> \
    --format '{{range .Manifest.Manifests}}{{.Platform.OS}}/{{.Platform.Architecture}}@{{.Digest}}{{println}}{{end}}'); do
  cosign verify-attestation --type cyclonedx $identity ghcr.io/beardedeagle/wrkspc-hub@${child#*@}
  cosign verify-attestation --type spdxjson $identity ghcr.io/beardedeagle/wrkspc-hub@${child#*@}
done
# cosign download attestation retrieves the predicate JSON itself
```

`just sbom` regenerates the documents locally into `output/sbom/` (the
crate-level pair always; image-level documents when
`SBOM_IMAGE=<image-ref>` is set — note the daemon-backed scan catalogues
one platform, the publish path scans every child); the tools are
sha256-pinned like the house OSV scanner.

The operator can additionally sign tarballs locally with a private
minisign key (`just release-sign`); that key never enters GitHub and is
documented separately in the vault.
