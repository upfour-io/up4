#!/bin/sh
# Builds the release files of the up4 CLI into dist/<version>/:
#   up4_<version>_<os>_<arch>.tar.gz   binary, README.md, SECURITY.md, LICENSE
#   up4_<version>_<os>_<arch>.cdx.json CycloneDX SBOM of that binary
#   SHA256SUMS                         over the archives and the SBOMs
#   latest.json                        for https://upfour.io/cli/latest.json
# It builds and describes; it signs and publishes nothing. The remaining steps
# are in the release runbook of the up4 team (docs/ops/cli-release.md).
#
# Usage: scripts/release.sh v1.2.3
set -eu

version=${1:-}
case $version in
  v[0-9]*.[0-9]*.[0-9]*) ;;
  *) echo "usage: scripts/release.sh v1.2.3" >&2; exit 4 ;;
esac
command -v jq >/dev/null || { echo "release.sh needs jq" >&2; exit 1; }
# The support period has to name its end (month and year) in every release
# (Cyber Resilience Act Art. 13(19)). Pre-releases such as v0.0.1-test may
# still carry the placeholder.
case $version in
  *-*) ;;
  *) if grep -q '<support-end>' "$(dirname "$0")/../SECURITY.md"; then
       echo "SECURITY.md still says <support-end>: fill in the month and year five years after the first release." >&2
       exit 1
     fi ;;
esac
command -v go >/dev/null || { echo "release.sh needs go" >&2; exit 1; }

cd "$(dirname "$0")/.."
out=dist/$version
if [ -e "$out" ]; then
  echo "$out exists. Each version is built once; remove it yourself to rebuild." >&2
  exit 1
fi
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p "$out"

released=$(date -u +%Y-%m-%d)
timestamp=$(date -u +%Y-%m-%dT%H:%M:%SZ)

for target in darwin/amd64 darwin/arm64 linux/amd64 linux/arm64; do
  os=${target%/*}
  arch=${target#*/}
  name=up4_${version#v}_${os}_${arch}
  mkdir "$work/$name"
  CGO_ENABLED=0 GOOS=$os GOARCH=$arch go build -trimpath \
    -ldflags "-s -w -X main.version=$version" -o "$work/$name/up4" .
  cp README.md SECURITY.md LICENSE "$work/$name/"
  tar -C "$work/$name" -czf "$out/$name.tar.gz" up4 README.md SECURITY.md LICENSE

  serial=$(uuidgen | tr 'A-Z' 'a-z')
  go version -m -json "$work/$name/up4" | jq \
    --arg version "$version" --arg os "$os" --arg arch "$arch" \
    --arg serial "urn:uuid:$serial" --arg timestamp "$timestamp" '
    def purl($path; $v): "pkg:golang/\($path)@\($v)";
    (.Main.Path) as $main
    | (purl($main; $version) + "?goos=\($os)&goarch=\($arch)") as $mainRef
    | [ .Deps[]? | (.Replace // .) | {
          type: "library", "bom-ref": purl(.Path; .Version),
          name: .Path, version: .Version, purl: purl(.Path; .Version) } ]
      + [ { type: "library", "bom-ref": purl("stdlib"; .GoVersion),
            name: "stdlib", version: .GoVersion, purl: purl("stdlib"; .GoVersion) } ]
      as $components
    | {
        bomFormat: "CycloneDX", specVersion: "1.6", serialNumber: $serial, version: 1,
        metadata: {
          timestamp: $timestamp,
          tools: { components: [ { type: "application", name: "go version -m", version: .GoVersion } ] },
          component: { type: "application", "bom-ref": $mainRef, name: "up4",
                       version: $version, purl: $mainRef }
        },
        components: $components,
        dependencies: [ { ref: $mainRef, dependsOn: [ $components[]["bom-ref"] ] } ]
      }' > "$out/$name.cdx.json"
done

(cd "$out" && shasum -a 256 ./*.tar.gz ./*.cdx.json | sed 's# \./# #' > SHA256SUMS)
jq -n --arg version "$version" --arg released "$released" \
  '{version: $version, released: $released}' > "$out/latest.json"

echo "Built $out:"
ls -1 "$out"
