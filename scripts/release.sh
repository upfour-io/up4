#!/bin/sh
# Builds the release files of the upfour CLI into dist/<version>/:
#   up4_<system>_<machine>.tar.gz     binary, README.md, SECURITY.md, LICENSE
#   up4_<system>_<machine>.cdx.json   CycloneDX SBOM of that binary
#   SHA256SUMS                         over the archives and the SBOMs
#   latest.json                        for https://upfour.io/cli/latest.json
#   up4.rb                             Homebrew formula for upfour-io/homebrew-tap
# It builds, signs and notarizes the macOS binaries, and describes; it publishes
# nothing. The remaining steps are in the release runbook of the up4 team
# (docs/ops/cli-release.md).
#
# Signing reads no secret itself. The Developer ID Application certificate and
# its key stay in the keychain; UP4_CODESIGN_IDENTITY names it (SHA-1 or name)
# and may stay unset while the keychain holds exactly one. notarytool reads its
# credentials from the keychain profile UP4_NOTARY_PROFILE (default up4-notary,
# created with `xcrun notarytool store-credentials`). A release without them
# stops; a pre-release such as v0.0.1-test then stays unsigned.
#
# The file names carry no version and follow `uname -s` and `uname -m`, so one
# address serves the newest release for the machine that asks:
#   https://github.com/upfour-io/up4/releases/latest/download/up4_$(uname -s)_$(uname -m).tar.gz
#
# Usage: scripts/release.sh v1.2.3
set -eu

version=${1:-}
case $version in
  v[0-9]*.[0-9]*.[0-9]*) ;;
  *) echo "usage: scripts/release.sh v1.2.3" >&2; exit 4 ;;
esac
command -v jq >/dev/null || { echo "release.sh needs jq" >&2; exit 1; }
# From 11 December 2027 the Cyber Resilience Act applies to new versions:
# every release then names the end of its support period, at least month and
# year (Art. 13(8) and (19)), as "Security fixes until <Month YYYY>." in
# SECURITY.md. Before that date no fixed period is promised (decision D2,
# 2026-11-24). Pre-releases such as v0.0.1-test are exempt.
case $version in
  *-*) ;;
  *) if [ "$(date -u +%Y%m%d)" -ge 20271211 ] &&
        ! grep -Eq 'Security fixes until [A-Z][a-z]+ [0-9]{4}\.' "$(dirname "$0")/../SECURITY.md"; then
       echo "From 11 December 2027 SECURITY.md has to name the end of the support period: add \"Security fixes until <Month YYYY>.\" (docs/ops/cli-release.md)." >&2
       exit 1
     fi ;;
esac
command -v go >/dev/null || { echo "release.sh needs go" >&2; exit 1; }

identity=${UP4_CODESIGN_IDENTITY:-}
profile=${UP4_NOTARY_PROFILE:-up4-notary}
if [ -z "$identity" ] && command -v security >/dev/null; then
  identity=$(security find-identity -v -p codesigning |
    awk '/"Developer ID Application: / { print $2 }' | sort -u)
  case $(printf '%s' "$identity" | awk 'NF { n++ } END { print n + 0 }') in
    0|1) ;;
    *) echo "The keychain holds more than one Developer ID Application identity; choose one with UP4_CODESIGN_IDENTITY (security find-identity -v -p codesigning)." >&2
       exit 1 ;;
  esac
fi
if [ -z "$identity" ]; then
  case $version in
    *-*) echo "No Developer ID Application identity: the macOS binaries of this pre-release stay unsigned." >&2 ;;
    *) echo "A release signs and notarizes its macOS binaries, and no Developer ID Application identity was found (docs/ops/cli-release.md, step 3)." >&2
       exit 1 ;;
  esac
fi

cd "$(dirname "$0")/.."
out=dist/$version
if [ -e "$out" ]; then
  echo "$out exists. Each version is built once; remove it yourself to rebuild." >&2
  exit 1
fi
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

released=$(date -u +%Y-%m-%d)
timestamp=$(date -u +%Y-%m-%dT%H:%M:%SZ)
targets="darwin/amd64 darwin/arm64 linux/amd64 linux/arm64"
asset_name() {
  case $1 in
    darwin/amd64) echo up4_Darwin_x86_64 ;;
    darwin/arm64) echo up4_Darwin_arm64 ;;
    linux/amd64) echo up4_Linux_x86_64 ;;
    linux/arm64) echo up4_Linux_aarch64 ;;
  esac
}
# The archives are unpacked with sudo into a system directory. Without the
# owner, tar run as root would give the files to the user ID that built the
# release. macOS adds extended attributes that GNU tar warns about on Linux.
if tar --version 2>/dev/null | grep -q bsdtar; then
  tar_opts="--uid 0 --gid 0 --uname root --gname root --no-xattrs --no-mac-metadata"
else
  tar_opts="--owner=0 --group=0 --numeric-owner"
fi

for target in $targets; do
  os=${target%/*}
  arch=${target#*/}
  name=$(asset_name "$target")
  mkdir "$work/$name"
  CGO_ENABLED=0 GOOS=$os GOARCH=$arch go build -trimpath \
    -ldflags "-s -w -X main.version=$version" -o "$work/$name/up4" .
  cp README.md SECURITY.md LICENSE "$work/$name/"
done

# Signing changes the binaries, so it comes before the archives and their sums.
# Hardened runtime and a secure timestamp are what notarization requires. A
# binary outside an app bundle cannot carry a stapled ticket: Gatekeeper looks
# the notarization up online the first time a downloaded copy runs.
if [ -n "$identity" ]; then
  mkdir "$work/notarize"
  for arch in amd64 arm64; do
    bin=$work/$(asset_name "darwin/$arch")/up4
    codesign --force --sign "$identity" --identifier io.upfour.up4 \
      --options runtime --timestamp "$bin"
    codesign --verify --strict --verbose=2 "$bin"
    mkdir "$work/notarize/$arch"
    cp "$bin" "$work/notarize/$arch/up4"
  done
  ditto -c -k --keepParent "$work/notarize" "$work/notarize.zip"
  echo "Notarizing the macOS binaries with the keychain profile $profile; this usually takes a few minutes." >&2
  xcrun notarytool submit "$work/notarize.zip" --keychain-profile "$profile" \
    --wait --timeout 1h --output-format json > "$work/notary.json" || true
  status=$(jq -r '.status // empty' "$work/notary.json" 2>/dev/null || true)
  if [ "$status" != Accepted ]; then
    echo "Notarization did not succeed (status: ${status:-none}); nothing was written to $out." >&2
    cat "$work/notary.json" >&2
    id=$(jq -r '.id // empty' "$work/notary.json" 2>/dev/null || true)
    if [ -n "$id" ]; then
      xcrun notarytool log "$id" --keychain-profile "$profile" >&2 || true
    fi
    exit 1
  fi
  # Gatekeeper's verdict for a file that is not an app: the install context.
  # spctl prints "accepted" and "source=…" on separate lines. Apple may need a
  # moment before Gatekeeper finds the new ticket.
  for arch in amd64 arm64; do
    bin=$work/$(asset_name "darwin/$arch")/up4
    tries=0
    until verdict=$(spctl --assess --type install -vv "$bin" 2>&1) &&
          printf '%s\n' "$verdict" | grep -q 'source=Notarized Developer ID$'; do
      tries=$((tries + 1))
      if [ "$tries" -ge 12 ]; then
        printf '%s\n' "$verdict" >&2
        echo "Gatekeeper does not accept the notarized darwin/$arch binary; nothing was written to $out." >&2
        exit 1
      fi
      sleep 10
    done
  done
  echo "Signed and notarized: darwin/amd64, darwin/arm64." >&2
fi

mkdir -p "$out"
for target in $targets; do
  os=${target%/*}
  arch=${target#*/}
  name=$(asset_name "$target")
  # shellcheck disable=SC2086
  tar -C "$work/$name" $tar_opts -czf "$out/$name.tar.gz" up4 README.md SECURITY.md LICENSE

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

# The formula points at the archives of the GitHub release (runbook step 4).
# UP4_RELEASE_BASE_URL replaces that address, for a test with file:// URLs.
base=${UP4_RELEASE_BASE_URL:-https://github.com/upfour-io/up4/releases/download/$version}
sum() { awk -v f="$(asset_name "$1").tar.gz" '$2 == f { print $1 }' "$out/SHA256SUMS"; }
asset() {
  printf '      url "%s/%s.tar.gz"\n      sha256 "%s"\n' "$base" "$(asset_name "$1")" "$(sum "$1")"
}
{
  cat <<RUBY
# Generated by cli/scripts/release.sh for $version. DO NOT EDIT DIRECTLY:
# build the release again and copy this file to upfour-io/homebrew-tap.
class Up4 < Formula
  desc "Command-line client for the upfour uptime monitor"
  homepage "https://upfour.io/cli"
  version "${version#v}"
  license "Apache-2.0"

  on_macos do
    on_arm do
$(asset darwin/arm64)
    end
    on_intel do
$(asset darwin/amd64)
    end
  end

  on_linux do
    on_arm do
$(asset linux/arm64)
    end
    on_intel do
$(asset linux/amd64)
    end
  end

  def install
    bin.install "up4"
  end

  test do
    assert_match version.to_s, shell_output("#{bin}/up4 version")
  end
end
RUBY
} > "$out/up4.rb"

echo "Built $out:"
ls -1 "$out"
