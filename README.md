# BoostSSH Kubernetes engine builds

## License

The original BoostSSH engine code and build tooling in this repository are
licensed under the [GNU General Public License, version 3 or later](LICENSE)
(`GPL-3.0-or-later`). This also covers the original engine source at the
BoostSSH Android release pin `68eff8a3df7a2cea54870711f8eee4133fde110a`.
Third-party code, compatibility patches to upstream modules and dependencies
retain their respective licenses. See the notices included with each build.
This license covers the engine repository only.

## Android builds

Builds the native Kubernetes/Helm clients used by BoostSSH's on-demand Android
features. Engines use Microsoft Go's OpenSSL backend and the **single shared
OpenSSL 3.5 library in the base app**, `libcrypto_boostssh.so`. Engine archives
contain no OpenSSL implementation. FIPS is not enabled or required.

| Compatibility lane | Pinned client-go | Helm | Notes |
| --- | --- | --- | --- |
| Kubernetes 1.35 | v0.35.12 | v4.1.4 | Legacy streaming import/upgrader adapter |
| Kubernetes 1.36 | v0.36.8 | v4.2.4 | Released dependency pair |
| Kubernetes 1.37 | v0.37.4 | v4.3.3 | Released dependency pair; base support library |
| Kubernetes 1.38 | v0.38.0 | v4.3.3 | Explicit lazy-client DeleteWithResult compatibility addition |

The requested matrix includes 1.35 as a legacy compatibility lane. Upstream
currently maintains [the three newest Kubernetes minors](https://kubernetes.io/releases/).
This project builds **clients**, not Kubernetes control-plane distributions.

## Build and verify

Requires Python 3.12+, Node 24, JDK 21 and Android SDK with NDK
`30.0.16138531`. The builder downloads the checksum-pinned Microsoft Go
1.27.4-1 toolchain into a private cache and applies the checked Android loader
overlay. System GOROOT and the Go module cache are never patched.

```sh
python scripts/build.py build --minor 1.37
python scripts/build.py build --minor 1.37 --support
```

Each engine builds **arm64-v8a and x86_64**, minimum Android API 26, with 16 KiB
ELF load alignment. The verifier checks actual embedded Go dependency/backend
metadata, native imports against the API 26 stubs, the private loader filename,
and absence of embedded or packaged OpenSSL implementations.

On Linux, the host test lane loads a source/checksum-pinned OpenSSL 3.5.10:

```sh
bash scripts/openssl-host.sh
export LD_LIBRARY_PATH="$PWD/.cache/openssl-host/lib:${LD_LIBRARY_PATH:-}"
export GO_OPENSSL_VERSION_OVERRIDE=3
export GODEBUG=fips140=off
python scripts/build.py test --minor 1.37
python -m unittest discover -s tests -v
```

The host OpenSSL version test requires **3.5.10**. The Android runtime dependency
is ABI-compatible OpenSSL **3.5.x**, provided by BoostSSH, not by these archives.
Android runtime/cluster testing belongs in the consuming app and does not follow
merely from a successful host build.

## Artifacts and automatically managed releases

The main-branch workflow reads the matrix from `versions.json`. Every lane runs
host tests with OpenSSL 3.5, builds both Android ABIs and audits its archive.
Publication requires every lane and the base support library to succeed, and
requires byte-identical Java/JNI bindings across all engines. Failed or partial
matrices cannot replace the release catalog.

The workflow maintains a rolling [`latest` release](https://github.com/X4BNet/android-boostssh-kubernetes/releases/tag/latest).
It also creates immutable `build-<source-commit>` snapshots so app builds can pin
exact URLs and SHA-256 checksums. The rolling catalog references its immutable
snapshot; assets are staged before replacing that catalog. Only obsolete engine
and support ZIPs are pruned from `latest`; immutable builds remain available.

Each release contains:

- One `kubernetes-<client-version>-<revision>.zip` per configured minor, with
  native libraries, canonical gomobile Java sources, resolved module inventory,
  dependency licenses and explicit compatibility metadata.
- One `support-<revision>.zip` for base-only isolated parsing and private version
  discovery, using the same JNI runtime contract.
- `catalog.json` and `SHA256SUMS`, including protocol, source commit, versions,
  Android/OpenSSL contract, binding fingerprints and artifact/native hashes.

Publication happens on trusted main pushes, manual dispatch and the scheduled
rebuild. Versions are intentionally pinned; upstream updates are reviewed as
lockfile changes rather than selected implicitly during a release build.

## BoostSSH integration

BoostSSH imports `catalog.json` at development/build time, commits an immutable
release/checksum lock and packages each engine into its own on-demand feature.
Only the parser/probe support and shared OpenSSL stay in the base app. At runtime
the cached feature list supplies the cluster selector; Auto chooses the nearest
server minor and Google Play delivers only the selected feature. The app does
not download or load native engine code directly from GitHub at runtime.

New engine availability requires an updated app bundle, as required by
[Play Feature Delivery versioning](https://developer.android.com/guide/app-bundle/configure-base#manage_app_updates).
An engine-only app update can leave the rest of the application behavior unchanged.

See [AGENTS.md](AGENTS.md) for the required steps to add a version and preserve
the ABI, OpenSSL, release and application compatibility contracts.

## Source and notices

The engine was extracted from X4BNet/android-boostssh at commit
`e7da3a6d51db1fb4b820e45b3dde02c8f4abf1bc`; public module imports now refer to this
repository. Third-party module licenses and the Microsoft backend licenses are
included in each artifact. Compatibility additions carry their own source notices.
