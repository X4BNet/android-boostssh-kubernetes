# Kubernetes engine build instructions

This repository owns the native Kubernetes/Helm engine source and its Android
release artifacts. BoostSSH packages these into Play Feature Delivery modules;
it does not download executable code from GitHub at runtime.

## Contract

- Keep one engine per Kubernetes minor in `versions.json`. The initial maintained
  compatibility matrix is 1.35–1.38, including the explicitly requested legacy 1.35 lane.
- Use the pinned Microsoft Go, gomobile and NDK in `toolchain.json`.
- Every Android engine uses `goexperiment.systemcrypto,goexperiment.opensslcrypto`
  and loads **only** `libcrypto_boostssh.so`. OpenSSL 3.5 belongs to the base app.
  Never package OpenSSL in an engine archive or enable FIPS as a side effect.
- Android API 26, arm64-v8a/x86_64 and 16 KiB ELF alignment are release gates.
- Preserve public gomobile package names and byte-identical generated Java/JNI
  interfaces across all minors. Changing that contract requires a protocol bump
  and a coordinated BoostSSH update.
- Do not mutate shared/system GOROOT or the Go module cache. Compatibility changes
  belong under `compat/` and are copied into task-owned `.work/` source trees.

## Adding or updating a Kubernetes version

1. Verify the upstream client-go patch and a compatible released Helm version.
   Add/update the descriptor in `versions.json`: minor, stable numeric profile ID,
   feature module, full client/Helm versions and any explicit compatibility option.
   Keep old profile IDs stable. Update the README support table.
2. Create `versions/1.N/go.mod` and `go.sum`, using module path
   `github.com/X4BNet/android-boostssh-kubernetes/engine`. Pin Kubernetes modules
   consistently to `v0.N.P` and pin `golang.org/x/mobile` to the toolchain version.
   Do not silently allow MVS to select a newer Kubernetes minor.
3. Run `python scripts/build.py prepare --minor 1.N --update-locks`. Review both
   lockfiles. A normal build rejects dependency-lock changes.
4. Put narrowly scoped compatibility additions in `compat/`, record their digest
   in artifact metadata, and test their actual behavior. Do not silently use a
   different client minor to work around a Helm interface mismatch.
5. On Linux, build `bash scripts/openssl-host.sh`, export its `lib` directory in
   `LD_LIBRARY_PATH`, set `GO_OPENSSL_VERSION_OVERRIDE=3`, then run
   `python scripts/build.py test --minor 1.N` and `python scripts/build.py build
   --minor 1.N`. Keep the host OpenSSL version test enabled.
6. If support-library exports change, rebuild support with `--support` using
   `supportMinor`. `scripts/catalog.py` must accept the complete matrix and
   identical JNI/runtime sources before publication.
7. The trusted main-branch workflow discovers the matrix automatically. Wait for
   every build and publication job. Never publish a partial successful subset.
8. In BoostSSH, run its release-import script against `latest`, review and commit
   the pinned immutable release/checksums and generated feature registrations.
   Build a new AAB and exercise Auto, pinned selection, installation failures,
   shared OpenSSL, and live Kubernetes/Helm operations on Android.

## Release handling

`scripts/publish.py` creates immutable `build-<commit>` snapshots and maintains
the rolling `latest` release, following the organization’s kernel-patches model.
Assets are uploaded before the rolling catalog is replaced. Only this project's
obsolete engine/support ZIPs are pruned from the rolling release. Immutable
snapshots are retained for checksum-pinned app builds. Publication rejects an
outdated source revision and any mismatch in an existing immutable snapshot.

Run `python -m unittest discover -s tests -v` for tooling checks. Before a large
build, check free space/inodes and put intermediates in this repository's ignored
`.work/`/`.cache/` directories. Do not run validation under Python optimization.
Never commit credentials, live kubeconfigs, local caches or native build outputs.
