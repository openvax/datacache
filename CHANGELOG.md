# Changelog

## 2.1.3

- Show the command index when you run `datacache` without arguments. Errors for unknown options now name the offending flag (#197).

## 2.1.2

- Honor explicit validators and expiration on fixed-path registry hits. Refresh receipts when a download replaces the file (#192, #194).
- Report only regular files as cached and omit other versions' receipts from default-file status (#193, #195).

## 2.1.1

- Resolve relative `file:` URLs against the working directory before checking or installing materializations, bundles, and archives. Identically named files in different directories now have distinct cache identities (#189, #190).

## 2.1.0

- Use OS copy-on-write reflink cloning (macOS APFS `fclonefileat` and Linux `FICLONE` via `datacache.filesystem.clone_file`) when staging local `path` and `file://` inputs in `materialize()`, verifying SHA-256 and byte size on the cloned private file and falling back transparently to streaming byte-copy across filesystems or unsupported volumes (#187).

## 2.0.0

### Breaking changes
- Remove the SQLite database builder modules (`database`, `database_table`,
  `database_helpers`, `database_types`) and top-level exports
  `db_from_dataframes_with_absolute_path` and `connect_if_correct_version`
  (#26). The sole library consumer (`pyensembl>=2.46.0`) now owns its SQLite
  builder directly while preserving the existing `_datacache_metadata` table
  format for on-disk caches.
- Drop `pandas` from base runtime dependencies; move `pandas>=3,<4` into the
  optional `html` extra (`pip install "datacache[html]"`) used only by
  HTML-table-to-CSV conversion, raising an actionable `ImportError` if
  unavailable.
- Remove the deprecated `use_wget_if_available` parameter from `fetch_file`
  and `Cache.fetch`, the dead `download.pd` lazy attribute, the empty
  `progress` optional extra, and unused `cli._use_color`.

### Design & documentation
- Close shared-storage reference-counting assessment (#95) with the December
  2026 ecosystem audit in `notes/design/shared-storage.md`, confirming that
  consumers retain their own reference policy.

## 1.42.4

- Protect replacement files when deleting an older URL (#181). Reject
  transformations that overwrite their input and validate legacy sources
  before reuse (#182, #183).

## 1.42.3

- Report both observed byte size and SHA-256 digest in `FileValidationError` on
  size or hash mismatches so truncated or error-page responses are immediately
  diagnosable.
- Detect and retry premature HTTP EOFs shorter than the declared
  `Content-Length` (`TruncatedResponse`), discarding partial staged bytes before
  each retry.
- Redact query strings and credentials in `download_and_decompress_if_necessary`
  info logs, and export `redact_url` and `redact_urls_in_text` from `datacache`.

## 1.42.2

- Protect unrelated files at provenance paths during downloads, cache deletion
  and permission changes. Reject collisions before replacing cached data and
  never overwrite a file that appears while publishing a record (#179).

## 1.42.1

- Synchronize `AGENTS.md` and `CLAUDE.md` (`@AGENTS.md` pointer) with OpenVax ecosystem standards (Python 3.11+, NumPy 2+, Pandas 3+, `datacache`/`mhcgnomes` reuse, pre-LLM code/testing conventions, living Technical Report and preprint snapshot policy).

## 1.42.0

- Promote `Database` schema-building operations (`create_table`, `fill_table`, `create_index`, `create_indices`, `write_version`) and `database_helpers.create_cached_db` to documented public methods/functions, and remove the redundant `Database._commit` wrapper.
- Eliminate all private `_*` modules in `datacache/`: promote `_filesystem.py`, `_staging.py`, `_streaming.py`, and `_decompress.py` to public submodules (`filesystem`, `staging`, `streaming`, `decompress`), fold `_header_session.py` into `streaming.header_session` and `_source_identity.py` into `bundle_store`, and promote `filesystem.rename_noreplace` and `resume.state_directory`.
- Remove the `_facade()` runtime indirection and private `as _...` re-export aliases (`_download_and_decompress_if_necessary`, `_stream_to_file`, `_download_to_temp_file`, `_publish_staged_file`, `_choose_zip_member`, `_copy_with_progress`, `_with_retries`) from `datacache.download`.
- Strengthen the AST guard in `tests/test_public_api.py` to forbid private `_*.py` modules, cross-module private imports, and `as _...` private re-aliases.

## 1.41.1

- Reserve all requested table names (and `_datacache_metadata`) before generating SQLite index names in `Database.create` so index allocation is independent of table insertion order and never collides with a table yet to be created (#168).
- Require an actual recorded integer row in `_datacache_metadata` for `Database.has_version()` and `Database.version()`, so an empty metadata table never matches version `0` and fractional/non-integer/multi-row stored versions raise `ValueError` (#169).
- Materialize iterable specifications in `require_iterable_of`, `DatabaseTable`, `Database.create`, `Database._create_table`, `Database._create_index`, and `Database._create_indices` so one-shot iterators for `indices`, `column_types`, `nullable`, or `tables` are never consumed by validation before DDL execution (#170).

## 1.41.0

- Support optional HTTP request headers on `fetch_bytes`, including a custom User-Agent, and caller-selected HTTP retry status codes.

## 1.38.0

- Add shared stdlib-only `datacache.cli_help` module (`HelpArgumentParser`,
  `HelpFormatter`, `color_enabled`, `style_help`, `style_table_header`,
  `classify_status`, `style_status`, `enable_argcomplete`, and ANSI/status
  constants) so OpenVax CLIs can reuse one canonical subtle cyan help and
  tab-completion implementation instead of copy-pasting per-repo modules.
- Adopt `datacache.cli_help` and `--cache-root` (retaining `--root` as an
  alias) in `datacache.cli`, add `mhctools` and `mhcgnomes` to
  `datacache dirs`, declare `argcomplete>=3,<4` in `requirements.txt`, and
  switch `pyproject.toml` to PEP 639 SPDX `license = "Apache-2.0"`.

## 1.37.0

- Add opt-in `portable_names=True` parameter on `install_archive`,
  `inspect_archive`, and `bundle_store` path/tree validators
  (`validate_relative_name`, `list_tree`, `check_tree`) so historical POSIX
  tarballs containing POSIX-safe characters forbidden on Windows (such as `*`
  and `:` in MHC allele filenames) can be installed and inspected on POSIX
  with `portable_names=False` while keeping all path-traversal, symlink,
  control-character, case-collision, and `.datacache-*` guards unconditional
  and continuing to reject Windows-illegal names on Windows (#157).

## 1.36.0

- Add typed `InsufficientSpaceError(OSError)` carrying `path`, `needed_bytes`,
  `free_bytes`, and `errno.ENOSPC`, and convert `ENOSPC` errors during
  download, staging, decompression, publication, resume, archive/bundle
  installation, and materialization while removing temporary staging files (or
  retaining only a private resumable partial when `resume` is enabled) so a
  disk-full failure never leaves a partial file at the final destination (#136).
- Add strictly read-only `FetchPlan` and `plan_fetch(...)` (plus
  `Cache.plan_fetch(...)`) reporting planned `action` (`"reuse"`, `"download"`,
  or `"replace"`), `expected_size` (with opt-in `probe_remote_size=True` HTTP
  `HEAD` probing), `partial_bytes`, `needed_bytes`, `free_bytes` on the
  nearest existing parent directory, `sufficient`, and `FileInspection` (#135).

## 1.35.0

- Promote cross-module internal helpers (including `integrity.validate_expectations`,
  `integrity.validate_file_stat`, `common.source_suffix`, `common.platform_cache_dir`,
  `download.open_staging_file`, `download.remove_staging_file`, `download.publish_file`,
  `download.run_validator`, `download.download_transform`, `download.http_chunks`,
  `download.check_cached_file`, `resume.strong_etag`, `resume.valid_validator`, and
  `_filesystem.unique_json_keys`) to documented public module functions with NumPy
  docstrings, and add an AST test preventing cross-module private imports (#146).
- Generate `docs/api.md` from NumPy docstrings with `mkdocstrings[python]`, removing
  the hand-copied signature list and hardcoded release version, and move the runnable
  API walkthrough examples to `docs/reference/examples.md` (#145).

## 1.34.1

- Fix `datacache dirs` legacy detection for MHCflurry v4 caches by supporting
  versioned `data:<app>:<version>` specs (`data:mhcflurry:4` via
  `platformdirs.user_data_dir("mhcflurry", version="4")`) (#154).
- Sync `oncoref` environment variables (`ONCOREF_CACHE_DIR`,
  `CANCERDATA_DATA_DIR`) and legacy cache roots in `datacache dirs` with
  `pirl-unc/oncoref#759` (#154).

## 1.34.0

- Add shared OpenVax cache resolution (`resolve_cache_dir`, `CacheLocation`,
  `SHARED_CACHE_ENV_KEY = "OPENVAX_DATA_CACHE"`, `format_bytes`) so packages
  can resolve package-specific env vars, `OPENVAX_DATA_CACHE/<package>`, shared
  platform caches, and legacy locations without mutating disk or forcing
  re-downloads of existing caches.
- Add global offline mode (`OfflineError`, `OFFLINE_ENV_KEYS`, `is_offline`,
  `offline_source`, `require_online`) and `offline=` keyword support on
  `fetch_file`, `fetch_bytes`, `Cache.fetch`, `install_zip_member`, and
  `download_options`. Cache hits, `file://` URLs, and `return_stale_on_error`
  fallbacks continue to work offline while remote transfers raise `OfflineError`
  before creating directories or retrying.
- Add shared stderr progress policy (`NO_PROGRESS_ENV_KEYS`,
  `should_show_progress`), honor `DATACACHE_NO_PROGRESS` /
  `OPENVAX_NO_PROGRESS`, and support `show_progress="auto"` on downloads.
- Ship a fast, read-only-by-default `datacache` CLI (`datacache dirs`,
  `datacache path`, `datacache scan`, `datacache prune`) with `--json`,
  `NO_COLOR`, optional `argcomplete`, and dry-run-by-default pruning.

## 1.33.0

- Require `pandas>=3,<4`, replacing the historical pandas minimum. Test current
  pandas 3.x across Python 3.11–3.14 and pandas 3.0.0 on Python 3.11. Remove
  obsolete scalar and row-iteration compatibility workarounds while preserving
  existing SQLite caches and lossless DataFrame conversion (#131).

## 1.32.0

- Strip unused public APIs verified to have zero callers across OpenVax/PIRL
  repositories (`VersionedArchiveRegistry`, `list_bundles`, `prune_bundles`,
  `file_exists`, `resolve_path`, `make_file_readable`, `fetch_csv_dataframe`,
  `fetch_csv_db`, `db_from_dataframe`, `db_from_dataframes`,
  `Cache.db_from_dataframe`, `recover_cached_database`, `restore_database`) and
  remove the ctypes `sqlite_recovery` module.
- Consolidate internal SHA-256 streaming (`sha256_stream`), file locking
  (`filelock.FileLock`), and JSON reading (`read_json`), and re-enable ruff
  `F821`.

## 1.31.0

- `fetch_and_transform` accepts a keyword-only `decompress` argument that says
  whether the transformer receives the decompressed contents of a `.gz`/`.zip`
  source or the downloaded bytes. Until now this depended on the cache
  location: a nonempty `subdir` turned decompression on, while `cache_root` or
  neither left it off. The coupling dates from releases that accidentally
  passed `subdir` positionally as `fetch_file`'s `decompress`. It still applies
  when `decompress` is given neither as an argument nor in `download_options`,
  but such calls with a `subdir` now emit a `DeprecationWarning`, on cache hits
  as well as builds; a future major release will not decompress by default.
  Passing opposite values as the argument and in `download_options` raises
  `ValueError`, also on cache hits. `fetch_file`'s existing rule that a source
  filename lacking the URL's compression suffix implies decompression is
  unchanged.

## 1.30.5

- Give streaming-download fixtures an explicit raw-file suffix so randomly
  generated names cannot accidentally trigger legacy gzip/ZIP inference.

## 1.30.4

- Make development wrappers directly executable with a shebang and fail on
  errors. Run pip, Ruff and pytest through the selected Python interpreter
  (`PYTHON`, default `python`); forward test selection arguments through
  `test.sh` and `lint-and-test.sh`. Development installs include test tools.
- Run feature-branch test matrices once per PR; default-branch pushes retain
  their full checks.

## 1.30.3

- Remove completed task specifications and stale release checklists. Current
  behavior remains documented in the guides and release history.

## 1.30.2

- Documentation only. The README follows the shared OpenVax layout: Install,
  Quick start with its checked output, Documentation with six guides in
  reading order on the published site, Development and License. Older README
  anchors still resolve. Guides that lacked one now open with what they cover
  and name their placeholder values. Release notes move to the Contributing
  section of the site navigation.

## 1.30.1

- Write docstrings for public functions and methods that had none or only a
  vague one-liner:
  `build_local_filename`, `normalize_filename`, `Cache.exists`,
  `Cache.local_filename`, `Cache.local_path`, `is_retryable_http_error`,
  `validate_resume`, `download_resumable`, the registries' `resolve_version`,
  `VersionedDatasetRegistry.inspect`, `VersionedFileRegistry.is_cached`,
  `HashedFile.size` and `Database.execute_sql`. No behavior changes.
- Remove the unused private `VersionedFileRegistry._manifest_path`.

## 1.30.0

- Import the package lazily (PEP 562): `import datacache` now loads only
  `datacache.version`, and each public name or submodule is imported the first
  time it is used. `from datacache import fetch_file`, `datacache.fetch_file`
  and `datacache.download` work as before, `__all__` is unchanged, and
  `dir(datacache)` lists every public name. `import datacache` drops from about
  72 ms to under 3 ms, and `datacache.get_cache_root` no longer loads
  `urllib.request`, `http.client`, `ssl`, `sqlite3` or `filelock` (#142).
- Import `urllib.request` only for file and FTP downloads and `file:`
  materialization sources, `filelock` only for non-POSIX bundle locks and
  file-registry downloads, `ssl` only to classify a failed HTTP request,
  `email.utils` only to parse a dated `Retry-After`, and the SQLite helpers
  only when `Cache.db_from_dataframe` runs. `fetch_file`, `Cache`, the
  registries and `materialize` no longer load them at import.
- Private submodules such as `datacache._filesystem` now need an explicit
  import; public submodules still resolve after a bare `import datacache`.

## 1.29.6

- On Linux and other Unix systems, read `XDG_CACHE_HOME` in DataCache instead of
  relying on platformdirs: strip padding, use the value when it is then an
  absolute path, and otherwise fall back to `~/.cache`. platformdirs 4.14
  ignores a padded absolute value (`" /tmp/xdg \t"`), so the cache moved to
  `~/.cache` depending on which platformdirs version another package installed
  (#138). macOS still uses `~/Library/Caches` and Windows is unchanged.

## 1.29.3

- Allow explicit SQLite `overwrite=True` to recover corrupt or non-SQLite
  caches from a privately built, validated replacement. Publish through SQLite
  locks and a transaction while preserving the file's inode, links, permissions,
  ACLs, and existing readers. Failed builds preserve the original bytes;
  ordinary reads, version changes, and unrelated SQLite errors never trigger
  corruption recovery (#132).
- Expose documented `recover_cached_database`, `restore_database`, and
  `datacache.sqlite_recovery` APIs. Recovery chooses a fresh schema cookie
  independently of damaged headers and uses mapped snapshots/rollback across
  Windows lock bytes, including caches larger than 1 GiB.
- Invalidate reader page caches after a lost header, normalize corrupt vacuum
  metadata, and validate the rebuilt destination before committing. Preserve
  AUTOINCREMENT high-water marks and compatible UTF-8/UTF-16 text encodings.

## 1.29.2

- Require Python 3.11 or newer, with package metadata and CI covering
  Python 3.11–3.14. Keep the pandas 1.5 minimum-dependency check on 3.11;
  remove the pre-1.5 CI job, whose pandas version predates Python 3.11 support.

## 1.29.1

- Check effective gzip/ZIP extraction and HTML conversion policies before
  reusing a bundle across URLs with a declared identity. Keep original-URL
  reuse for older receipts; refresh to authorize cross-URL reuse.
- Reject identity object keys that collide during JSON normalization instead
  of silently discarding fields in bundles and materializations.

## 1.29.0

- Add optional caller-declared `source_identity` to bundle assets and
  materialization sources. Equal identities permit offline reuse across URLs
  while preserving acquisition provenance, transformation checks and the
  distinction between identity assertions and trusted SHA-256 verification.
  Legacy receipts require an explicit refresh before identity-based reuse.

## 1.28.0

- Add `fetch_file` and `Cache.fetch`'s `http_representation="encoded"` option
  with `raw=True` to preserve HTTP content-encoded source bytes. Integrity,
  byte limits, progress, provenance, retries and resume offsets use the selected
  representation; decoded HTTP behavior remains the default.
- Fall back from unsupported hard links to native atomic no-replace renames
  when publishing new SQLite databases. Preserve concurrent creators and
  document local scratch builds with portable materialized bundles for volumes
  supporting neither primitive.
- Require Python 3.10 or newer, with CI covering Python 3.10–3.14, including
  package installation, import and dependency consistency checks.

## 1.27.1

- Drain bounded zlib output when compressed input ends at an expansion boundary,
  avoiding false truncation errors for valid highly compressible ZIP members.
  Size, CRC, hash, EOF and trailing-byte checks remain enforced.

## 1.27.0

- Add `install_zip_member` for bounded HTTP range retrieval of individual ZIP
  members, including ZIP64. Publish expanded and compressed bytes with a source
  receipt as one atomic bundle; verify transport consistency, CRC32, hashes and
  size limits. Reuse verified cached bytes offline and retain previous bundles.

## 1.26.1

- Shorten the README, clarify download and cache guides, and keep maintainer
  design notes outside the published user documentation.

## 1.26.0

- `install_archive(..., validator=...)` checks application requirements on the
  extracted tree before publishing it and on cache reuse. A rejected refresh
  leaves the previously installed bundle active, even when the archive itself
  is structurally valid but lacks required data.

## 1.25.1

- Read a padded `XDG_CACHE_HOME` the same way whichever platformdirs version
  is installed: surrounding whitespace is stripped, as platformdirs 4.6 and
  later do. Before, platformdirs 3.0 to 4.5 kept the padding and DataCache fell
  back to `~/.cache`, so 1.25.0's location still depended on the version there.

## 1.25.0

- Find the platform cache directory with platformdirs instead of appdirs,
  which is deprecated and unmaintained since 2020. Windows and Linux paths are
  unchanged, except that an empty or relative `XDG_CACHE_HOME` now falls back
  to `~/.cache`; appdirs made the cache relative to the working directory. macOS
  keeps `~/Library/Caches` even when `XDG_CACHE_HOME` is set, which platformdirs
  4.6 and later would honour, so no existing cache moves and the location
  doesn't depend on which platformdirs version is installed. Requires
  `platformdirs>=3.0`.

## 1.24.0

- `get_cache_root(name, *envkeys, override=None, legacy=())` resolves a
  package's cache root in one call: an explicit override, then the first
  environment variable that is set, then the platform cache directory if it
  already holds data, then the first legacy location that does, then the
  platform cache directory. Empty folders and files operating systems leave
  behind don't count as data. This replaces the root resolvers several OpenVax
  packages keep. The shared-caches guide shows the pattern.
- Drop the `typechecks` dependency: three small checks in the SQLite code
  replace it, raising the same `TypeError`s. One fewer package to install for
  libraries that only download.
- `fetch_file(..., resume="auto")`, also accepted by `Cache.fetch` and the
  installs' `download_options`, resumes interrupted transfers when it can and
  otherwise downloads normally: on Windows, without a known size, with
  decompression or a validator, or when the server turns out not to support
  resuming (the partial is discarded and the file downloaded in full). This
  replaces `os.name` checks and error-message matching downstream.
  `resume=True` still raises in those cases, now with `CannotResume`, a new
  `FileValidationError` subclass exported from `datacache`, when the server
  or the destination's filesystem is the reason. With `"auto"`, installs keep
  partial downloads between attempts only when every file is pinned by hash
  and size.

## 1.23.0

- Add `prune_bundles(destination, keep=1)` and `list_bundles(destination)`,
  and `prune` on both registries, to list the bundles in any store and delete
  all but the newest (#91). The current bundle is always kept, and pruning
  holds the store's lock, so it never races an install.
- Bundle assets can name a local file with `path` instead of `url`, and
  `install_bundle` and `VersionedDatasetRegistry.download` take
  `source_paths` to read named assets from files already downloaded, keeping
  their declared URLs as identity (#94).
- Add design notes for caller-declared source identity (#92) and shared
  storage across consumers (#95) under `docs/design/`.

## 1.22.0

- `install_bundle`, `VersionedDatasetRegistry` and `materialize` work on
  Windows, as archive installs already did (#89). Resumable downloads
  (`resume=True`) still need POSIX. Private working directories are named for
  the user's login name where there are no numeric user ids.

## 1.21.0

- Add `max_bytes` to `fetch_file`, `Cache.fetch` and `fetch_bytes`, and to
  the `download_options` of `install_bundle`, `install_archive` and
  `materialize`, for downloads whose exact size isn't known but whose largest
  acceptable size is (#108). It is checked before every write, so no file a
  fetch writes ever holds more: the download itself, which is the body after
  HTTP transfer decoding whatever `Content-Length` says, and the installed file
  after `decompress=True`. A `Content-Length` over the limit is refused before
  the body is read. A larger transfer raises `FileValidationError` without
  retrying, keeps any existing file and removes temporary files. It works on
  every platform, unlike `resume=True`. `expected_size` keeps its exact
  meaning and must not exceed `max_bytes`; HTML-to-CSV conversion can't be
  bounded and is rejected with it. Installs check every size they already know
  against `max_bytes` before creating anything.

## 1.20.0

- Bundles, archive trees and materializations share one simple store layout,
  implemented once in the new `datacache.bundle_store` module (#103):

  ```text
  <store>/
      .datacache-store.json         {"format": 2, "kind": "bundle"}
      bundles/
          2026-09-30T14-11-05Z/     an older bundle
          2026-10-08T17-02-42Z/     the current bundle: always the newest
  ```

  A bundle is a complete set of files installed together, named for its UTC
  install time. Installing checks a bundle completely, then renames it into
  `bundles/`, so readers see the old bundle or the new one, never a mix. There
  is no `current.json` pointer any more, so the `recovery-required` status and
  recovery are gone.
- Breaking changes, all to stores and APIs that no library uses yet:
  - Stores written by 1.13 to 1.19, with `generations/` and `current.json`,
    aren't read. Delete them and install again.
  - `BundleInspection`, `ArchiveInspection` and `MaterializationInspection`
    have `bundle` in place of `generation`, as do
    `VersionedArchiveRegistry.status` rows.
  - `VersionedDatasetRegistry.bundle_path` is now `store_path`, matching
    `VersionedArchiveRegistry`.
  - `force=True` on an invalid bundle or archive always installs a new bundle;
    it no longer falls back to an older one.
  - Every kind of install, archives included, turns an existing empty
    directory into the store in place, so it keeps its owner, group and
    permissions. A directory with files in it that isn't a store of the same
    kind is never taken over, and the error says so instead of suggesting
    `force=True`.
  - All three kinds of install lock the same way: one lock file beside the
    store, named without regard to letter case, using `flock` on POSIX and the
    `filelock` package on Windows.
  - Registries reject dataset or archive names, and versions, that differ only
    by letter case, since case-insensitive filesystems would give them one
    store.
- Archive and materialization checks report missing and unexpected files and
  directories together, and reject a file that changes while it is hashed.
- A file in an inspection is `verified` only when a hash the caller supplied
  vouched for it, for every kind of store; a bundle's own manifest checks the
  bytes but vouches for nothing.
- Name checks reject paths whose parent directories differ only by letter
  case, such as `A/x` and `a/y`.
- `install_bundle` and `install_archive` check that resumable sources can
  resume before creating anything, and a forced install no longer hashes the
  bundle it is about to replace.
- `install_bundle`, `install_archive` and `materialize` check
  `download_options` exactly as `fetch_file` checks the same arguments, before
  creating anything (#103).
- Remove `DatabaseTable.from_fasta_dict`. It was deprecated in 1.11.0 for
  removal in 2.0, and nothing uses it. Parse FASTA in the consuming library and
  pass a DataFrame to `db_from_dataframe` (#67).
- Remove the private `download._decompress_to_file`, which nothing called (#67).
- Cap retry backoff in one place, `retries.retry_delay`; delays are unchanged
  (#67).

## 1.19.1

- Identify every HTTP and HTTPS request as
  `datacache/<version> (+https://github.com/openvax/datacache)` instead of
  Requests' default `python-requests/<version>`, which some hosts refuse. IEDB
  returned 403 for pepdata's allele list downloads (#104).

## 1.19.0

- Add `materialize` and offline `inspect_materialization` for caller-built
  multi-file artifacts with complete raw-input/transform/output dependency
  receipts. Preserve completed inputs and HTTP resume state across failures,
  publish immutable output generations atomically, and discard owned inputs
  only after successful publication unless retention is requested. Local
  sources stay caller-owned; scientific validation stays in the builder (#90).
  `force=True` always rebuilds, copies local sources again while the original
  exists, and repairs corrupt private input receipts.
- Recover the newest complete generation when a bundle, archive or
  materialization pointer is lost. Generation names are random, so recovery
  previously chose an arbitrary matching generation and could roll back to
  older content; it now orders by the creation time each receipt records.
- Add a `store_path(name, version)` callback to `VersionedDatasetRegistry` for
  exact consumer-chosen managed-store locations. It is mutually exclusive with
  root configuration and does not run at construction; the first lookup
  resolves every dataset version once and rejects two versions sharing a
  store. A populated foreign directory is never taken over, with or without
  `force=True` (#93).
- Add opt-in `verify_files=False` to `inspect_bundle`, `install_bundle` and
  `VersionedDatasetRegistry`'s `inspect`, `local_path`, `is_cached`, `status`,
  `download` and `ensure`: checks ownership, source identity, required file
  types, readability and recorded sizes without reading payloads, so it misses
  same-size corruption. Fast results never claim hash verification. Full
  verification stays the default everywhere, so all registry methods agree
  about a corrupted bundle. New generations and recovery always validate
  bytes before publication (#88).
- `VersionedDatasetRegistry.ensure` returns the paths its download validated
  instead of inspecting the bundle a second time.
- `VersionedArchiveRegistry.status` takes `verify_files` like the archive
  registry's other lookups; it stays metadata-only by default.

## 1.18.1

- Reorganize the documentation into a site (`./docs.sh`, published from
  master): installation and an offline verified-cache example on the home
  page, guides ordered by common tasks, and an interface and guarantees
  reference. The README links to the guides by absolute URL, so they work on
  PyPI, and old README section links land on the guides that replaced them.
- Run the documentation's examples and check internal links in the
  documentation build.

## 1.18.0

- Rename `fetch_file` and `Cache.fetch`'s `stale_if_error`, added in 1.17.0, to
  `return_stale_on_error`, which says what it does: return the cached copy when
  a refresh fails. The old name is no longer accepted.

## 1.17.0

- Add `fetch_bytes` for small resources such as directory listings: the body
  in memory, transferred and retried exactly like `fetch_file` downloads,
  with nothing written to disk. Downloads and `fetch_bytes` share one retry
  loop.
- Add `expire_after` to `fetch_file` and `Cache.fetch`, named as in
  requests-cache: a cached file older than the given seconds or `timedelta`,
  or one that no longer validates, is downloaded again (also with
  `resume=True`). Age comes from the provenance record's fetch time, or else
  the file's modification time.
- Add `stale_if_error`: when a refresh fails, return the valid cached file
  with a redacted warning instead of raising, like HTTP `stale-if-error`.
  Progress-callback cancellations still propagate.
- Add `validator`: a callable that rejects wrong content, such as an HTTP 200
  error page, by raising or returning `False`, before it replaces the cached
  file and on cache hits. Generalizes the empty-response check (#74).

## 1.16.1

- Always install `tqdm>=4.64` as a required dependency. Progress displays remain
  opt-in with `show_progress=True` and tqdm stays lazily imported. Keep the
  `progress` extra as a compatibility alias for existing installation commands.

## 1.16.0

- Add `install_archive` and `inspect_archive` for safely installing a complete
  tar archive tree as one immutable generation. Ordered split archives are
  concatenated byte-for-byte; URL and local-path sources share the same API.
  Extraction rejects traversal, links, special files, path collisions and
  reserved metadata names, and ignores archive ownership and permission bits.
  Standard `.` / `./` tar paths are normalized safely; resource limits stop
  header scanning at the first violation, and local FIFOs cannot block a writer.
- Add `VersionedArchiveRegistry`, a catalogue facade with pinned defaults,
  explicit versions, reusable status rows, fast local path resolution, consumer
  layout callbacks, local predownloaded-part overrides, and the same progress,
  retry, verification and recovery behavior as `install_archive`.
- Include the recorded URL and observed SHA-256 in `VersionedFileRegistry`
  status rows so fixed-file consumers can report the same download provenance.
- Publish consumer metadata such as MHCflurry's `DOWNLOAD_INFO.csv` inside the
  same transaction with `extra_files`. Archive receipts record the ordered
  source identities, assembled and per-part observed hashes, and every extracted
  file. Trusted expectations remain distinct from observed consistency checks.
  Reuse checks the complete consumer metadata inventory, including removals.
  Large manifests are read without the small control-record size cap and
  validated in staging before the generation is published.
- Serialize archive writers with a cross-platform file lock, retain immutable
  generations across refreshes, and recover a complete generation after an
  interrupted pointer publication. Legacy or otherwise foreign directories are
  never claimed, including with `force=True` (#85).

## 1.15.0

- Add `VersionedFileRegistry` for established single-file caches with fixed
  version paths and root provenance manifests. Legacy files are reused offline
  without relocation; transfers use the shared downloader, and new receipts
  use bounded-memory hashing and atomic JSON publication (#83). Writers serialize
  per root to prevent the legacy registry’s lost manifest-update race.

## 1.14.0

- Allow `resume=True` with `expected_size` alone when the server supplies a
  strong ETag. Resume uses `If-Range` and validates the returned range and
  validator; servers without a strong ETag still require `expected_sha256`.
  Complete size-only partials restart instead of being published without a
  fresh response. Size-only validation does not verify content checksums (#80).
- Add `raw=True` to `fetch_file` and `Cache.fetch` to disable archive
  decompression and HTML conversion at arbitrary output names. It composes
  with integrity checks, atomic replacement, progress, provenance, and resume;
  existing suffix inference is unchanged when raw mode is omitted (#81).

## 1.13.0

- Add integrity-pinned resumable raw HTTP downloads with `resume=True`, private
  persistent partials, validated ranges, bounded retries, and explicit
  `discard_partial` cleanup (#64).
- Add `VersionedDatasetRegistry`, `install_bundle`, and `inspect_bundle` for
  single-file and multi-file datasets. Immutable generations and an atomic
  pointer preserve readers and old installations through refreshes; completed
  local generations can be recovered offline. Supports hitlist's registry
  mapping and independently versioned source bundles (#59).
- Check full source URL fingerprints and decompression settings before reusing
  bundle assets without trusted hashes. Hash-pinned generations remain shareable
  across libraries using different mirrors or compression settings.
- Accept precreated empty bundle directories without forcing an install, keep
  their access modes, and reject asset/provenance-sidecar collisions before writes.
  Publish generations with their final sharing permissions while keeping failed
  or interrupted resumable work inside a private staging directory.
- Remove the redundant test-local FASTA downloader and unused private `ext`
  option; use urllib3's public exception import. Keep the published 2.0
  deprecation deadline for `DatabaseTable.from_fasta_dict` (#67).

- Report `size` and `mtime` for an available file from `inspect_file`,
  `Cache.inspect`, and `inspect_files`, taken from the file that was validated,
  so a cache listing needs no extra `stat` (#75).
- Add `record_provenance=True` to `fetch_file` and `Cache.fetch`. After
  publishing, a hidden `.<name>.datacache.json` records the source URL (without
  user name, password, query string, or fragment), fetch time, size, and the
  SHA-256 when `expected_sha256` verified it, with the file's permissions.
  Inspection reports `source_url`, `fetched_at`, and `recorded_sha256` while the
  file is unchanged; `verified` still means a supplied digest matched just now.
  Any new download removes a stale record. Recording is off by default (#75).
- Reject empty downloads. A complete but empty response, such as a withdrawn
  upstream record, was published and then reused as a valid cache entry. An
  empty HTTP response is now retried like a transient failure, then raises
  `FileValidationError` without publishing; an empty decompressed archive
  member is rejected too. An empty file already in a cache is an invalid hit
  that `force=True` replaces. Pass `allow_empty=True` to `fetch_file` or
  `Cache.fetch`, or `expected_size=0`, when an empty file is expected (#74).

## 1.12.0

- Add `get_cache_root(name, *envkeys)`, which selects a cache root shared by
  several packages. The first environment variable that is set is the root
  itself; otherwise the platform cache directory for `name` is used. Unlike
  `get_data_dir(subdir, envkey)`, nothing is appended to the variable's value.
  OpenVax packages use `get_cache_root("openvax", "<PACKAGE>_CACHE",
  "OPENVAX_DATA_CACHE")` so that shared data is downloaded once.
- Import pandas, numpy, and requests only in the functions that use them.
  `import datacache` now takes tens of milliseconds instead of hundreds, so
  command-line tools can resolve cache paths cheaply. `download.pd` and
  `download.requests` still refer to those modules.
- Map numpy's fixed-width types in `db_type` on Python 3: `str_` (`dtype('U…')`)
  becomes `TEXT`, and `bytes_` (`dtype('S…')`) and `bytes` become `BLOB`,
  instead of raising `ValueError`. Databases built from DataFrames are
  unchanged, since pandas stores such arrays with the `object` dtype.
- Remove leftover Travis, pylint, and Python 2 configuration and syntax.

## 1.11.1

- Shorten cache names longer than 255 UTF-8 bytes. Names were shortened by
  character count, so a long non-ASCII filename (for example 100 CJK
  characters) exceeded Linux's 255-byte limit, and `fetch_file`,
  `fetch_csv_dataframe`, and `fetch_csv_db` failed with `OSError`. Such names
  now become a digest followed by as much of their end, including the
  extension, as fits. Every name within the limit is unchanged. On macOS and
  Windows, which limit characters rather than bytes, a file already cached
  under such a name is downloaded once more under the shorter name.

## 1.11.0

- Keep `fetch_csv_db` database names safe. An inferred name spells out each
  column, so a header containing `/` created subdirectories (and `..` could
  place the database outside the cache), characters such as `:` and `?` from
  headers or the CSV filename are invalid on Windows, and wide CSVs exceeded the
  255-byte file name limit and failed with `OSError`. Names are now spelled out
  only when every character is valid on all supported platforms and SQLite's
  journal still fits, measured the same way everywhere; otherwise the schema is
  named by a digest. A matching database stored under the historical name is
  still reused in place. A new `version` rebuilds it under the new name and
  leaves the older copy alone, since another process may still have it open, and
  logs a warning naming it.
- Explain why a database cannot be rebuilt when the filesystem has no room for
  its SQLite `-journal` file name: a `version` change or `overwrite=True` now
  raises a clear `ValueError` instead of `unable to open database file`.
  Creating and reusing such a database still work.
- Reject the reserved `_datacache_metadata` and `sqlite_` table names before
  reusing a database. Requesting `_datacache_metadata` for an existing database
  returned the version table instead of storing the DataFrame.
- Compare table and column names the way SQLite does, ignoring the case of ASCII
  letters only: `records` now reuses an existing `Records` table instead of
  rebuilding the database, and `Éclair` and `éclair` are accepted as distinct.
- Report non-string column labels (for example `header=None` without `names=`)
  with the same `ValueError` whether or not `db_filename` is given, instead of
  an `AttributeError`.
- Choose ZIP members more carefully: a member with the output's name inside a
  folder, or differing only in letter case, is installed instead of the largest
  member, preferring the copy nearest the archive root, then an exact-case
  match. When nothing matches, the largest member is still installed, now with a
  logged warning if the output was named explicitly and the archive has several.
  New downloads of such archives install different bytes, so an
  `expected_sha256` pinned to the previously installed member fails validation;
  files already in a cache are unchanged.
- Suggest `force=True` only when a regular file is present; it cannot replace a
  directory at the cache path.
- Store `float16` DataFrame columns as `FLOAT`.
- Let `ensure_dir` accept a directory that another process creates at the same
  moment.
- Declare MD5 cache-key digests as not used for security, so naming works on
  FIPS-mode Python. Existing cache keys are unchanged.
- Deprecate `DatabaseTable.from_fasta_dict`; it will be removed in datacache
  2.0.
- Correct `fetch_file`'s `subdir` and `timeout` documentation, and document
  `Cache`, `ensure_dir`, `get_data_dir`, and `clear_cache`.

## 1.10.2

- Add a complete [public API reference](docs/api.md) covering every name in
  `datacache.__all__` and every public `Cache` method, with signatures,
  defaults, return values, exceptions, and runnable offline examples.
- Lead the README with a copy-pasteable download quickstart and explain how to
  locate, inspect, and clear a cache directory on each platform.
- Use absolute documentation links so the PyPI project page resolves them.
- Check the reference in CI: its version, its coverage of `datacache.__all__` and
  the public `Cache` methods, its signatures, and its examples are all tested.

No API, behavior, or cache-format changes.

## 1.10.1

- Rebuild databases containing SQLite full-text-search tables without trying
  to drop already-removed shadow tables. Failed rebuilds still restore the
  original tables, full-text indexes, data, and version.
- Create every requested SQLite index when generated names collide, including
  across tables. Keep historical names where available and reuse equivalent
  non-partial indexes instead of duplicating them.
- Keep cache hits unchanged. Existing databases with missing indexes can be
  rebuilt explicitly with `overwrite=True` or a new database version.

## 1.10.0

- Publish new downloads and decompressed files with normal creation permissions
  for shared caches; keep staging private and preserve existing modes (#68).
- Roll back failed SQLite rebuilds, including explicit overwrites, and publish
  new databases only after successful construction. Close rejected version
  lookup connections and support explicit read-only lookup.
- Remove existing views during explicit SQLite overwrites in the same
  transaction, restoring views and their triggers if rebuilding fails.
- Create databases through dangling symlinks by staging and publishing at
  their targets, preserving the links and cleaning up failed builds.
- Preserve integer types and precision; support nullable pandas scalars and
  empty tables. Normalize column constraints consistently and reject ambiguous
  names. Insert rows incrementally in bounded batches.
- Publish custom transformations only after success, honor their source cache
  directory, and add explicit rebuild/download options.
- Fix CSV database filename inference and separate download settings from
  pandas parsing options.
- Keep legacy filenames, database versions, schemas, and cached file modes
  unchanged on reuse. Open matching databases before validating rebuild
  inputs, and reuse explicitly named CSV databases without their source file.
  Honor source integrity and refresh requests when supplied.
- Reuse transform sources stored in the old default directory without moving
  them, while placing new sources in the requested directory.
- Keep the existing pandas dependency range and cover pandas 1.4.4 in CI.
- Add explicit, single-file `make_file_readable` / `Cache.make_readable`
  maintenance for owners who want to share older private cache files.
- Add optional tqdm progress for downloads, decompression, hash verification,
  and database insertion, with exception-safe cleanup and per-attempt counts.
- Replace stale API documentation with an offline quickstart and guides for
  shared caches, databases, progress, and downstream integration.

There is no cache migration or required rebuild on upgrade. Existing private
files remain usable by their owner; use the explicit permission helper to
share selected files. Databases already containing corrupted numbers require
a deliberate rebuild from source to recover those values. Existing caches
are not silently modified.
