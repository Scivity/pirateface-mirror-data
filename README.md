# Scivity model mirror data

The catalogue is served at <https://scivity.org/models>.

## Automatic preservation

[Refresh workflow](https://github.com/Scivity/pirateface-mirror-data/actions/workflows/refresh.yml)
runs at 00:17, 06:17, 12:17 and 18:17 UTC (04:17, 10:17, 16:17 and 22:17 in Yerevan).
GitHub may delay a scheduled start. It does not depend on a laptop being awake.
Each run re-reads the public inventory/cards and captures records for new models
and changed card metadata/revisions. The 00:17 UTC run additionally re-reads
every live original README/file record, catching edits without revision changes.
An owner can run the workflow manually, including a full rescan.

Only a complete, verified draft becomes the latest published snapshot. An empty,
partial, unexpectedly shrunken or unavailable source cannot replace the last good
release. A failed run records its result in `sync-health.json`; it does not update
the published archive. This real attempt log also keeps the scheduled repository
active during a prolonged source outage. Overlapping refreshes are serialized.

Previously preserved models stay in the catalogue even if the source stops listing
them. Releases are append-only; nothing prunes earlier snapshots or their assets.
Unchanged shards may reference an older release by exact URL, byte length and
SHA-256, so retain **all** releases. New/changed shards are uploaded and their
GitHub-reported SHA-256 digests are checked before publication. No raw account,
submission or moderation responses are uploaded, including after an error.

Scivity checks the latest public manifest at most once per ten minutes per running
server instance. It verifies the complete catalogue/metadata generation before
switching. Failed updates retain the current generation; a bundled snapshot is
available at cold start if the archive cannot be reached. Record shards are
verified when read. The website never queries Pirate Face to serve a visitor.

## Restore / make another copy

Download `records-manifest.json` from the latest published release. For each row
under `files` and `shards`, download its `url`, or for legacy manifests use
`baseUrl` plus the filename (`records-<prefix>.json.gz` for a shard). Verify its
SHA-256 and `bytes` before decompressing. A support file's `path` gives its local
restore path. Each manifest is self-contained and pins all required prior assets.
Keeping one manifest plus every asset it references makes an independent copy;
do not assume every referenced file belongs to that manifest's release tag.

Operational code uses only Python's standard library, curl and the GitHub CLI.
The workflow's token is scoped to this data repository; no Vercel deployment
credential or source account is needed. Run `python3 -m unittest discover -s
scripts -p 'test_*.py'` to check preservation and failure behaviour.

Independent snapshots of public Pirate Face model records. README text and model metadata retain their original authorship and model-specific licences. No accounts, private review notes, inference service or model weights are included.

Download a release's records-manifest.json, catalogue, magnet index and record shards to keep another copy. The manifest pins every shard by SHA-256 and byte length. Release tags are immutable snapshot identifiers, not a live view of source or peer availability. The upstream magnet index's MIT notice is included in every release.

## Cloudflare edge copy

When `CLOUDFLARE_API_TOKEN` is configured, a verified refresh is also copied to
Cloudflare, which serves <https://scivity.org/models>:

- **R2 bucket `scivity-models`** holds one immutable directory per release,
  `gen/<tag>/`. Record shards are regrouped from 256 source shards into 4096
  small shards keyed by the first three hex digits of `sha256(model id)`, so a
  model page reads about 120 KB instead of the whole 8 MB shard.
- **D1 database `scivity-models`** holds the searchable card index, the shard
  fingerprints and a pointer to the active generation. Filters and pagination
  are SQL, not a full-catalogue scan in memory.
- The active generation is switched **last**. A failed upload or query leaves
  the previous generation serving.

GitHub Releases stay the archive of record and the source for every restore.
To retry only the edge copy, run **Publish preserved catalogue to Cloudflare**
in Actions and supply an existing published release tag. This downloads that
generation, initializes the D1 schema and copies it to R2/D1 without collecting
upstream records or creating another GitHub release.

The edge copy can also be rebuilt from a locally assembled catalogue:

```sh
python3 scripts/publish_cloudflare.py --data <catalogue dir> --tag <tag>
```

Secrets used by the workflow: `CLOUDFLARE_API_TOKEN` (D1 edit + Workers Scripts edit for this
account), `CLOUDFLARE_ACCOUNT_ID`, `CLOUDFLARE_D1_ID`, `R2_ACCESS_KEY_ID`,
`R2_SECRET_ACCESS_KEY` (an R2 API token limited to this bucket). Without them the
step is skipped and only GitHub Releases are updated.
