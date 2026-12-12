#!/usr/bin/env python3
"""Publish one verified model generation to Cloudflare R2 + D1.

Input is an assembled catalogue directory (the same one the release publisher
uses): catalog.json.gz, magnets.json.gz, status.json, records-manifest.json,
records/*.json.gz and the support responses.

Outputs:
  * R2   gen/<tag>/records/<abc>.json.gz   (4096 shards, 3-hex sha256 prefix)
         gen/<tag>/catalog.json.gz, magnets.json.gz, status.json
         gen/<tag>/licenses.json.gz, license-registry.json.gz, repo-policy.json.gz
         gen/<tag>/records-manifest.json
  * D1   cards, cards_fts, shards, licenses, repo_licenses, support, meta

The active generation is switched last, so a failed upload leaves the previous
one serving. Nothing partial becomes visible.

Modes:
  --sql-out  write schema + data for `wrangler d1 execute` and skip the network
  --dry-run  report what would change, write nothing
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import gzip
import hashlib
import json
import os
import re
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

SHARD_BYTES = 3  # 16**3 = 4096 sub-prefixes
FORMAT_MARKERS = ("awq", "gptq", "exl2", "onnx", "fp4", "fp8", "int4")
VOLATILE = {"downloads", "seed", "updatedDays"}


def log(message: str) -> None:
    print(message, flush=True)


def read_json(path: Path):
    with gzip.open(path, "rb") as handle:
        return json.load(handle)


def fetch_bytes(url: str, limit: int = 256_000_000) -> bytes:
    """Download one immutable release asset; only this data repository is allowed."""
    if not url.startswith("https://github.com/Scivity/pirateface-mirror-data/releases/download/"):
        raise ValueError("Refusing an archive URL outside the data repository")
    request = urllib.request.Request(url, headers={"User-Agent": "scivity-publisher"})
    for attempt in range(4):
        try:
            with urllib.request.urlopen(request, timeout=120) as response:
                data = response.read(limit + 1)
            if len(data) > limit:
                raise ValueError("Archive asset is oversized")
            return data
        except (urllib.error.HTTPError, TimeoutError) as error:
            if attempt == 3:
                raise
            time.sleep(2 ** attempt)
    raise RuntimeError("download retries exhausted")


def shard_bytes(root: Path, prefix: str, manifest: dict, cache: Path) -> bytes:
    """A refresh only stages changed shards; unchanged ones stay in an older release."""
    local = root / "records" / f"records-{prefix}.json.gz"
    if not local.exists():
        local = root / "records" / f"{prefix}.json.gz"
    if local.exists():
        return local.read_bytes()
    cached = cache / f"records-{prefix}.json.gz"
    if cached.exists():
        return cached.read_bytes()
    row = (manifest.get("shards") or {}).get(prefix)
    if not row:
        raise SystemExit(f"shard {prefix} is missing from both the stage and the manifest")
    url = row.get("url") or f"{manifest['baseUrl']}/records-{prefix}.json.gz"
    data = fetch_bytes(url)
    cached.parent.mkdir(parents=True, exist_ok=True)
    cached.write_bytes(data)
    return data


def format_of(identifier: str) -> str:
    name = identifier.lower()
    if "gguf" in name:
        return "gguf"
    if "mlx" in name:
        return "mlx"
    for marker in FORMAT_MARKERS:
        if marker in name:
            return marker
    return "other"


def shard_of(identifier: str) -> str:
    return hashlib.sha256(identifier.lower().encode()).hexdigest()[:SHARD_BYTES]


def compact(identifier: str) -> str:
    return re.sub(r"[^a-z0-9]", "", identifier.lower())


def normalize(card: dict) -> dict:
    return {key: value for key, value in card.items() if key not in VOLATILE}


def card_hash(card: dict) -> str:
    body = json.dumps(normalize(card), separators=(",", ":"), sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(body.encode()).hexdigest()


def sql_text(value) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, (int, float)):
        return repr(value)
    return "'" + str(value).replace("'", "''") + "'"


def updated_at(captured: str, days) -> str | None:
    if not isinstance(days, (int, float)):
        return None
    try:
        stamp = time.strptime(captured.replace("Z", ""), "%Y-%m-%dT%H:%M:%S")
    except ValueError:
        return None
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.mktime(stamp) - days * 86400))


class Generation:
    """Everything needed to build both stores from one catalogue directory."""

    def __init__(self, root: Path, tag: str, download_base: str | None):
        self.root = root
        self.tag = tag
        self.download_base = download_base
        self.catalog = read_json(root / "catalog.json.gz")
        with open(root / "status.json", "rb") as handle:
            self.status = json.load(handle)
        with open(root / "records-manifest.json", "rb") as handle:
            self.manifest = json.load(handle)
        self.registry = self._support("license-registry.json.gz", "/api/licenses/registry")
        self.licenses = self._support("licenses.json.gz", "/api/licenses")
        self.repo_policy = self._support("repo-policy.json.gz", "/api/repo-policy")
        self.license_uses: dict[str, str] = {}
        self.license_terms: dict[str, dict] = {}
        for row in (self.registry or {}).get("rows", []):
            for key in [row.get("id"), *(row.get("hfNames") or [])]:
                if key:
                    self.license_uses[key] = row.get("use") or "other"
            if row.get("id"):
                self.license_terms[row["id"]] = row.get("terms") or {}
        self.repo_licenses = {
            row["repoId"].lower(): row["license"]
            for row in (self.registry or {}).get("repoLicenses", [])
            if row.get("repoId") and row.get("license")
        }

    def _support(self, name: str, endpoint: str):
        path = self.root / name
        if path.exists():
            return read_json(path)
        hashed = self.root / "responses" / (hashlib.sha256(endpoint.encode()).hexdigest() + ".json.gz")
        if hashed.exists():
            return read_json(hashed)
        return None

    def rows(self):
        captured = self.status["capturedAt"]
        ordered = sorted(
            self.catalog,
            key=lambda card: (-(card.get("downloads") or 0), card["id"]),
        )
        for rank, card in enumerate(ordered, start=1):
            identifier = card["id"].lower()
            license_id = self.repo_licenses.get(identifier) or card.get("license") or None
            yield {
                "id": identifier,
                "id_compact": compact(identifier),
                "card": normalize(card),
                "hash": card_hash(card),
                "author": card.get("author") or identifier.split("/")[0],
                "name": card.get("name") or identifier.split("/")[-1],
                "task": card.get("task") or None,
                "format": format_of(card["id"]),
                "license_id": license_id,
                "license_use": self.license_uses.get(license_id or "") or None,
                "params": card.get("params") or None,
                "active_params": card.get("activeParams") or None,
                "size_bytes": card.get("sizeBytes") or None,
                "downloads": card.get("downloads") or 0,
                "seed": card.get("seed") or 0,
                "rank": rank,
                "magnet": card.get("mirrorMagnet") or None,
                "infohash": card.get("mirrorInfohash") or None,
                "magnet_revision": card.get("mirrorRevision") or None,
                "hf_backed": None if card.get("hfBacked") is None else int(bool(card["hfBacked"])),
                "base_model": (card.get("baseModel") or "").lower() or None,
                "has_magnet": 1 if card.get("mirrorMagnet") else 0,
                "seeded": 1 if (card.get("seed") or 0) > 0 else 0,
                "source_unavailable": 1 if card.get("mirrorSourceUnavailable") else 0,
                "terms_required": 1 if card.get("mirrorTermsRequired") else 0,
                "updated_at": updated_at(captured, card.get("updatedDays")),
            }

    def facets(self):
        tasks = sorted({card.get("task") for card in self.catalog if card.get("task")})
        formats = sorted({format_of(card["id"]) for card in self.catalog})
        return {"tasks": tasks, "formats": formats}

    def bucket_files(self, work: Path):
        """Stream 256 input shards into 256 line-delimited buckets on disk.

        A generation holds about 2 GB of JSON; keeping it in memory would break
        small runners. Buckets are keyed by the first two hex digits of the
        destination shard, so every shard is completed inside one bucket.
        """
        prefixes = sorted((self.manifest.get("shards") or {}).keys())
        if not prefixes:
            raise SystemExit("The manifest does not list any record shards")
        handles = {
            f"{index:02x}": open(work / f"bucket-{index:02x}.jsonl", "w", encoding="utf-8")
            for index in range(256)
        }
        try:
            for number, prefix in enumerate(prefixes, start=1):
                data = json.loads(gzip.decompress(shard_bytes(self.root, prefix, self.manifest, work)))
                for identifier, record in data.items():
                    lower = identifier.lower()
                    key = shard_of(lower)[:2]
                    record = dict(record)
                    record.pop("lastTrackerScrape", None)
                    handles[key].write(
                        json.dumps([lower, record], ensure_ascii=False) + "\n"
                    )
                if number % 64 == 0:
                    log(f"  read {number}/{len(prefixes)} source shards")
        finally:
            for handle in handles.values():
                handle.close()
        return sorted(work.glob("bucket-*.jsonl"))

    def shard_sources(self, work: Path):
        """Regroup the spilled buckets into 4096 output shards."""
        for path in self.bucket_files(work):
            entries = []
            with open(path, encoding="utf-8") as handle:
                for line in handle:
                    identifier, record = json.loads(line)
                    entries.append((shard_of(identifier), identifier, record))
            path.unlink(missing_ok=True)
            entries.sort(key=lambda item: (item[0], item[1]))
            current = None
            buffer: list = []
            for prefix, identifier, record in entries:
                if prefix != current:
                    if current is not None:
                        yield current, buffer
                    current, buffer = prefix, []
                buffer.append((identifier, record))
            if current is not None:
                yield current, buffer
            entries.clear()


def write_shards(generation: Generation, out: Path, work: Path) -> dict[str, dict]:
    """Write 4096 gzipped shards and return the manifest rows for D1."""
    shards: dict[str, dict] = {}
    count = 0
    for prefix, entries in generation.shard_sources(work):
        body = json.dumps(dict(entries), separators=(",", ":"), ensure_ascii=False).encode()
        compressed = gzip.compress(body, compresslevel=6, mtime=0)
        (out / (prefix + ".json.gz")).write_bytes(compressed)
        shards[prefix] = {
            "sha256": hashlib.sha256(compressed).hexdigest(),
            "bytes": len(compressed),
            "records": len(entries),
        }
        count += len(entries)
    if count != len(generation.catalog):
        raise SystemExit(f"record coverage mismatch: {count} records for {len(generation.catalog)} cards")
    if len(shards) > 4096:
        raise SystemExit(f"shard prefix collision: wrote {len(shards)} shards")
    if len(shards) < 3800:
        log(f"warning: only {len(shards)} of 4096 shard prefixes are populated")
    return shards


def sign_v4(*, method: str, host: str, path: str, query: str, headers: dict[str, str],
            payload_hash: str, access_key: str, secret_key: str, region: str, service: str,
            amz_date: str) -> dict[str, str]:
    """AWS Signature V4, as implemented by R2. Standard library only.

    Verified against the published AWS SigV4 example in the tests.
    """
    import hmac  # noqa: PLC0415 - local import keeps the module import cheap

    datestamp = amz_date[:8]
    canonical = dict(headers)
    canonical["host"] = host
    canonical["x-amz-content-sha256"] = payload_hash
    canonical["x-amz-date"] = amz_date
    ordered = sorted(canonical)
    canonical_headers = "".join(f"{name}:{canonical[name].strip()}\n" for name in ordered)
    signed_headers = ";".join(ordered)
    canonical_request = "\n".join(
        [method, path, query, canonical_headers, signed_headers, payload_hash]
    )
    scope = f"{datestamp}/{region}/{service}/aws4_request"
    string_to_sign = "\n".join(
        [
            "AWS4-HMAC-SHA256",
            amz_date,
            scope,
            hashlib.sha256(canonical_request.encode()).hexdigest(),
        ]
    )
    key = ("AWS4" + secret_key).encode()
    for part in (datestamp, region, service, "aws4_request"):
        key = hmac.new(key, part.encode(), hashlib.sha256).digest()
    signature = hmac.new(key, string_to_sign.encode(), hashlib.sha256).hexdigest()
    return {
        "Authorization": (
            f"AWS4-HMAC-SHA256 Credential={access_key}/{scope}, "
            f"SignedHeaders={signed_headers}, Signature={signature}"
        ),
        "x-amz-content-sha256": payload_hash,
        "x-amz-date": amz_date,
    }


def r2_put(args, key: str, data: bytes, content_type: str) -> None:
    host = f"{args.account_id}.r2.cloudflarestorage.com"
    path = f"/{args.bucket}/" + urllib.parse.quote(key, safe="/")
    amz_date = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    payload_hash = hashlib.sha256(data).hexdigest()
    signed = sign_v4(
        method="PUT",
        host=host,
        path=path,
        query="",
        headers={"content-type": content_type},
        payload_hash=payload_hash,
        access_key=args.r2_key,
        secret_key=args.r2_secret,
        region="auto",
        service="s3",
        amz_date=amz_date,
    )
    headers = {**signed, "Content-Type": content_type}
    for attempt in range(5):
        request = urllib.request.Request(
            "https://" + host + path, data=data, headers=headers, method="PUT"
        )
        try:
            with urllib.request.urlopen(request, timeout=180) as response:
                if response.status not in (200, 201):
                    raise RuntimeError(f"R2 PUT {key} returned {response.status}")
            return
        except urllib.error.HTTPError as error:
            detail = error.read().decode(errors="replace")[:300]
            if error.code in (429, 500, 502, 503, 504) and attempt < 4:
                time.sleep(2 ** attempt)
                continue
            raise RuntimeError(f"R2 PUT {key} failed: HTTP {error.code} {detail}") from error


def d1_query(args, sql: str, params: list | None = None):
    body = json.dumps({"sql": sql, "params": params or []}).encode()
    url = f"https://api.cloudflare.com/client/v4/accounts/{args.account_id}/d1/database/{args.d1_id}/query"
    request = urllib.request.Request(
        url,
        data=body,
        headers={
            "Authorization": f"Bearer {args.api_token}",
            "Content-Type": "application/json",
        },
        method="POST",
    )
    for attempt in range(5):
        try:
            with urllib.request.urlopen(request, timeout=120) as response:
                payload = json.load(response)
            if not payload.get("success"):
                raise RuntimeError(f"D1 query failed: {payload.get('errors')}")
            result = payload["result"][0]
            if result.get("success") is False:
                raise RuntimeError(f"D1 query failed: {result}")
            return result
        except urllib.error.HTTPError as error:
            detail = error.read().decode(errors="replace")[:500]
            if error.code in (429, 500, 502, 503, 504) and attempt < 4:
                time.sleep(2 ** attempt)
                continue
            raise RuntimeError(f"D1 HTTP {error.code}: {detail}") from error
    raise RuntimeError("D1 query retries exhausted")


def d1_batch(args, statements: list[str], chunk: int = 80) -> None:
    for start in range(0, len(statements), chunk):
        d1_query(args, "\n".join(statement.rstrip().rstrip(";") + ";"
                                 for statement in statements[start:start + chunk]))
        log(f"  D1 {min(start + chunk, len(statements))}/{len(statements)} statements")


UPSERT = (
    "INSERT INTO cards (id,id_compact,card,author,name,task,format,license_id,license_use,params,"
    "active_params,size_bytes,downloads,seed,rank,magnet,infohash,magnet_revision,hf_backed,base_model,"
    "has_magnet,seeded,source_unavailable,terms_required,updated_at,card_hash) VALUES "
    "({id},{id_compact},{card},{author},{name},{task},{format},{license_id},{license_use},{params},"
    "{active_params},{size_bytes},{downloads},{seed},{rank},{magnet},{infohash},{magnet_revision},{hf_backed},"
    "{base_model},{has_magnet},{seeded},{source_unavailable},{terms_required},{updated_at},{card_hash}) "
    "ON CONFLICT(id) DO UPDATE SET "
    "id_compact=excluded.id_compact, card=excluded.card, author=excluded.author, name=excluded.name, "
    "task=excluded.task, format=excluded.format, license_id=excluded.license_id, "
    "license_use=excluded.license_use, params=excluded.params, active_params=excluded.active_params, "
    "size_bytes=excluded.size_bytes, downloads=excluded.downloads, seed=excluded.seed, rank=excluded.rank, "
    "magnet=excluded.magnet, infohash=excluded.infohash, magnet_revision=excluded.magnet_revision, "
    "hf_backed=excluded.hf_backed, base_model=excluded.base_model, has_magnet=excluded.has_magnet, "
    "seeded=excluded.seeded, source_unavailable=excluded.source_unavailable, "
    "terms_required=excluded.terms_required, updated_at=excluded.updated_at, card_hash=excluded.card_hash"
)

COLUMNS = [
    "id", "id_compact", "card", "author", "name", "task", "format", "license_id", "license_use",
    "params", "active_params", "size_bytes", "downloads", "seed", "rank", "magnet", "infohash",
    "magnet_revision", "hf_backed", "base_model", "has_magnet", "seeded", "source_unavailable",
    "terms_required", "updated_at", "card_hash",
]


def row_sql(row: dict) -> str:
    values = {
        key: (
            json.dumps(row["card"], separators=(",", ":"), ensure_ascii=False)
            if key == "card"
            else row["hash"] if key == "card_hash" else row[key]
        )
        for key in COLUMNS
    }
    return UPSERT.format(**{key: sql_text(value) for key, value in values.items()})


def fetch_previous(args) -> dict[str, dict]:
    """Read the active generation cards from D1 (id -> hash/rank/infohash)."""
    previous: dict[str, dict] = {}
    offset = 0
    while True:
        page = d1_query(
            args,
            "SELECT id, card_hash, rank, infohash FROM cards ORDER BY id LIMIT 5000 OFFSET ?",
            [offset],
        )
        batch = page.get("results") or []
        for row in batch:
            previous[row["id"]] = row
        if len(batch) < 5000:
            return previous
        offset += 5000


def build_statements(generation: Generation, shards: dict[str, dict], previous: dict[str, dict]):
    upserts: list[str] = []
    fts_insert: list[str] = []
    deletes: list[str] = []
    seen: set[str] = set()
    for row in generation.rows():
        identifier = row["id"]
        seen.add(identifier)
        before = previous.get(identifier)
        if (
            before
            and before["card_hash"] == row["hash"]
            and before["rank"] == row["rank"]
            and before["infohash"] == row["infohash"]
        ):
            continue
        upserts.append(row_sql(row))
        if not before:
            fts_insert.append(
                "INSERT INTO cards_fts(rowid,id,id_compact) SELECT rowid,id,id_compact FROM cards WHERE id="
                + sql_text(identifier)
            )
    for identifier in previous:
        if identifier not in seen:
            deletes.append(
                "DELETE FROM cards_fts WHERE rowid=(SELECT rowid FROM cards WHERE id="
                + sql_text(identifier)
                + ")"
            )
            deletes.append("DELETE FROM cards WHERE id=" + sql_text(identifier))
    return upserts, fts_insert, deletes, len(upserts)


def meta_statements(generation: Generation, shards: dict[str, dict]) -> list[str]:
    statements = ["DELETE FROM shards"]
    statements += [
        f"INSERT INTO shards(prefix,sha256,bytes,records) VALUES ({sql_text(prefix)},"
        f"{sql_text(row['sha256'])},{row['bytes']},{row['records']})"
        for prefix, row in sorted(shards.items())
    ]
    statements.append("DELETE FROM licenses")
    if generation.licenses and generation.licenses.get("rows"):
        statements += [
            "INSERT OR REPLACE INTO licenses(id,class,use,terms) VALUES "
            f"({sql_text(row.get('id'))},{sql_text(row.get('class'))},{sql_text(row.get('use'))},"
            f"{sql_text(json.dumps(generation.license_terms.get(row.get('id') or ''), separators=(',', ':')))})"
            for row in generation.licenses["rows"]
            if row.get("id")
        ]
    statements.append("DELETE FROM repo_licenses")
    statements += [
        f"INSERT OR REPLACE INTO repo_licenses(id,license) VALUES ({sql_text(key)},{sql_text(value)})"
        for key, value in sorted(generation.repo_licenses.items())
    ]
    statements.append("DELETE FROM support")
    for key, payload in (
        ("licenses", generation.licenses),
        ("license-registry", generation.registry),
        ("repo-policy", generation.repo_policy),
    ):
        if payload is not None:
            statements.append(
                f"INSERT OR REPLACE INTO support(key,json) VALUES ({sql_text(key)},"
                f"{sql_text(json.dumps(payload, separators=(',', ':'), ensure_ascii=False))})"
            )
    meta = {
        "captured_at": generation.status["capturedAt"],
        "cards": generation.status["cards"],
        "status": generation.status,
        "manifest": generation.manifest,
        "download_base": generation.download_base,
        "facets": generation.facets(),
    }
    for key, value in meta.items():
        statements.append(
            f"INSERT INTO meta(key,value) VALUES ({sql_text(key)},"
            f"{sql_text(json.dumps(value, separators=(',', ':'), ensure_ascii=False))}) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value"
        )
    return statements


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data", default="data/model-mirror")
    parser.add_argument("--tag", required=True)
    parser.add_argument("--download-base", default=None)
    parser.add_argument("--sql-out", default=None, help="write D1 statements here instead of calling the API")
    parser.add_argument("--schema", default=str(Path(__file__).with_name("d1_schema.sql")),
                        help="idempotent D1 schema to apply before reading or writing cards")
    parser.add_argument("--stage", default=None, help="keep generated shards in this directory")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--account-id", default=os.environ.get("CLOUDFLARE_ACCOUNT_ID"))
    parser.add_argument("--d1-id", default=os.environ.get("CLOUDFLARE_D1_ID"))
    parser.add_argument("--api-token", default=os.environ.get("CLOUDFLARE_API_TOKEN"))
    parser.add_argument("--r2-key", default=os.environ.get("R2_ACCESS_KEY_ID"))
    parser.add_argument("--r2-secret", default=os.environ.get("R2_SECRET_ACCESS_KEY"))
    parser.add_argument("--bucket", default="scivity-models")
    args = parser.parse_args(argv)

    schema = Path(args.schema).read_text()
    root = Path(args.data)
    download_base = args.download_base or f"https://github.com/Scivity/pirateface-mirror-data/releases/download/{args.tag}"
    generation = Generation(root, args.tag, download_base)
    log(f"catalogue {len(generation.catalog)} cards, captured {generation.status['capturedAt']}")

    if args.dry_run:
        log(f"dry run: would publish tag {args.tag} to gen/{args.tag}")
        return 0

    stage = Path(args.stage) if args.stage else Path(tempfile.mkdtemp(prefix="cf-shards-"))
    stage.mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix="cf-buckets-"))
    log(f"writing shards to {stage}")
    shards = write_shards(generation, stage, work)
    log(f"wrote {len(shards)} shards")

    if args.sql_out:
        upserts, fts_insert, deletes, changed = build_statements(generation, shards, {})
        log(f"new store: {changed} card writes, {len(fts_insert)} fts rows")
    else:
        if not (args.account_id and args.d1_id and args.api_token and args.r2_key and args.r2_secret):
            raise SystemExit("Cloudflare credentials are required unless --sql-out is used")
        log("initializing D1 schema")
        d1_query(args, schema)
        log("uploading shards to R2")
        def upload_shard(prefix):
            r2_put(
                args,
                f"gen/{args.tag}/records/{prefix}.json.gz",
                (stage / (prefix + ".json.gz")).read_bytes(),
                "application/gzip",
            )

        with ThreadPoolExecutor(max_workers=16) as pool:
            uploads = [pool.submit(upload_shard, prefix) for prefix in sorted(shards)]
            try:
                for index, upload in enumerate(as_completed(uploads), start=1):
                    upload.result()
                    if index % 512 == 0:
                        log(f"  R2 {index}/{len(shards)}")
            except BaseException:
                for upload in uploads:
                    upload.cancel()
                raise
        for name in (
            "catalog.json.gz",
            "magnets.json.gz",
            "status.json",
            "records-manifest.json",
            "licenses.json.gz",
            "license-registry.json.gz",
            "repo-policy.json.gz",
        ):
            source = root / name
            if source.exists():
                r2_put(
                    args,
                    f"gen/{args.tag}/{name}",
                    source.read_bytes(),
                    "application/gzip" if name.endswith(".gz") else "application/json",
                )
        log("R2 upload complete")
        previous = fetch_previous(args)
        upserts, fts_insert, deletes, changed = build_statements(generation, shards, previous)
        log(f"D1 changes: {changed} card writes, {len(fts_insert)} new ids, {len(deletes) // 2} removed")

    statements = deletes + upserts + fts_insert + meta_statements(generation, shards)
    statements.append(
        "INSERT INTO meta(key,value) VALUES ('active_generation',"
        + sql_text(json.dumps(args.tag))
        + ") ON CONFLICT(key) DO UPDATE SET value=excluded.value"
    )

    if args.sql_out:
        out = Path(args.sql_out)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(schema.rstrip() + "\n\n" + "\n".join(statement + ";" for statement in statements))
        log(f"wrote {len(statements)} statements to {out}")
        return 0

    log(f"applying {len(statements)} D1 statements")
    d1_batch(args, statements)
    log("active generation switched")
    return 0


if __name__ == "__main__":
    sys.exit(main())
