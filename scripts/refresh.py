"""Append-only, verified refresh of Scivity's public model archive.

Run in GitHub Actions with contents:write in this data repository. No website
deployment token, source account, model weights or private API is used.
"""
import argparse
import concurrent.futures
import gzip
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
import time
import urllib.parse
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path

from source_fields import public_card, public_record

REPO = "Scivity/pirateface-mirror-data"
ASSETS = f"https://github.com/{REPO}/releases/download/"
LATEST = f"https://github.com/{REPO}/releases/latest/download/records-manifest.json"
SOURCE = "https://pirateface.co"
SUPPORT = {"license-registry.json.gz": "/api/licenses/registry",
           "licenses.json.gz": "/api/licenses", "repo-policy.json.gz": "/api/repo-policy"}
VOLATILE = {"seed", "leech", "seeded", "downloads", "likes", "updatedDays", "avatarUrl"}


def encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()


def fingerprint(data):
    return {"sha256": hashlib.sha256(data).hexdigest(), "bytes": len(data)}


def gh(*args):
    r = subprocess.run(["gh", *args], capture_output=True, text=True)
    if r.returncode:
        raise RuntimeError(r.stderr.strip() or "GitHub operation failed")
    return r.stdout


def github_api(*args):
    """Respect GitHub Retry-After/reset headers, including secondary limits."""
    for attempt in range(6):
        result = subprocess.run(["gh", "api", "--include", *args], capture_output=True, text=True)
        header, _, body = result.stdout.replace("\r\n", "\n").partition("\n\n")
        if not result.returncode:
            return json.loads(body) if body.strip() else {}
        headers = {line.partition(":")[0].lower(): line.partition(":")[2].strip()
                   for line in header.splitlines()[1:] if ":" in line}
        error = body + result.stderr
        limited = ("rate limit" in error.lower() or "retry-after" in headers
                   or headers.get("x-ratelimit-remaining") == "0")
        if not limited or attempt == 5:
            raise RuntimeError(result.stderr.strip() or "GitHub API request failed")
        delay = 60 * (2 ** attempt)
        if headers.get("retry-after", "").isdigit():
            delay = max(delay, int(headers["retry-after"]))
        if headers.get("x-ratelimit-remaining") == "0":
            delay = max(delay, int(headers.get("x-ratelimit-reset", "0")) - int(time.time()) + 2)
        print(f"GitHub requested a pause; waiting {delay}s before retrying", flush=True)
        time.sleep(delay)
    raise RuntimeError("GitHub retry budget exhausted")


def get(url):
    # Bounded retries/timeouts; 401/403 do not trigger alternate credentials.
    r = subprocess.run(["curl", "--fail", "--silent", "--show-error", "--location",
                        "--proto", "=https", "--proto-redir", "=https", "--max-redirs", "5",
                        "--connect-timeout", "15", "--max-time", "90", "--retry", "2",
                        "--max-filesize", "100000000", url], capture_output=True)
    if r.returncode:
        raise RuntimeError(f"Public data unavailable: {url}")
    return r.stdout


def asset_url(manifest, row, name):
    url = row.get("url") or manifest["baseUrl"] + "/" + name
    if not url.startswith(ASSETS) or ".." in url or "?" in url or "#" in url:
        raise ValueError("Archive asset must belong to this repository's releases")
    return url


def verified(manifest, name, row):
    data = get(asset_url(manifest, row, name))
    if fingerprint(data) != {k: row[k] for k in ("sha256", "bytes")}:
        raise ValueError(f"Saved asset failed SHA-256/size verification: {name}")
    return data


def unpack(data):
    return json.loads(gzip.decompress(data))


def stable(card):
    return {k: v for k, v in public_card(card).items() if k not in VOLATILE}


def merge_cards(old, fresh, inventory):
    """Missing source records are retained, never interpreted as deletion."""
    previous = {r["id"].lower(): r for r in old}
    current = {r["id"].lower(): public_card(r) for r in fresh}
    expected = {r.lower() for r in inventory}
    if not expected or expected - current.keys():
        raise ValueError("Source inventory has missing model cards")
    if len(expected) < len(previous) * 0.9:
        raise ValueError("Source inventory shrank unexpectedly; keeping the published snapshot")
    changed = sorted(k for k in expected if k not in previous or previous[k].get("mirrorSourceUnlisted")
                     or stable(current[k]) != stable(previous[k]))
    merged = {}
    for key in previous.keys() | expected:
        before = previous.get(key, {})
        if key in expected:
            merged[key] = {**before, **current[key], "mirrorSourceUnlisted": False,
                           "mirrorSourceUnavailable": bool(before.get("mirrorSourceUnavailable"))
                           and not before.get("mirrorSourceUnlisted", False)}
        else:
            merged[key] = {**before, "mirrorSourceUnavailable": True, "mirrorSourceUnlisted": True}
    return merged, changed


def discover():
    root = ET.fromstring(get(SOURCE + "/sitemap-index.xml"))
    maps = [node.text for node in root.iter() if node.tag.endswith("loc")
            and node.text and "/models/sitemap/" in node.text]
    if not maps or any(not url.startswith(SOURCE + "/") for url in maps):
        raise ValueError("Invalid source sitemap inventory")
    ids = {}
    def parse(url):
        tree = ET.fromstring(get(url))
        return [urllib.parse.unquote(n.text.removeprefix(SOURCE + "/")) for n in tree.iter()
                if n.tag.endswith("loc") and n.text and n.text.startswith(SOURCE + "/")]
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        for batch in pool.map(parse, maps):
            for repo in batch:
                if re.fullmatch(r"[\w.-]+/[\w.-]+", repo):
                    ids[repo.lower()] = repo
    values = sorted(ids.values())
    batches = [values[i:i + 100] for i in range(0, len(values), 100)]
    def cards(batch):
        rows = json.loads(get(SOURCE + "/api/models/cards?ids=" + ",".join(
            urllib.parse.quote(repo, safe="") for repo in batch)))
        if not isinstance(rows, list):
            raise ValueError("Invalid cards response")
        return rows
    fresh = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        for rows in pool.map(cards, batches):
            fresh.extend(rows)
    return values, fresh


def fetch_records(ids, folder):
    for start in range(0, len(ids), 256):
        batch = ids[start:start + 256]
        lines = []
        for repo in batch:
            path = folder / (hashlib.sha256(repo.lower().encode()).hexdigest() + ".json")
            lines += ["url = " + json.dumps(SOURCE + "/api/models/" + "/".join(
                urllib.parse.quote(part, safe="") for part in repo.split("/"))),
                "output = " + json.dumps(str(path.resolve()))]
        config = folder / "requests.curl"
        config.write_text("\n".join(lines) + "\n")
        result = subprocess.run(["curl", "--parallel", "--parallel-max", "4", "--silent", "--show-error",
            "--location", "--max-redirs", "2", "--proto", "=https", "--proto-redir", "=https",
            "--max-time", "45", "--max-filesize", "50000000", "--retry", "2", "--retry-delay", "2",
            "--retry-max-time", "120", "--write-out", "%{http_code} %{filename_effective}\\n",
            "--config", str(config)], capture_output=True, text=True)
        statuses = {
            line.partition(" ")[2]: line.partition(" ")[0]
            for line in result.stdout.replace("\\n", "\n").splitlines()}
        for repo in batch:
            path = folder / (hashlib.sha256(repo.lower().encode()).hexdigest() + ".json")
            if statuses.get(str(path.resolve())) != "200":
                raise ValueError(f"Source record unavailable: {repo}; previous release retained")
            clean = public_record(json.loads(path.read_bytes()))
            path.unlink()
            if not clean["modelRow"] and not clean["torrent"]:
                raise ValueError(f"Empty source record: {repo}; previous release retained")
            path.write_bytes(gzip.compress(encode(clean), mtime=0))
        print(f"records: {min(start + 256, len(ids))}/{len(ids)} refreshed", flush=True)


def record_counts(record):
    source = ((record or {}).get("modelRow") or {}).get("snapshot") or {}
    torrent = (record or {}).get("torrent") or {}
    return [int(bool(source.get("readme") or torrent.get("readme"))),
            len(source.get("files") or []), len(torrent.get("manifest") or [])]


def update_download(card, record, magnets):
    tor = record.get("torrent") or {}
    digest = tor.get("infohash") or ""
    if tor.get("status") in {"approved", "live"} and re.fullmatch(r"[0-9a-f]{40}", digest):
        magnet = "magnet:?xt=urn:btih:" + digest
        if re.fullmatch(r"[0-9a-f]{64}", tor.get("infohashV2") or ""):
            magnet += "&xt=urn:btmh:1220" + tor["infohashV2"]
        magnet += "&dn=" + urllib.parse.quote(card["id"], safe="")
        entry = {"magnet": magnet, "revision": tor.get("revision", ""), "infohash": digest}
        magnets[card["id"].lower()] = (card["id"], entry)
        card.update(mirrorMagnet=magnet, mirrorInfohash=digest, mirrorRevision=entry["revision"])
    # An upstream withdrawal cannot erase the earlier saved download pointers.
    card["seed"] = tor.get("seeders", card.get("seed", 0))
    card["mirrorSourceUnavailable"] = bool((record.get("modelRow") or {}).get("delistedAt")) or card.get("mirrorSourceUnlisted", False)


def prepare(previous, folder, tag, full=False):
    inventory, fresh = discover()  # Fail before modifying or publishing anything.
    old = unpack(verified(previous, "catalog.json.gz", previous["files"]["catalog.json.gz"]))
    status = json.loads(verified(previous, "status.json", previous["files"]["status.json"]))
    cards, changed = merge_cards(old, fresh, inventory)
    live = {r.lower() for r in inventory}
    selected = sorted(live) if full else changed
    print(f"source: {len(live)} models; preserved: {len(cards)}; records to refresh: {len(selected)}", flush=True)
    raw = folder / "incoming"
    raw.mkdir()
    fetch_records([cards[k]["id"] for k in selected], raw)
    manifest = json.loads(json.dumps(previous))
    manifest["baseUrl"] = ASSETS + tag
    for prefix, row in manifest["shards"].items():
        row["url"] = asset_url(previous, row, f"records-{prefix}.json.gz")
    magnets = {k.lower(): (k, v) for k, v in unpack(verified(
        previous, "magnets.json.gz", previous["files"]["magnets.json.gz"])).items()}
    counts = [status.get(k, 0) for k in ("originalDescriptions", "sourceFileEntries", "torrentFileEntries")]
    groups = {}
    for key in selected:
        groups.setdefault(hashlib.sha256(key.encode()).hexdigest()[:2], []).append(key)
    assets = {}
    for prefix, keys in groups.items():
        row = previous["shards"].get(prefix)
        bucket = unpack(verified(previous, f"records-{prefix}.json.gz", row)) if row else {}
        for key in keys:
            record = unpack((raw / (hashlib.sha256(key.encode()).hexdigest() + ".json")).read_bytes())
            before, after = record_counts(bucket.get(key)), record_counts(record)
            counts = [total + new - old for total, old, new in zip(counts, before, after)]
            bucket[key] = record
            update_download(cards[key], record, magnets)
        data = gzip.compress(encode(dict(sorted(bucket.items()))), mtime=0)
        if row and fingerprint(data) == {k: row[k] for k in ("sha256", "bytes")}:
            continue
        name = f"records-{prefix}.json.gz"
        assets[name] = data
        manifest["shards"][prefix] = {**fingerprint(data), "records": len(bucket),
                                      "url": ASSETS + tag + "/" + name}
    support = {name: json.loads(get(SOURCE + endpoint)) for name, endpoint in SUPPORT.items()}
    registry = support["license-registry.json.gz"]
    accepted = {name for row in registry["rows"] if row.get("class") == "accept_first"
                for name in [row["id"], *row.get("hfNames", [])]}
    overrides = {row["repoId"].lower(): row["license"] for row in registry.get("repoLicenses", [])}
    for key, card in cards.items():
        card["mirrorTermsRequired"] = overrides.get(key, card.get("license")) in accepted
    now = datetime.now(timezone.utc).isoformat()
    status.update(capturedAt=now, sourceIds=len(cards), cards=len(cards), modelRecords=len(cards),
                  expectedModelRecords=len(cards), missingCards=0, missingModelRecords=0,
                  liveSourceIds=len(live), retainedUnlistedModels=len(cards.keys() - live),
                  magnets=len(magnets), originalDescriptions=counts[0], sourceFileEntries=counts[1],
                  torrentFileEntries=counts[2], automaticRefreshHours=6, refreshedRecords=len(selected),
                  lastFullScanAt=now if full else status.get("lastFullScanAt", status["capturedAt"]),
                  previousSnapshot=previous["baseUrl"], refreshMode="full" if full else "incremental")
    if sum(row["records"] for row in manifest["shards"].values()) != len(cards):
        raise ValueError("Record coverage mismatch; previous release retained")
    payloads = {"catalog.json.gz": gzip.compress(encode(sorted(cards.values(), key=lambda r: (-r.get("downloads", 0), r["id"]))), mtime=0),
                "magnets.json.gz": gzip.compress(encode({repo: entry for repo, entry in magnets.values()}), mtime=0),
                "status.json": encode(status)}
    payloads.update({name: gzip.compress(encode(value), mtime=0) for name, value in support.items()})
    for name, row in manifest["files"].items():
        row["url"] = asset_url(previous, row, name)
    for name, data in payloads.items():
        before = previous["files"].get(name)
        if before and fingerprint(data) == {k: before[k] for k in ("sha256", "bytes")}:
            continue
        row = {**fingerprint(data), "url": ASSETS + tag + "/" + name}
        if name in SUPPORT:
            row["path"] = "responses/" + hashlib.sha256(SUPPORT[name].encode()).hexdigest() + ".json.gz"
        manifest["files"][name] = row
        assets[name] = data
    # Every referenced old asset remains pinned to its original immutable release.
    assets["records-manifest.json"] = encode(manifest)
    for name, data in assets.items():
        (folder / name).write_bytes(data)
    return manifest, status, assets


def publish(folder, tag, status, assets):
    body = {"tag_name": tag, "name": f"Model records · {tag}", "draft": True,
            "body": f"Verified automatic snapshot: {status['cards']:,} retained models; "
                    f"{status['refreshedRecords']:,} source records refreshed. Previous releases are retained. "
                    "No weights or private account data. Unchanged assets remain in their original releases."}
    request = folder / "release.json"
    request.write_bytes(encode(body))
    release = github_api(f"repos/{REPO}/releases", "--method", "POST", "--input", str(request))
    try:
        upload = release["upload_url"].split("{", 1)[0]
        if not upload.startswith(f"https://uploads.github.com/repos/{REPO}/releases/"):
            raise ValueError("Unexpected GitHub release upload destination")
        for number, name in enumerate(assets, 1):
            # Mutative requests are serial, spaced by at least two seconds.
            # This also avoids partially uploaded concurrent batches on retry.
            time.sleep(2)
            github_api(upload + "?" + urllib.parse.urlencode({"name": name}), "--method", "POST",
                       "--header", "Content-Type: application/octet-stream", "--input", str(folder / name))
            if number % 20 == 0 or number == len(assets):
                print(f"uploaded {number}/{len(assets)} assets", flush=True)
        pages = json.loads(gh("api", "--paginate", "--slurp", f"repos/{REPO}/releases/{release['id']}/assets?per_page=100"))
        uploaded = {row["name"]: row for page in pages for row in page}
        if set(uploaded) != set(assets) or any(uploaded[name].get("digest") != "sha256:" + fingerprint(data)["sha256"]
            or uploaded[name]["size"] != len(data) for name, data in assets.items()):
            raise ValueError("Uploaded archive fingerprint mismatch")
        request.write_bytes(encode({"draft": False, "make_latest": "true"}))
        time.sleep(2)
        github_api(f"repos/{REPO}/releases/{release['id']}", "--method", "PATCH", "--input", str(request))
        print(f"Published {ASSETS}{tag}", flush=True)
    except Exception:
        # Keep the draft for diagnosis. It never becomes releases/latest.
        print("Refresh failed; previous public release is unchanged. Draft retained.", flush=True)
        raise


def publish_edge(folder, tag):
    """Copy the verified generation to Cloudflare R2 + D1 for serving.

    GitHub Releases remain the archive of record; the edge copy is what makes
    an individual model page cost one small shard instead of the whole catalogue.
    """
    if not os.environ.get("CLOUDFLARE_API_TOKEN"):
        print("Cloudflare publication is not configured; skipping the edge copy.", flush=True)
        return
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import publish_cloudflare
    publish_cloudflare.main([
        "--data", str(folder),
        "--tag", tag,
        "--download-base", f"https://data.scivity.org/gen/{tag}",
        "--schema", str(Path(__file__).resolve().parent / "d1_schema.sql"),
    ])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--full", action="store_true", help="Re-read every live original README/file record")
    parser.add_argument("--dry-run", action="store_true", help="Collect/validate but do not create a release")
    args = parser.parse_args()
    previous = json.loads(get(LATEST))
    if not previous.get("shards") or not previous.get("files"):
        raise ValueError("No valid previous snapshot; refusing an empty bootstrap")
    tag = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H%M%SZ") + ("-" + os.environ["GITHUB_RUN_ID"] if os.environ.get("GITHUB_RUN_ID") else "")
    with tempfile.TemporaryDirectory(prefix="model-refresh-") as temp:
        folder = Path(temp)
        manifest, status, assets = prepare(previous, folder, tag, args.full)
        if not args.dry_run:
            publish(folder, tag, status, assets)
            publish_edge(folder, tag)
        print(json.dumps(status), flush=True)
