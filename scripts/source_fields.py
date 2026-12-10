"""Public-field allowlists shared with Scivity's original capture. No account/review data."""

def public_card(raw):
    fields = {"id", "author", "name", "task", "license", "params", "paramLabel", "activeParams",
              "activeParamLabel", "sizeBytes", "sizeLabel", "repoBytes", "format", "downloads",
              "likes", "revision", "updatedDays", "type", "hfBacked", "direct", "baseModel",
              "seed", "leech", "seeded", "avatarUrl"}
    return {key: value for key, value in raw.items() if key in fields}

def public_record(raw):
    row_fields = {"repoId", "snapshot", "source", "revision", "license", "firstSeenAt", "observedAt",
                  "task", "type", "format", "params", "activeParams", "sizeBytes", "repoBytes",
                  "downloads", "likes", "hfUpdatedAt", "hfBacked", "hfCheckedAt", "delistedAt",
                  "delistReason", "directListedAt", "parentRepoId", "parentRelation"}
    torrent_fields = {"repoId", "revision", "infohash", "infohashV2", "magnet", "webSeeds", "sizeBytes",
                      "fileCount", "hfBacked", "license", "manifest", "readme", "itemCount", "reviewedAt",
                      "createdAt", "updatedAt", "supersededAt", "source", "status", "kind", "seeders",
                      "trackerSeeders", "dhtSeeders", "leechers"}
    snapshot_fields = {"id", "name", "seed", "task", "type", "files", "gated", "leech", "likes", "author",
                       "format", "params", "readme", "seeded", "license", "licenseName", "disabled", "hfBacked",
                       "revision", "avatarUrl", "downloads", "precision", "quantized", "repoBytes", "sizeBytes",
                       "sizeLabel", "paramLabel", "updatedDays", "weightFiles", "activeParams", "activeParamLabel"}
    row = {k: v for k, v in (raw.get("modelRow") or {}).items() if k in row_fields} or None
    torrent = {k: v for k, v in (raw.get("torrent") or {}).items() if k in torrent_fields} or None
    if row and isinstance(row.get("snapshot"), dict):
        row["snapshot"] = {k: v for k, v in row["snapshot"].items() if k in snapshot_fields}
        row["snapshot"]["files"] = [{k: v for k, v in file.items() if k in
            {"path", "size", "sha256", "sizeLabel", "webSeedUrl", "selectIndex"}}
            for file in row["snapshot"].get("files", [])]
    if torrent and isinstance(torrent.get("manifest"), list):
        torrent["manifest"] = [{k: v for k, v in file.items() if k in {"path", "sha256", "size"}}
                               for file in torrent["manifest"]]
    launch = {k: v for k, v in (raw.get("launch") or {}).items() if k in {"repoId", "launchedAt"}} or None
    return {"modelRow": row, "torrent": torrent, "launch": launch, "lastTrackerScrape": raw.get("lastTrackerScrape") if isinstance(raw.get("lastTrackerScrape"), str) else None}
