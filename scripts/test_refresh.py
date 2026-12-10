import gzip
import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import refresh as r


class RefreshTests(unittest.TestCase):
    def card(self, name="old", revision="a"):
        return {"id": "test/" + name, "name": name, "author": "test", "revision": revision,
                "license": "mit", "downloads": 12, "mirrorMagnet": "saved"}

    def test_metadata_refresh_retains_removed_models_and_downloads(self):
        old = [self.card(str(i)) for i in range(10)]
        fresh = [{**c, "downloads": 99} for c in old[1:]]
        merged, changed = r.merge_cards(old, fresh, [c["id"] for c in fresh])
        self.assertEqual(len(merged), 10)
        self.assertTrue(merged["test/0"]["mirrorSourceUnavailable"])
        self.assertEqual(merged["test/0"]["mirrorMagnet"], "saved")
        self.assertEqual(merged["test/1"]["downloads"], 99)
        self.assertEqual(changed, [])

    def test_revision_and_new_model_schedule_original_record_updates(self):
        old = [self.card()]
        fresh = [self.card(revision="b"), self.card("new")]
        merged, changed = r.merge_cards(old, fresh, [c["id"] for c in fresh])
        self.assertEqual(changed, ["test/new", "test/old"])
        self.assertEqual(merged["test/old"]["revision"], "b")

    def test_empty_partial_or_massively_shrunk_inventory_is_rejected(self):
        for fresh, ids in [([], []), ([], ["test/old"]), ([self.card()], ["test/old"])]:
            with self.subTest(ids=ids), self.assertRaises(ValueError):
                r.merge_cards([self.card(str(i)) for i in range(10)], fresh, ids)

    def test_unchanged_assets_reference_prior_release_and_bad_hash_is_rejected(self):
        data = b"preserved"
        previous = {"baseUrl": r.ASSETS + "old"}
        row = r.fingerprint(data)
        self.assertEqual(r.asset_url(previous, row, "records-00.json.gz"), r.ASSETS + "old/records-00.json.gz")
        row["url"] = r.ASSETS + "older/records-00.json.gz"
        self.assertEqual(r.asset_url(previous, row, "records-00.json.gz"), row["url"])
        with patch.object(r, "get", return_value=b"corrupt"), self.assertRaises(ValueError):
            r.verified(previous, "records-00.json.gz", row)
        with self.assertRaises(ValueError):
            r.asset_url(previous, {"url": "https://pirateface.co/replacement"}, "x")

    def test_private_fields_never_enter_preserved_records(self):
        clean = r.public_record({"modelRow": {"repoId": "test/old", "reviewedBy": "private", "snapshot": {
            "readme": "original", "privateFutureField": "private", "files": [{"path": "w", "internalToken": "private"}]}},
            "torrent": {"infohash": "a" * 40, "evidence": "private", "submittedBy": "private"}})
        self.assertNotIn("private", json.dumps(clean))
        self.assertEqual(clean["modelRow"]["snapshot"]["readme"], "original")

    def test_source_outage_cannot_create_or_publish_a_release(self):
        with tempfile.TemporaryDirectory() as folder, patch.object(r, "discover", side_effect=RuntimeError("source down")), patch.object(r, "gh") as gh:
            with self.assertRaises(RuntimeError):
                r.prepare({}, Path(folder), "new")
            gh.assert_not_called()

    def test_failed_upload_never_promotes_draft_to_latest(self):
        with tempfile.TemporaryDirectory() as folder:
            target = Path(folder)
            (target / "records-manifest.json").write_bytes(b"data")
            calls = []
            def api(*args):
                calls.append(args)
                if not args[0].startswith("https://uploads.github.com/"):
                    return {"id": 12, "upload_url": f"https://uploads.github.com/repos/{r.REPO}/releases/12/assets{{?name,label}}"}
                raise RuntimeError("upload failed")
            with patch.object(r, "github_api", side_effect=api), patch.object(r.time, "sleep"):
                with self.assertRaises(RuntimeError):
                    r.publish(target, "new", {"cards": 10, "refreshedRecords": 2}, {"records-manifest.json": b"data"})
            self.assertFalse(any("PATCH" in call for call in calls))

    def test_rate_limit_waits_for_retry_after_instead_of_retrying_immediately(self):
        from subprocess import CompletedProcess
        limited = CompletedProcess([], 1, 'HTTP/2.0 403 Forbidden\nRetry-After: 120\n\n{"message":"secondary rate limit"}', 'HTTP 403')
        success = CompletedProcess([], 0, 'HTTP/2.0 201 Created\nContent-Type: application/json\n\n{"id":1}', '')
        with patch.object(r.subprocess, "run", side_effect=[limited, success]), patch.object(r.time, "sleep") as sleep:
            self.assertEqual(r.github_api("example"), {"id": 1})
            sleep.assert_called_once_with(120)

    def test_uploads_are_serial_and_paced_before_verified_publication(self):
        assets = {"a.json": b"a", "b.json": b"b"}
        uploaded = [{"name": name, "size": len(data), "digest": "sha256:" + r.fingerprint(data)["sha256"]} for name, data in assets.items()]
        calls = []
        def api(*args):
            calls.append(args)
            return {"id": 12, "upload_url": f"https://uploads.github.com/repos/{r.REPO}/releases/12/assets{{?name,label}}"}
        with tempfile.TemporaryDirectory() as folder, patch.object(r, "github_api", side_effect=api), patch.object(r, "gh", return_value=json.dumps([uploaded])), patch.object(r.time, "sleep") as sleep:
            r.publish(Path(folder), "new", {"cards": 2, "refreshedRecords": 2}, assets)
            self.assertEqual(sleep.call_args_list, [unittest.mock.call(2)] * 3)
            self.assertEqual(len([c for c in calls if c[0].startswith("https://uploads.github.com/")]), 2)
            self.assertIn("PATCH", calls[-1])

    def test_full_scan_updates_readme_without_revision_change_and_preserves_counts(self):
        card = self.card()
        record = {"modelRow": {"snapshot": {"readme": "old", "files": [{"path": "w"}]}}, "torrent": None}
        prefix = hashlib.sha256(card["id"].encode()).hexdigest()[:2]
        status = {"capturedAt": "2026-12-10T00:00:00+00:00", "cards": 1, "originalDescriptions": 1,
                  "sourceFileEntries": 1, "torrentFileEntries": 0}
        payloads = {"catalog.json.gz": gzip.compress(r.encode([card]), mtime=0),
                    "magnets.json.gz": gzip.compress(r.encode({}), mtime=0), "status.json": r.encode(status),
                    f"records-{prefix}.json.gz": gzip.compress(r.encode({card["id"]: record}), mtime=0)}
        previous = {"baseUrl": r.ASSETS + "old", "files": {k: r.fingerprint(v) for k, v in payloads.items() if not k.startswith("records-")},
                    "shards": {prefix: {**r.fingerprint(payloads[f"records-{prefix}.json.gz"]), "records": 1}}}
        support = {r.SOURCE + path: r.encode({"rows": [], "repoLicenses": []}) for path in r.SUPPORT.values()}
        def get(url):
            return support[url] if url in support else payloads[url.rsplit("/", 1)[1]]
        def fetch(ids, folder):
            self.assertEqual(ids, [card["id"]])
            new = {"modelRow": {"snapshot": {"readme": "updated without a revision", "files": [{"path": "w"}, {"path": "config"}]}}, "torrent": None}
            (folder / (hashlib.sha256(card["id"].encode()).hexdigest() + ".json")).write_bytes(gzip.compress(r.encode(new), mtime=0))
        with tempfile.TemporaryDirectory() as folder, patch.object(r, "get", side_effect=get), patch.object(r, "discover", return_value=([card["id"]], [card])), patch.object(r, "fetch_records", side_effect=fetch):
            manifest, result, assets = r.prepare(previous, Path(folder), "new", full=True)
            self.assertEqual(result["refreshedRecords"], 1)
            self.assertEqual(result["sourceFileEntries"], 2)
            self.assertEqual(result["originalDescriptions"], 1)
            self.assertEqual(result["lastFullScanAt"], result["capturedAt"])
            self.assertEqual(manifest["shards"][prefix]["records"], 1)
            updated = r.unpack(assets[f"records-{prefix}.json.gz"])[card["id"]]
            self.assertEqual(updated["modelRow"]["snapshot"]["readme"], "updated without a revision")


if __name__ == "__main__":
    unittest.main()
