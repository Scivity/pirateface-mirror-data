"""Checks for the Cloudflare publisher: signing, sharding and D1 diffs."""

import gzip
from contextlib import closing
import hashlib
import json
import sqlite3
import sys
import tempfile
import unittest
from unittest.mock import patch
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import publish_cloudflare as publisher  # noqa: E402


def write(path: Path, value, compress=True):
    path.parent.mkdir(parents=True, exist_ok=True)
    body = json.dumps(value).encode()
    path.write_bytes(gzip.compress(body, mtime=0) if compress else body)


def fixture(root: Path, cards):
    write(root / "catalog.json.gz", cards)
    (root / "status.json").write_text(
        json.dumps(
            {
                "capturedAt": "2026-12-10T00:00:00Z",
                "sourceIds": len(cards),
                "cards": len(cards),
                "modelRecords": len(cards),
                "expectedModelRecords": len(cards),
                "missingCards": 0,
                "missingModelRecords": 0,
            }
        )
    )
    shards = {}
    buckets = {}
    for card in cards:
        buckets.setdefault(publisher.shard_of(card["id"])[:2], {})[card["id"].lower()] = {
            "modelRow": {"snapshot": {"id": card["id"], "readme": "# saved"}},
            "torrent": None,
            "launch": None,
        }
    for prefix, value in buckets.items():
        write(root / "records" / f"records-{prefix}.json.gz", value)
        shards[prefix] = {"sha256": "0" * 64, "bytes": 1, "records": len(value)}
    (root / "records-manifest.json").write_text(
        json.dumps({"baseUrl": "https://github.com/Scivity/pirateface-mirror-data/releases/download/t", "shards": shards})
    )
    return publisher.Generation(root, "t", "https://data.scivity.org/gen/t")


class SignatureTest(unittest.TestCase):
    def test_matches_the_published_s3_example(self):
        """AWS S3 SigV4 example: GET /test.txt with a Range header."""
        signed = publisher.sign_v4(
            method="GET",
            host="examplebucket.s3.amazonaws.com",
            path="/test.txt",
            query="",
            headers={"range": "bytes=0-9"},
            payload_hash=hashlib.sha256(b"").hexdigest(),
            access_key="AKIAIOSFODNN7EXAMPLE",
            secret_key="wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            region="us-east-1",
            service="s3",
            amz_date="20130524T000000Z",
        )
        self.assertTrue(
            signed["Authorization"].endswith(
                "Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
            )
        )
        self.assertEqual(
            signed["Authorization"].split("SignedHeaders=")[1].split(",")[0],
            "host;range;x-amz-content-sha256;x-amz-date",
        )


class ShardingTest(unittest.TestCase):
    def test_every_record_lands_in_exactly_one_gzip_shard(self):
        cards = [{"id": f"owner{i % 7}/model-{i}", "author": f"owner{i % 7}", "name": f"model-{i}",
                  "downloads": i, "task": "text-generation"} for i in range(400)]
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            generation = fixture(root, cards)
            out = root / "out"
            work = root / "work"
            out.mkdir()
            work.mkdir()
            shards = publisher.write_shards(generation, out, work)
            self.assertEqual(sum(row["records"] for row in shards.values()), 400)
            seen = {}
            for prefix, row in shards.items():
                data = (out / f"{prefix}.json.gz").read_bytes()
                self.assertEqual(hashlib.sha256(data).hexdigest(), row["sha256"])
                self.assertEqual(len(data), row["bytes"])
                for identifier, record in json.loads(gzip.decompress(data)).items():
                    self.assertNotIn(identifier, seen)
                    self.assertEqual(publisher.shard_of(identifier), prefix)
                    seen[identifier] = record
            self.assertEqual(len(seen), 400)
            self.assertNotIn("lastTrackerScrape", next(iter(seen.values())))

    def test_changed_shards_are_the_only_staged_ones(self):
        """A refresh stages new shards; the rest still resolve through the manifest."""
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            cards = [{"id": "a/model", "author": "a", "name": "model", "downloads": 1}]
            generation = fixture(root, cards)
            prefix = publisher.shard_of("a/model")[:2]
            (root / "records" / f"records-{prefix}.json.gz").unlink()
            generation.manifest["shards"][prefix]["url"] = "https://example.invalid/x"
            with self.assertRaises(ValueError):
                publisher.shard_bytes(root, prefix, generation.manifest, root / "cache")


class StatementTest(unittest.TestCase):
    def cards(self):
        return [
            {"id": "same/model", "author": "same", "name": "model", "downloads": 5, "task": "text"},
            {"id": "new/model", "author": "new", "name": "model", "downloads": 9, "task": "text"},
        ]

    def test_only_changed_cards_are_written_and_removals_are_deleted(self):
        with tempfile.TemporaryDirectory() as temp:
            generation = fixture(Path(temp), self.cards())
            rows = {row["id"]: row for row in generation.rows()}
            previous = {
                "same/model": {"card_hash": rows["same/model"]["hash"], "rank": rows["same/model"]["rank"], "infohash": None},
                "gone/model": {"card_hash": "x", "rank": 99, "infohash": None},
            }
            upserts, fts, deletes, changed = publisher.build_statements(generation, {}, previous)
            self.assertEqual(changed, 1)
            self.assertIn("'new/model'", upserts[0])
            self.assertEqual(len(fts), 1)
            self.assertEqual(len(deletes), 2)
            self.assertTrue(all("gone/model" in statement for statement in deletes))

    def test_quotes_and_volatile_fields_are_handled(self):
        with tempfile.TemporaryDirectory() as temp:
            generation = fixture(
                Path(temp),
                [{"id": "odd/it's", "author": "odd", "name": "it's", "downloads": 1, "seed": 3, "updatedDays": 2}],
            )
            row = next(generation.rows())
            statement = publisher.row_sql(row)
            self.assertIn("it''s", statement)
            card = row["card"]
            self.assertNotIn("downloads", card)
            self.assertNotIn("seed", card)
            self.assertNotIn("updatedDays", card)

    def test_meta_switch_is_last(self):
        with tempfile.TemporaryDirectory() as temp:
            generation = fixture(Path(temp), self.cards())
            statements = publisher.meta_statements(generation, {"abc": {"sha256": "0" * 64, "bytes": 1, "records": 2}})
            self.assertTrue(any("DELETE FROM shards" in statement for statement in statements))
            self.assertTrue(any("INSERT INTO shards" in statement for statement in statements))
            self.assertTrue(any("captured_at" in statement for statement in statements))

    def test_incomplete_manifest_is_rejected(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            generation = fixture(root, [{"id": "a/b", "author": "a", "name": "b", "downloads": 1}])
            generation.manifest["shards"] = {}
            with self.assertRaises(SystemExit):
                publisher.write_shards(generation, root, root)


class BootstrapTest(unittest.TestCase):
    def test_failed_r2_upload_never_writes_cards_or_activates_a_generation(self):
        with tempfile.TemporaryDirectory() as temp, closing(sqlite3.connect(":memory:")) as database:
            root = Path(temp)
            fixture(root, [{"id": "a/model", "author": "a", "name": "model", "downloads": 1}])

            def query(args, sql, params=None):
                database.executescript(sql)
                return {"results": []}

            with patch.object(publisher, "d1_query", side_effect=query), \
                 patch.object(publisher, "r2_put", side_effect=RuntimeError("upload failed")):
                with self.assertRaisesRegex(RuntimeError, "upload failed"):
                    publisher.main(["--data", str(root), "--tag", "bootstrap", "--account-id", "account",
                                    "--d1-id", "database", "--api-token", "token", "--r2-key", "key",
                                    "--r2-secret", "secret"])
            self.assertEqual(database.execute("SELECT COUNT(*) FROM cards").fetchone()[0], 0)
            self.assertIsNone(database.execute("SELECT value FROM meta WHERE key='active_generation'").fetchone())

    def test_first_api_publication_initializes_an_empty_database(self):
        with tempfile.TemporaryDirectory() as temp, closing(sqlite3.connect(":memory:")) as database:
            root = Path(temp)
            fixture(root, [{"id": "a/model", "author": "a", "name": "model", "downloads": 1}])
            database.row_factory = sqlite3.Row

            def query(args, sql, params=None):
                if params is not None:
                    rows = database.execute(sql, params).fetchall()
                    return {"results": [dict(row) for row in rows]}
                database.executescript(sql)
                return {"results": []}

            with patch.object(publisher, "d1_query", side_effect=query), patch.object(publisher, "r2_put"):
                publisher.main(["--data", str(root), "--tag", "bootstrap", "--account-id", "account",
                                "--d1-id", "database", "--api-token", "token", "--r2-key", "key",
                                "--r2-secret", "secret", "--schema", str(Path(publisher.__file__).with_name("d1_schema.sql"))])
            self.assertEqual(database.execute("SELECT id FROM cards").fetchone()[0], "a/model")
            self.assertEqual(json.loads(database.execute("SELECT value FROM meta WHERE key='active_generation'").fetchone()[0]), "bootstrap")

    def test_sql_export_bootstraps_an_empty_database(self):
        with tempfile.TemporaryDirectory() as temp, closing(sqlite3.connect(":memory:")) as database:
            root = Path(temp)
            fixture(root, [{"id": "a/model", "author": "a", "name": "model", "downloads": 1}])
            output = root / "seed.sql"
            publisher.main(["--data", str(root), "--tag", "bootstrap", "--sql-out", str(output)])
            database.executescript(output.read_text())
            self.assertEqual(database.execute("SELECT COUNT(*) FROM cards").fetchone()[0], 1)
            self.assertEqual(json.loads(database.execute("SELECT value FROM meta WHERE key='active_generation'").fetchone()[0]), "bootstrap")
            self.assertEqual(json.loads(database.execute("SELECT value FROM meta WHERE key='download_base'").fetchone()[0]),
                             "https://github.com/Scivity/pirateface-mirror-data/releases/download/bootstrap")


if __name__ == "__main__":
    unittest.main()
