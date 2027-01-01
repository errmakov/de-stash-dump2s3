"""End-to-end tests: run the script with stubbed mysql, mysqldump, aws and boto3.

Run with: python3 -m unittest discover tests
"""
import gzip
import os
import resource
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parent.parent / "de-stash-dump2s3.py"
MB = 1024 * 1024
# The only system programs the script and the stubs see, so installed database clients don't interfere
SYSTEM_TOOLS = ["sh", "cat", "head", "basename", "dirname", "stat", "cp", "gzip"]

MYSQL_STUB = """#!/bin/sh
[ -n "$FAIL_MYSQL" ] && { echo "mysql: access denied" >&2; exit 1; }
printf 'Database\\ninformation_schema\\n'
for db in $DATABASES; do echo "$db"; done
"""

MYSQLDUMP_STUB = """#!/bin/sh
for db in "$@"; do :; done
echo "$@" >> "$WORK/dump_args"
echo "-- dump of $db"
[ -n "$DUMP_MB" ] && head -c "${DUMP_MB}M" /dev/zero
[ "$db" = "$FAIL_DUMP" ] && { echo "mysqldump: lost connection" >&2; exit 2; }
exit 0
"""

GZIP_FAIL_STUB = """#!/bin/sh
cat > /dev/null
echo "gzip: no space left" >&2
exit 1
"""

AWS_STUB = """#!/bin/sh
name=$(basename "$3")
[ "$name" = "$FAIL_UPLOAD.sql.gz" ] && { echo "upload failed" >&2; exit 1; }
stat -c %a "$(dirname "$3")" >> "$WORK/dir_modes"
cp "$3" "$WORK/uploads/$name"
"""

BOTO3_STUB = """import os

class Client:
    def list_objects_v2(self, Prefix, **kwargs):
        key = "databases/2000-01-02/03-15/db.sql.gz"
        return {"Contents": [{"Key": key}] if key.startswith(Prefix) else []}

    def delete_objects(self, **kwargs):
        open(os.environ["WORK"] + "/retention_ran", "w").close()

class Session:
    def __init__(self, **kwargs):
        pass

    def client(self, name):
        return Client()
"""


class Dump2S3Test(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.work = Path(tmp.name)
        (self.work / "bin").mkdir()
        (self.work / "uploads").mkdir()
        for tool in SYSTEM_TOOLS:
            (self.work / "bin" / tool).symlink_to(shutil.which(tool))
        (self.work / "boto3.py").write_text(BOTO3_STUB)
        self.stub("mysql", MYSQL_STUB)
        self.stub("mysqldump", MYSQLDUMP_STUB)
        self.stub("aws", AWS_STUB)

    def stub(self, name, body):
        path = self.work / "bin" / name
        path.unlink(missing_ok=True)
        path.write_text(body)
        path.chmod(0o755)

    def run_script(self, memory_limit=None, **env):
        def limit_memory():
            if memory_limit:
                resource.setrlimit(resource.RLIMIT_AS, (memory_limit, memory_limit))

        return subprocess.run(
            [sys.executable, str(SCRIPT), "-o", "-b", "bucket", "-p", "profile"],
            capture_output=True, text=True, timeout=120, preexec_fn=limit_memory,
            env={
                **os.environ,
                "PATH": f"{self.work}/bin",
                "PYTHONPATH": str(self.work),
                "WORK": str(self.work),
                "DATABASES": "db_one db_two",
                **env,
            },
        )

    def uploads(self):
        return sorted(p.name for p in (self.work / "uploads").iterdir())

    def retention_ran(self):
        return (self.work / "retention_ran").exists()

    def assert_failed(self, result, message):
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(message, result.stderr)
        self.assertNotIn("Well done", result.stdout)
        self.assertFalse(self.retention_ran(), "old backups must be kept after a failure")

    def test_uploads_every_database_and_applies_retention(self):
        result = self.run_script()

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(), "Well done for bucket/databases")
        self.assertEqual(self.uploads(), ["db_one.sql.gz", "db_two.sql.gz"])
        dump = gzip.decompress((self.work / "uploads/db_one.sql.gz").read_bytes())
        self.assertEqual(dump, b"-- dump of db_one\n")
        self.assertTrue(self.retention_ran())

    def test_prefers_mariadb_program_names(self):
        self.stub("mariadb", MYSQL_STUB)
        self.stub("mariadb-dump", MYSQLDUMP_STUB)
        for old_name in ("mysql", "mysqldump"):
            self.stub(old_name, '#!/bin/sh\necho "Deprecated program name" >&2\nexit 1\n')

        result = self.run_script()

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stderr, "")
        self.assertEqual(self.uploads(), ["db_one.sql.gz", "db_two.sql.gz"])

    def test_dumps_without_locking_tables(self):
        self.run_script()

        for line in (self.work / "dump_args").read_text().splitlines():
            self.assertIn("--single-transaction", line)

    def test_local_dumps_are_private_and_removed(self):
        tmp = self.work / "tmp"
        tmp.mkdir()

        self.run_script(TMPDIR=str(tmp), FAIL_DUMP="db_one")

        self.assertEqual((self.work / "dir_modes").read_text().split(), ["700"])
        self.assertEqual(list(tmp.iterdir()), [])

    def test_dump_larger_than_memory_limit_succeeds(self):
        result = self.run_script(memory_limit=200 * MB, DATABASES="big", DUMP_MB="300")

        self.assertEqual(result.returncode, 0, result.stderr[-500:])
        self.assertEqual(self.uploads(), ["big.sql.gz"])

    def test_failed_dump_is_not_uploaded_but_others_are(self):
        result = self.run_script(FAIL_DUMP="db_one")

        self.assert_failed(result, "db_one")
        self.assertEqual(self.uploads(), ["db_two.sql.gz"])

    def test_failed_compression_is_not_uploaded(self):
        self.stub("gzip", GZIP_FAIL_STUB)

        result = self.run_script()

        self.assert_failed(result, "db_one")
        self.assertEqual(self.uploads(), [])

    def test_failed_upload_keeps_old_backups(self):
        result = self.run_script(FAIL_UPLOAD="db_one")

        self.assert_failed(result, "upload failed")
        self.assertEqual(self.uploads(), ["db_two.sql.gz"])

    def test_failure_to_list_databases_is_reported(self):
        self.assert_failed(self.run_script(FAIL_MYSQL="1"), "access denied")

    def test_empty_database_list_is_reported(self):
        self.assert_failed(self.run_script(DATABASES=""), "no databases")


if __name__ == "__main__":
    unittest.main()
