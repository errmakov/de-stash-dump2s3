#!/usr/bin/env python3

import os
import subprocess
import boto3
from datetime import datetime, timedelta, timezone
import re
import argparse
import sys
import shutil
import tempfile

# Save days function
def generate_daily(input_date):
    date_format = "%Y-%m-%d"
    input_date = datetime.strptime(input_date, date_format)
    last_7_days = [(input_date - timedelta(days=i)).strftime(date_format) for i in range(7)]
    return last_7_days

def generate_weekly(input_date):
    date_format = "%Y-%m-%d"
    input_date = datetime.strptime(input_date, date_format) - timedelta(days=1)
    specific_days = [22, 15, 8, 1]
    result_days = []
    dc = 0
    while len(result_days) < 4:
        temp_date = input_date - timedelta(days=dc)
        if temp_date.day in specific_days:
            result_days.append(datetime.strftime(temp_date, date_format))
        dc += 1
    return result_days

def generate_monthly(input_date):
    date_format = "%Y-%m-%d"
    months = []
    input_date = datetime.strptime(input_date, date_format) - timedelta(days=1)
    temp_date = input_date.replace(day=1)
    months.append(temp_date.strftime("%Y-%m-%d"))

    while len(months) < 3:
        previous_month = temp_date.month - 1 if temp_date.month > 1 else 12
        previous_year = temp_date.year if temp_date.month > 1 else temp_date.year - 1
        temp_date = temp_date.replace(month=previous_month, year=previous_year)
        months.append(temp_date.strftime("%Y-%m-%d"))
    return months

def save_days(input_date):
    daily = generate_daily(input_date)
    weekly = generate_weekly(daily[-1])
    monthly = generate_monthly(weekly[-1])
    return daily + weekly + monthly

# Function to list folders in S3
def list_s3_folders(bucket_name, prefix, s3_client):
    folders = set()
    continuation_token = None

    while True:
        if continuation_token:
            response = s3_client.list_objects_v2(
                Bucket=bucket_name,
                Prefix=prefix,
                ContinuationToken=continuation_token
            )
        else:
            response = s3_client.list_objects_v2(
                Bucket=bucket_name,
                Prefix=prefix
            )

        for content in response.get('Contents', []):
            match = re.match(rf'^{prefix}/(\d{{4}}-\d{{2}}-\d{{2}})/', content['Key'])
            if match:
                folders.add(match.group(1))

        if response.get('IsTruncated'):
            continuation_token = response.get('NextContinuationToken')
        else:
            break

    folders = sorted(folders)
    return folders

# MariaDB renamed its programs and warns about the old names; MySQL has only the old ones
def client_program(mariadb_name, mysql_name):
    return mariadb_name if shutil.which(mariadb_name) else mysql_name

# Dump a database into a gzip file, streaming so memory use doesn't grow with database size
def dump_database(db, path, user):
    dump_cmd = [client_program("mariadb-dump", "mysqldump"), "-u", user, "--single-transaction", "--databases", db]
    with open(path, "wb") as f:
        with subprocess.Popen(dump_cmd, stdout=subprocess.PIPE) as dump:
            with subprocess.Popen(["gzip"], stdin=dump.stdout, stdout=f) as compress:
                # Leave gzip as the only reader, so mysqldump stops if gzip dies
                dump.stdout.close()
    if dump.returncode != 0 or compress.returncode != 0:
        sys.stderr.write(
            f"Dump of {db} failed, not uploaded "
            f"({dump_cmd[0]} exit code {dump.returncode}, gzip exit code {compress.returncode})\n"
        )
        return False
    return True

# Parse command-line arguments
parser = argparse.ArgumentParser(
    description="Backup MySQL/MariaDB databases to AWS S3 with retention policy.",
    epilog="""
Examples:
  ./de-stash-dump2s3.py --bucket my-backup-bucket --profile myprofile
    Basic usage with required bucket name and profile.

  ./de-stash-dump2s3.py --bucket my-backup-bucket --profile myprofile --output
    Specify output message on success.

  ./de-stash-dump2s3.py --bucket my-backup-bucket --profile myprofile --user myuser
    Set a different MySQL user.

  ./de-stash-dump2s3.py --bucket my-backup-bucket --profile myprofile --exclude "information_schema performance_schema mysql sys test_db"
    Exclude specific databases.
""",
    formatter_class=argparse.RawTextHelpFormatter
)

parser.add_argument("-o", "--output", action="store_true", help="Output success message if exit code 0.")
parser.add_argument("-b", "--bucket", required=True, help="Destination S3 bucket.")
parser.add_argument("-d", "--dest", default="databases", help="Destination folder in the bucket (default: databases).")
parser.add_argument("-p", "--profile", required=True, help="AWS profile to use (required).")
parser.add_argument("-u", "--user", default="root", help="MySQL/MariaDB user (default: root).")
parser.add_argument("-e", "--exclude", default="information_schema performance_schema mysql sys", help="Databases to exclude, delimited by space (default: information_schema performance_schema mysql sys).")

args = parser.parse_args()

BUCKET_NAME = args.bucket
DEST_FOLDER = args.dest
PROFILE = args.profile
MYSQL_USER = args.user
EXCLUDE_DB = args.exclude.split()
OUTPUT = args.output

# Use timezone-aware UTC instead of deprecated datetime.utcnow()
now_utc = datetime.now(timezone.utc)
DATE = now_utc.strftime("%Y-%m-%d")
TIME = now_utc.strftime("%H-%M")

# Get the list of databases
result = subprocess.run([client_program("mariadb", "mysql"), "-u", MYSQL_USER, "-e", "SHOW DATABASES;"], capture_output=True, text=True)
if result.returncode != 0:
    sys.exit(f"Can't list databases: {result.stderr.strip()}")
databases = [db for db in result.stdout.split() if db not in EXCLUDE_DB and db != "Database"]
if not databases:
    sys.exit("There are no databases to back up")

exit_status = 0

# Private (0700) directory: dumps must not be readable by other users
backup_dir = tempfile.TemporaryDirectory(prefix="dump2s3-")

# Backup each database
for db in databases:
    filename = f"{db}.sql.gz"
    full_path = f"{backup_dir.name}/{filename}"

    # Never upload an incomplete dump
    if not dump_database(db, full_path, MYSQL_USER):
        exit_status = -1
        os.remove(full_path)
        continue

    # Upload to S3
    upload_cmd = [
        "aws", "s3", "cp",
        full_path,
        f"s3://{BUCKET_NAME}/{DEST_FOLDER}/{DATE}/{TIME}/{filename}",
        "--profile", PROFILE,
    ]

    upload_result = subprocess.run(upload_cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)

    # Check for errors in the upload process
    if upload_result.returncode != 0:
        sys.stderr.write(upload_result.stderr.decode())
        exit_status = -1

    # Remove local file after upload
    os.remove(full_path)

# Clean up the temporary directory
backup_dir.cleanup()

# Keep all old backups if today's set is incomplete
if exit_status != 0:
    sys.exit(exit_status)

# Retention policy: keep only necessary backups
session = boto3.Session(profile_name=PROFILE)
s3 = session.client('s3')
existing_folders = list_s3_folders(BUCKET_NAME, DEST_FOLDER, s3)

# Determine the retention dates
keep_dates = save_days(DATE)
keep_folders = set(keep_dates)

# Filter and delete old backups
for folder in existing_folders:
    if folder not in keep_folders:
        s3.delete_objects(
            Bucket=BUCKET_NAME,
            Delete={
                'Objects': [
                    {'Key': key['Key']}
                    for key in s3.list_objects_v2(
                        Bucket=BUCKET_NAME,
                        Prefix=f"{DEST_FOLDER}/{folder}/"
                    ).get('Contents', [])
                ]
            }
        )

if OUTPUT:
    print(f"Well done for {BUCKET_NAME}/{DEST_FOLDER}")
