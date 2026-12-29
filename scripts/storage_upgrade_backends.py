"""Private databases and offline recovery points for the cross-binary upgrade test."""

import hashlib
import os
import shutil
import sqlite3
import subprocess
import sys
from contextlib import ExitStack, closing, contextmanager
from pathlib import Path
from urllib.parse import quote
from uuid import uuid4

import fedlab
from mysql_lab import disposable_mysql


def new_file(path):
    return os.fdopen(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "wb")


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


class Fixture:
    def __init__(self, backend, archive):
        self.backend = backend
        self.archive = archive
        self.source_url = backend.create_source()
        self.digest = None
        self.databases = {"source"}

    def snapshot(self):
        """Call after stopping the writer. Return the SHA-256 of the single recovery point."""
        if self.digest is not None:
            raise RuntimeError("the pre-upgrade snapshot already exists")
        self.backend.snapshot(self.archive)
        self.archive.chmod(0o400)
        self.digest = sha256(self.archive)
        return self.digest

    def restore(self, label):
        if label not in ("old", "new") or label in self.databases:
            raise ValueError(f"expected a fresh old or new restore target, got {label!r}")
        if self.digest is None:
            raise RuntimeError("take the pre-upgrade snapshot before restoring")
        if sha256(self.archive) != self.digest:
            raise RuntimeError("the pre-upgrade snapshot has changed")
        url = self.backend.restore(self.archive, label)
        self.databases.add(label)
        return url

    def change(self, label, statements):
        """Run SQL on a restored copy whose server is stopped."""
        if label == "source" or label not in self.databases:
            raise ValueError(f"expected a restored database, got {label!r}")
        self.backend.change(label, statements)

    def versions(self, label):
        if label not in self.databases:
            raise ValueError(f"unknown database {label!r}")
        history = self.backend.migrations(label)
        if any(success != 1 for _, success in history):
            raise RuntimeError(f"incomplete migration in {label}")
        return [version for version, _ in history]


class SQLite:
    def __init__(self, directory):
        self.directory = directory

    def path(self, label):
        return self.directory / f"{label}.sqlite"

    def url(self, label):
        return f"sqlite://{quote(str(self.path(label)))}?mode=rw"

    def create_source(self):
        self.path("source").touch(mode=0o600, exist_ok=False)
        return self.url("source")

    def snapshot(self, archive):
        subprocess.run([sys.executable, "-I", Path(__file__).with_name("sqlite-backup.py"),
                        self.path("source"), archive], check=True)

    def restore(self, archive, label):
        with archive.open("rb") as source, new_file(self.path(label)) as target:
            shutil.copyfileobj(source, target)
        return self.url(label)

    def change(self, label, statements):
        with closing(sqlite3.connect(self.path(label).as_uri() + "?mode=rw", uri=True)) as db:
            db.executescript(statements)

    def migrations(self, label):
        uri = self.path(label).as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True)) as db:
            return db.execute("SELECT version, success FROM _sqlx_migrations ORDER BY version").fetchall()


class MySQL:
    def __init__(self, db):
        self.db = db

    def create_source(self):
        self.db.sql("CREATE DATABASE upgrade_source")
        return self.db.url("upgrade_source")

    def snapshot(self, archive):
        with new_file(archive) as target:
            subprocess.run(self.db.command("mysqldump", "--single-transaction", "--quick", "--hex-blob",
                                           "--set-gtid-purged=OFF", "upgrade_source"), stdout=target, check=True)

    def restore(self, archive, label):
        name = f"upgrade_{label}"
        self.db.sql(f"CREATE DATABASE {name}")
        with archive.open("rb") as source:
            # Native mysql error output can include the entire failing INSERT.
            result = subprocess.run(self.db.command("mysql", name), stdin=source, stderr=subprocess.PIPE)
        if result.returncode:
            raise RuntimeError(f"mysql restore of {name} failed with exit {result.returncode}")
        return self.db.url(name)

    def change(self, label, statements):
        self.db.sql(f"USE upgrade_{label}; {statements}")

    def migrations(self, label):
        result = self.db.sql(f"SELECT version, success FROM upgrade_{label}.asaroton_mysql_migrations "
                             "ORDER BY version")
        return [tuple(map(int, row.split())) for row in result.splitlines()]


def postgres_command(operation, *command, stdout=subprocess.PIPE):
    # CalledProcessError includes the database URL, and stderr can include a failed COPY row.
    result = subprocess.run(command, stdout=stdout, stderr=subprocess.PIPE)
    if result.returncode:
        raise RuntimeError(f"{operation} failed with exit {result.returncode}")
    return result.stdout


class PostgreSQL:
    def __init__(self, cleanup):
        if not os.environ.get("DATABASE_URL"):
            raise ValueError("set DATABASE_URL to a disposable PostgreSQL cluster")
        self.prefix = "asaroton_upgrade_" + uuid4().hex
        self.cleanup = cleanup

    def create(self, label):
        name = f"{self.prefix}_{label}"
        postgres_command("create PostgreSQL database", "psql", "-Xq", fedlab.ADMIN_DB, "-c",
                         f"CREATE DATABASE {name}")
        self.cleanup.callback(fedlab.drop_database, name)
        return fedlab.database_url(name)

    def create_source(self):
        return self.create("source")

    def snapshot(self, archive):
        with new_file(archive) as target:
            postgres_command("pg_dump", "pg_dump", "--format=custom",
                             fedlab.database_url(self.prefix + "_source"), stdout=target)

    def restore(self, archive, label):
        url = self.create(label)
        postgres_command("pg_restore", "pg_restore", "--single-transaction", "--no-owner", "--no-acl",
                         "--dbname", url, archive)
        return url

    def change(self, label, statements):
        postgres_command("change PostgreSQL database", "psql", "-Xq", "-v", "ON_ERROR_STOP=1",
                         fedlab.database_url(f"{self.prefix}_{label}"), "-c", statements)

    def migrations(self, label):
        url = fedlab.database_url(f"{self.prefix}_{label}")
        rows = postgres_command("read PostgreSQL migration history", "psql", "-XAt", "-F", "\t", url, "-c",
                                "SELECT version, success::int FROM _sqlx_migrations ORDER BY version")
        return [tuple(map(int, row.split())) for row in rows.splitlines()]


@contextmanager
def storage_fixture(backend: str, work: Path):
    """Keep local backup files under the caller's work directory for its lifetime."""
    directory = work.resolve() / "upgrade-storage"
    directory.mkdir(mode=0o700)
    if backend == "sqlite":
        yield Fixture(SQLite(directory), directory / "snapshot.sqlite")
    elif backend == "mysql":
        with disposable_mysql(directory) as db:
            yield Fixture(MySQL(db), directory / "snapshot.sql")
    elif backend == "postgres":
        with ExitStack() as cleanup:
            yield Fixture(PostgreSQL(cleanup), directory / "snapshot.dump")
    else:
        raise ValueError(f"unsupported upgrade backend {backend!r}")
