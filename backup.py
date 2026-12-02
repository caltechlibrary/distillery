# file: backup.py
# INTAKE BACKUP WORKFLOW
"""Back up each delivery on an intake volume exactly as received.

Each delivery is a directory named `<slug>__<accession identifier>`, such
as `SmithAB__2023-00018-FIC`, in RELATIVE_BACKUP_SOURCE_DIRECTORY. Every
directory this workflow uses is on the same volume, so each move is a
rename and nothing watching a directory ever sees a partial copy.

- `backup validate` checks the names, the accessions, and the files, and stops
  for review on anything that can’t be backed up as it is.
- `backup execute` makes each delivery a BagIt bag in a batch directory and moves
  the finished bag into RELATIVE_BACKUP_SYNC_DIRECTORY, which is uploaded
  to BACKUP_BUCKET outside Distillery.
- Assayer confirms each bag’s S3 copy and writes a receipt for it to
  RELATIVE_BACKUP_RECEIPT_DIRECTORY: a JSON file named for the bag, with
  its `bag` name, the S3 `uri` of its tag manifest, and that file’s
  `algorithm` and `digest`.
- `backup finalize` records each receipted bag in ArchivesSpace as a digital
  object linked to its accession and moves the bag to the top level of the
  volume.
"""

import datetime
import hashlib
import json
import logging
import os
import re
from dataclasses import dataclass, field
from pathlib import Path

import bagit
import cascflow

logger = logging.getLogger("distillery.backup")
# bagit logs every file it moves and hashes at INFO, which would bury the
# summary that becomes the GitHub issue comment.
logging.getLogger("bagit").setLevel(logging.WARNING)

BACKUP_SETTINGS_SPEC = [
    {"key": "ARCHIVESSPACE_API_URL", "kind": "url"},
    {"key": "ARCHIVESSPACE_USERNAME", "kind": "string"},
    {"key": "ARCHIVESSPACE_PASSWORD", "kind": "string"},
    {"key": "ARCHIVESSPACE_STAFF_URL", "kind": "url"},
    {"key": "ARCHIVESSPACE_REPOSITORY_ID", "kind": "int", "required": False},
    {"key": "AWS_ACCESS_KEY_ID", "kind": "string"},
    {"key": "AWS_SECRET_ACCESS_KEY", "kind": "string"},
    {"key": "SOURCE_MOUNT_PARENT", "kind": "directory"},
    {"key": "RELATIVE_BATCH_DIRECTORY", "kind": "string"},
    {"key": "RELATIVE_BACKUP_SOURCE_DIRECTORY", "kind": "string"},
    {"key": "RELATIVE_BACKUP_SYNC_DIRECTORY", "kind": "string"},
    {"key": "RELATIVE_BACKUP_RECEIPT_DIRECTORY", "kind": "string"},
    {"key": "BACKUP_BUCKET", "kind": "string"},
]

# The slug is letters, digits, hyphens, and underscores, starting and
# ending with a letter or digit. The accession identifier follows the last
# underscore: a four-digit year and a five-digit sequence number, with FIC
# (found in collection) as an optional third part. It can’t contain an
# underscore, so a single underscore before it parses the same as the
# conventional two.
BAG_NAME_PATTERN = re.compile(
    r"^(?P<slug>[A-Za-z0-9](?:[A-Za-z0-9_-]*[A-Za-z0-9])?)_+"
    r"(?P<identifier>\d{4}-\d{5}(?:-FIC)?)$"
)
# A name with the identifier first, such as 2023-00018__SmithAB, gets a hint
# showing the order the pattern expects.
IDENTIFIER_FIRST_PATTERN = re.compile(
    r"^(?P<identifier>\d{4}-\d{5}(?:-FIC)?)_+"
    r"(?P<slug>[A-Za-z0-9](?:[A-Za-z0-9_-]*[A-Za-z0-9])?)$"
)

DIGITAL_OBJECT_TITLE_PREFIX = "ArchivesIntake Backup: "
USE_STATEMENT = "BagIt-Tag-Manifest"
CHECKSUM_ALGORITHM = "sha256"
TAG_MANIFEST = f"tagmanifest-{CHECKSUM_ALGORITHM}.txt"
FILE_INFO = "file-info.tsv"
ACCESSION_URI_TAG = "ArchivesSpace-Accession-URI"
BATCH_FILE = "batch.json"
BATCH_SUFFIX = "--backup"

# Created by the NAS itself, never part of a delivery.
NAS_ARTIFACT_NAMES = {"@eaDir", "#recycle", "#snapshot"}

# Created by an operating system rather than a person. Synology Cloud Sync
# doesn’t upload `.DS_Store`, so a bag holding one never matches its S3 copy,
# and disk images of the original drives keep these files where they matter.
# Execution sets them aside in the batch directory with the NAS artifacts,
# and validation lists them. AppleDouble `._` files are bagged, since they
# can hold a resource fork with real content.
SYSTEM_FILE_NAMES = {
    ".DS_Store",
    ".localized",
    "Icon\r",
    "Thumbs.db",
    "desktop.ini",
}
SYSTEM_DIRECTORY_NAMES = {
    ".DocumentRevisions-V100",
    ".Spotlight-V100",
    ".TemporaryItems",
    ".Trashes",
    ".fseventsd",
    "__MACOSX",
}


def left_beside_deliveries(entry: Path) -> bool:
    """Whether an entry in the source directory was left there by the NAS or
    by an operating system browsing it, such as Finder’s `.DS_Store`. These
    belong to no delivery, so validation and execution leave them where they
    are; the same names inside a delivery arrived with it and are kept."""
    name = entry.name
    if name in NAS_ARTIFACT_NAMES:
        return True
    if entry.is_dir() and not entry.is_symlink():
        return name in SYSTEM_DIRECTORY_NAMES
    return name in SYSTEM_FILE_NAMES or name.startswith("._")


def set_aside_from_delivery(path: Path) -> bool:
    """Whether execution moves an entry inside a delivery to the batch
    directory instead of the bag: a NAS artifact, or a file or directory an
    operating system created."""
    name = path.name
    if name in NAS_ARTIFACT_NAMES:
        return True
    if path.is_dir() and not path.is_symlink():
        return name in SYSTEM_DIRECTORY_NAMES
    return name in SYSTEM_FILE_NAMES


# S3 lists keys in XML, and XML 1.0 can’t carry these characters.
XML_DISALLOWED_CHARACTERS = re.compile("[\x00-\x08\x0b\x0c\x0e-\x1f\ufffe\uffff]")
S3_MAX_KEY_BYTES = 1024

# Lines of detail to show per delivery before summarizing the rest.
LISTING_LIMIT = 20


@dataclass(frozen=True)
class BagName:
    slug: str
    identifier: str

    @property
    def name(self) -> str:
        return f"{self.slug}__{self.identifier}"


def parse_bag_name(directory_name: str) -> BagName | None:
    match = BAG_NAME_PATTERN.match(directory_name)
    if match is None:
        return None
    return BagName(match["slug"], match["identifier"])


def alternate_identifier(identifier: str) -> str:
    """Return the identifier with `-FIC` added or removed: the likeliest
    mistake when an identifier matches no accession."""
    if identifier.endswith("-FIC"):
        return identifier.removesuffix("-FIC")
    return f"{identifier}-FIC"


def staff_url(uri: str) -> str:
    base = str(cascflow.config("ARCHIVESSPACE_STAFF_URL")).rstrip("/")
    return f"{base}/resolve/readonly?uri={uri}"


################################################################################
# paths
################################################################################


def volume_path(context: str) -> Path:
    return Path(cascflow.config("SOURCE_MOUNT_PARENT")).joinpath(context)


def source_path(context: str) -> Path:
    return volume_path(context).joinpath(
        cascflow.config("RELATIVE_BACKUP_SOURCE_DIRECTORY")
    )


def sync_path(context: str) -> Path:
    return volume_path(context).joinpath(
        cascflow.config("RELATIVE_BACKUP_SYNC_DIRECTORY")
    )


def receipt_path(context: str) -> Path:
    return volume_path(context).joinpath(
        cascflow.config("RELATIVE_BACKUP_RECEIPT_DIRECTORY")
    )


def batches_path(context: str) -> Path:
    return volume_path(context).joinpath(cascflow.config("RELATIVE_BATCH_DIRECTORY"))


def s3_uri(bag_name: str, relative_path: str) -> str:
    return f"s3://{cascflow.config('BACKUP_BUCKET')}/{bag_name}/{relative_path}"


def check_directories(context: str) -> None:
    """Raise unless the volume and every directory the workflow uses exist
    and are on one filesystem. None of them is created here: a missing one
    usually means the volume isn’t mounted, and creating it would put files
    on the runner’s own disk."""
    volume = volume_path(context)
    directories = {
        "volume": volume,
        "RELATIVE_BACKUP_SOURCE_DIRECTORY": source_path(context),
        "RELATIVE_BACKUP_SYNC_DIRECTORY": sync_path(context),
        "RELATIVE_BACKUP_RECEIPT_DIRECTORY": receipt_path(context),
        "RELATIVE_BATCH_DIRECTORY": batches_path(context),
    }
    missing = [
        f"{label}: {path}" for label, path in directories.items() if not path.is_dir()
    ]
    if missing:
        for line in missing:
            logger.error(f"❌ DIRECTORY NOT FOUND: {line}")
        raise FileNotFoundError("❌ BACKUP DIRECTORIES NOT FOUND")
    device = volume.stat().st_dev
    elsewhere = [
        f"{label}: {path}"
        for label, path in directories.items()
        if path.stat().st_dev != device
    ]
    if elsewhere:
        for line in elsewhere:
            logger.error(f"❌ NOT ON THE SAME FILESYSTEM AS {volume}: {line}")
        raise RuntimeError("❌ BACKUP DIRECTORIES ARE ON DIFFERENT FILESYSTEMS")


################################################################################
# inspecting a delivery
################################################################################


@dataclass
class DeliveryContents:
    file_count: int = 0
    byte_count: int = 0
    apple_double_files: list = field(default_factory=list)
    set_aside: list = field(default_factory=list)
    problems: list = field(default_factory=list)


def name_problem(name: str) -> str | None:
    try:
        name.encode("utf-8")
    except UnicodeEncodeError:
        return "name is not valid UTF-8"
    if XML_DISALLOWED_CHARACTERS.search(name):
        return "name has a control character S3 can’t list"
    return None


def bag_path_problem(bag_name: str, relative: str) -> str | None:
    """Return why a file’s path can’t be stored in the bag and S3, or None.

    BagIt manifests write a line break in a path as %0A or %0D but leave %
    itself alone, and bagit-python reads back at most two line breaks per
    path, so a path is ambiguous if it already contains %0A or %0D, or has
    more than two line breaks. One line break, as in a Mac folder’s
    `Icon\\r` file, is fine.
    """
    if len(f"{bag_name}/data/{relative}".encode("utf-8")) > S3_MAX_KEY_BYTES:
        return f"path is longer than S3's {S3_MAX_KEY_BYTES}-byte key limit"
    if re.search("%0[ad]", relative, re.IGNORECASE):
        return "path contains %0A or %0D, which a BagIt manifest reads as a line break"
    if sum(relative.count(character) for character in "\r\n") > 2:
        return "path has more than two line breaks, more than a manifest can carry"
    return None


def inspect_delivery(directory: Path, bag_name: str) -> DeliveryContents:
    """Walk a delivery and report what it holds and anything that would
    stop it being backed up as it is. Paths are relative to the delivery."""
    contents = DeliveryContents()
    for dirpath, dirnames, filenames in os.walk(directory):
        current = Path(dirpath)
        for name in sorted(dirnames):
            path = current.joinpath(name)
            relative = path.relative_to(directory).as_posix()
            if set_aside_from_delivery(path):
                contents.set_aside.append(f"{relative}/")
                dirnames.remove(name)
                continue
            if path.is_symlink():
                contents.problems.append(f"{relative}: symbolic link")
                dirnames.remove(name)
                continue
            if problem := name_problem(name):
                contents.problems.append(f"{relative!r}: {problem}")
        for name in sorted(filenames):
            path = current.joinpath(name)
            relative = path.relative_to(directory).as_posix()
            if set_aside_from_delivery(path):
                contents.set_aside.append(relative)
                continue
            if path.is_symlink():
                contents.problems.append(f"{relative}: symbolic link")
                continue
            if not path.is_file():
                contents.problems.append(f"{relative}: not a regular file")
                continue
            if problem := name_problem(name) or bag_path_problem(bag_name, relative):
                contents.problems.append(f"{relative!r}: {problem}")
            if name.startswith("._"):
                contents.apple_double_files.append(relative)
            contents.file_count += 1
            contents.byte_count += path.stat().st_size
    if contents.file_count == 0:
        contents.problems.append("no files")
    return contents


################################################################################
# validation
################################################################################


@dataclass
class Delivery:
    source: Path
    bag_name: BagName
    accession: dict
    contents: DeliveryContents


def bucket_top_level_names() -> set:
    """Return the lowercased name of every top-level prefix in BACKUP_BUCKET."""
    client = cascflow.establish_s3_connection()
    names = set()
    paginator = client.get_paginator("list_objects_v2")
    for page in paginator.paginate(
        Bucket=cascflow.config("BACKUP_BUCKET"), Delimiter="/"
    ):
        for prefix in page.get("CommonPrefixes", []):
            names.add(prefix["Prefix"].rstrip("/").lower())
    return names


def names_in_use(context: str) -> dict:
    """Return {lowercased name: where it is used} for every bag name already
    taken. The share treats names that differ only in case as the same
    name, so the comparison ignores case."""
    in_use = {}

    def add(name: str, where: str) -> None:
        in_use.setdefault(name.lower(), where)
        parsed = parse_bag_name(name)
        if parsed is not None:
            in_use.setdefault(parsed.name.lower(), where)

    for entry in volume_path(context).iterdir():
        add(entry.name, "the top level of the volume")
    for entry in sync_path(context).iterdir():
        add(entry.name, "the sync directory")
    for entry in receipt_path(context).iterdir():
        add(entry.name.removesuffix(".json"), "the receipt directory")
    for name in bucket_top_level_names():
        add(name, "the backup bucket")
    return in_use


def find_accession_for(bag_name: BagName) -> tuple[dict | None, str | None]:
    """Return (accession, None), or (None, problem) when the identifier
    doesn’t match exactly one accession."""
    try:
        return cascflow.find_accession(bag_name.identifier), None
    except ValueError as exception:
        problem = str(exception).removeprefix("❌ ")
    if "NOT FOUND" in problem:
        alternate = alternate_identifier(bag_name.identifier)
        try:
            cascflow.find_accession(alternate)
        except ValueError:
            pass
        else:
            problem += f" (did you mean {alternate}?)"
    return None, problem


def validate(context: str) -> list[Delivery]:
    """Check every delivery in the backup source directory and report what
    `execute` would do. Raise if anything needs review first."""
    check_directories(context)
    entries = sorted(
        (
            entry
            for entry in source_path(context).iterdir()
            if not left_beside_deliveries(entry)
        ),
        key=lambda entry: entry.name,
    )
    problems = []
    deliveries = []
    in_use = names_in_use(context)
    seen = {}
    for entry in entries:
        if not entry.is_dir() or entry.is_symlink():
            problems.append(f"{entry.name}: not a directory; each delivery must be one")
            continue
        bag_name = parse_bag_name(entry.name)
        if bag_name is None:
            problem = (
                f"{entry.name}: name must be a slug of letters, digits, hyphens, and"
                " underscores, two underscores, and an accession identifier, such as"
                " SmithAB__2023-00018"
            )
            identifier_first = IDENTIFIER_FIRST_PATTERN.match(entry.name)
            if identifier_first is not None:
                problem += (
                    f" (the identifier goes last:"
                    f" {identifier_first['slug']}__{identifier_first['identifier']})"
                )
            problems.append(problem)
            continue
        key = bag_name.name.lower()
        if key in seen:
            problems.append(f"{entry.name}: same name as {seen[key]}")
            continue
        seen[key] = entry.name
        if key in in_use:
            problems.append(
                f"{entry.name}: {bag_name.name} is already used in {in_use[key]}"
            )
            continue
        if cascflow.find_digital_object_uri(bag_name.name) is not None:
            problems.append(
                f"{entry.name}: a digital object with the id {bag_name.name} already exists"
            )
            continue
        accession, problem = find_accession_for(bag_name)
        if problem is not None:
            problems.append(f"{entry.name}: {problem}")
            continue
        contents = inspect_delivery(entry, bag_name.name)
        problems.extend(f"{entry.name}/{problem}" for problem in contents.problems)
        deliveries.append(Delivery(entry, bag_name, accession, contents))

    if not entries:
        problems.append("no deliveries found")
    report_deliveries(deliveries)
    if problems:
        logger.error("❌ DELIVERIES NEED REVIEW")
        for problem in problems:
            logger.error(f"❌ {problem}")
        raise cascflow.ValidationFailed("❌ BACKUP VALIDATION FAILED")
    return deliveries


def listing(lines: list) -> list:
    if len(lines) <= LISTING_LIMIT:
        return lines
    return [*lines[:LISTING_LIMIT], f"…and {len(lines) - LISTING_LIMIT} more"]


def report_deliveries(deliveries: list[Delivery]) -> None:
    if not deliveries:
        return
    # the first line becomes part of the GitHub issue title
    names = [delivery.bag_name.name for delivery in deliveries]
    logger.info(f"{names[0]}{', …' if len(names) > 1 else ''}")
    for delivery in deliveries:
        contents = delivery.contents
        accession = delivery.accession
        logger.info(
            f"🉑 {delivery.bag_name.name}: [{cascflow.accession_identifier(accession)}]"
            f"({staff_url(accession['uri'])}) {accession.get('title', '')}"
        )
        logger.info(
            f"📄   {contents.file_count} file(s), {contents.byte_count / (1024**3):.2f} GiB"
        )
        if contents.apple_double_files:
            logger.info("🖥️   AppleDouble files, kept in the backup:")
            for line in listing(contents.apple_double_files):
                logger.info(f"🖥️     {line}")
        if contents.set_aside:
            logger.info(
                "🗄️   NAS and operating system files, set aside in the batch directory:"
            )
            for line in listing(contents.set_aside):
                logger.info(f"🗄️     {line}")
    logger.info(f"🗂 DELIVERY COUNT: {len(deliveries)}")


################################################################################
# bagging
################################################################################


@dataclass(frozen=True)
class FileInfo:
    path: str  # as it will be in the bag, under data/
    kind: str  # "directory" or "file"
    size: int | None
    mtime_ns: int


def format_modified(mtime_ns: int) -> str:
    """Return a modification time as ISO 8601 UTC, to the nanosecond."""
    seconds, nanoseconds = divmod(mtime_ns, 1_000_000_000)
    moment = datetime.datetime.fromtimestamp(seconds, datetime.UTC)
    return f"{moment:%Y-%m-%dT%H:%M:%S}.{nanoseconds:09d}Z"


def encode_tsv_path(path: str) -> str:
    """Percent-encode the characters that would break a TSV row, as BagIt
    manifests encode line breaks."""
    return (
        path.replace("%", "%25")
        .replace("\t", "%09")
        .replace("\n", "%0A")
        .replace("\r", "%0D")
    )


def collect_file_info(directory: Path) -> list[FileInfo]:
    """Return the delivery itself and every directory and file in it, except
    what execution sets aside, sorted by their paths in the bag. Collected
    before anything moves, since moving a directory can change its
    modification time."""
    rows = [FileInfo("data", "directory", None, directory.stat().st_mtime_ns)]
    for dirpath, dirnames, filenames in os.walk(directory):
        current = Path(dirpath)
        dirnames[:] = sorted(
            name
            for name in dirnames
            if not set_aside_from_delivery(current.joinpath(name))
        )
        for name in dirnames:
            path = current.joinpath(name)
            relative = path.relative_to(directory).as_posix()
            rows.append(
                FileInfo(f"data/{relative}", "directory", None, path.stat().st_mtime_ns)
            )
        for name in sorted(filenames):
            path = current.joinpath(name)
            if set_aside_from_delivery(path):
                continue
            relative = path.relative_to(directory).as_posix()
            stat_result = path.stat()
            rows.append(
                FileInfo(
                    f"data/{relative}",
                    "file",
                    stat_result.st_size,
                    stat_result.st_mtime_ns,
                )
            )
    return sorted(rows, key=lambda row: row.path)


def write_file_info(bag_directory: Path, rows: list[FileInfo]) -> None:
    lines = ["path\ttype\tbytes\tmodified"]
    lines.extend(
        "\t".join(
            (
                encode_tsv_path(row.path),
                row.kind,
                "" if row.size is None else str(row.size),
                format_modified(row.mtime_ns),
            )
        )
        for row in rows
    )
    bag_directory.joinpath(FILE_INFO).write_text(
        "\n".join(lines) + "\n", encoding="utf-8"
    )


def restore_directory_times(bag_directory: Path, rows: list[FileInfo]) -> None:
    """Give each payload directory back the modification time it arrived
    with. Bagging moves directories and their contents, which can change
    them; it never changes a file’s."""
    for row in rows:
        if row.kind == "directory":
            path = bag_directory.joinpath(row.path)
            os.utime(path, ns=(path.stat().st_atime_ns, row.mtime_ns))


def set_aside_files(directory: Path, destination: Path) -> list[str]:
    """Move every NAS artifact and operating system file out of the delivery
    into `destination`, keeping its relative path."""
    artifacts = []
    for dirpath, dirnames, filenames in os.walk(directory):
        current = Path(dirpath)
        for name in [*dirnames, *filenames]:
            if set_aside_from_delivery(current.joinpath(name)):
                artifacts.append(current.joinpath(name))
        dirnames[:] = [
            name
            for name in dirnames
            if not set_aside_from_delivery(current.joinpath(name))
        ]
    moved = []
    for artifact in artifacts:
        relative = artifact.relative_to(directory)
        target = destination.joinpath(relative)
        target.parent.mkdir(parents=True, exist_ok=True)
        artifact.rename(target)
        moved.append(relative.as_posix())
    return moved


def make_bag(
    directory: Path, bag_name: BagName, accession: dict, file_info: list[FileInfo]
) -> None:
    """Make `directory` a bag in place, recording `file_info`, which the
    caller collected before anything moved. Moving the contents into
    `data/` is a rename, which keeps every file’s modification time."""
    bagit.make_bag(
        str(directory),
        bag_info={
            "External-Identifier": bag_name.identifier,
            ACCESSION_URI_TAG: accession["uri"],
        },
        checksums=[CHECKSUM_ALGORITHM],
    )
    restore_directory_times(directory, file_info)
    write_file_info(directory, file_info)
    bag = bagit.Bag(str(directory))
    bag.save()  # regenerates the tag manifest so it covers file-info.tsv
    bag.validate(fast=True)


################################################################################
# batches
################################################################################


def create_batch(context: str, reference: str | None, bag_names: list[str]) -> Path:
    batch_set_id = datetime.datetime.now().strftime("%Y-%m-%d-%H%M%S")
    batch_directory = batches_path(context).joinpath(f"{batch_set_id}{BATCH_SUFFIX}")
    batch_directory.mkdir()
    for stage in (
        "STAGE_1_INITIAL",
        "STAGE_2_WORKING",
        "STAGE_3_COMPLETE",
        "SET_ASIDE",
    ):
        batch_directory.joinpath(stage).mkdir()
    batch_directory.joinpath(BATCH_FILE).write_text(
        json.dumps({"reference": reference, "bags": bag_names}, indent=2) + "\n"
    )
    return batch_directory


def load_batch(batch_directory: Path) -> dict:
    return json.loads(batch_directory.joinpath(BATCH_FILE).read_text())


def find_batch(context: str, bag_name: str) -> Path:
    """Return the batch that made the bag now waiting to be finalized.

    More than one batch can list a bag name: a finished backup whose
    delivery later arrives again under the same name, or an attempt whose
    bag was taken out of the sync directory before it was confirmed.
    Execute refuses a name already in the sync directory or the bucket, so
    the waiting bag comes from the newest batch that hasn’t finished it.
    Batch names start with their creation time, so they sort by age.
    """
    unfinished = sorted(
        batch_file.parent
        for batch_file in batches_path(context).glob(f"*{BATCH_SUFFIX}/{BATCH_FILE}")
        if bag_name in json.loads(batch_file.read_text()).get("bags", [])
        and not batch_file.parent.joinpath("STAGE_3_COMPLETE", f"{bag_name}.json").exists()
    )
    if not unfinished:
        raise RuntimeError(f"❌ NO UNFINISHED BATCH FOUND FOR BAG: {bag_name}")
    return unfinished[-1]


def batch_is_complete(batch_directory: Path) -> bool:
    complete = batch_directory.joinpath("STAGE_3_COMPLETE")
    return all(
        complete.joinpath(f"{bag_name}.json").exists()
        for bag_name in load_batch(batch_directory)["bags"]
    )


################################################################################
# execution
################################################################################


def execute(context: str, reference: str | None = None) -> None:
    """Validate again, then bag each delivery in a new batch directory and
    move each finished bag into the sync directory."""
    deliveries = validate(context)
    batch_directory = create_batch(
        context, reference, [delivery.bag_name.name for delivery in deliveries]
    )
    logger.info(f"📦 BATCH: {batch_directory.name}")
    file_info = {
        delivery.bag_name.name: collect_file_info(delivery.source)
        for delivery in deliveries
    }
    for delivery in deliveries:
        delivery.source.rename(
            batch_directory.joinpath("STAGE_1_INITIAL", delivery.source.name)
        )
    for delivery in deliveries:
        name = delivery.bag_name.name
        working = batch_directory.joinpath(
            "STAGE_1_INITIAL", delivery.source.name
        ).rename(batch_directory.joinpath("STAGE_2_WORKING", name))
        set_aside = set_aside_files(
            working, batch_directory.joinpath("SET_ASIDE", name)
        )
        for relative in set_aside:
            logger.info(f"🗄️ SET ASIDE: {name}/{relative}")
        make_bag(working, delivery.bag_name, delivery.accession, file_info[name])
        destination = sync_path(context).joinpath(name)
        if destination.exists():
            raise FileExistsError(f"❌ ALREADY IN THE SYNC DIRECTORY: {name}")
        working.rename(destination)
        logger.info(f"☁️ READY TO UPLOAD: {name}")


################################################################################
# finalizing
################################################################################


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def read_receipt(path: Path) -> dict:
    receipt = json.loads(path.read_text())
    bag_name = path.name.removesuffix(".json")
    if receipt.get("bag") != bag_name:
        raise ValueError(
            f"❌ RECEIPT NAMES ANOTHER BAG: {path.name}: {receipt.get('bag')!r}"
        )
    if receipt.get("algorithm") != CHECKSUM_ALGORITHM:
        raise ValueError(
            f"❌ RECEIPT ALGORITHM IS NOT {CHECKSUM_ALGORITHM}: {path.name}"
        )
    expected_uri = s3_uri(bag_name, TAG_MANIFEST)
    if receipt.get("uri") != expected_uri:
        raise ValueError(
            f"❌ RECEIPT URI IS NOT {expected_uri}: {receipt.get('uri')!r}"
        )
    return receipt


def backup_digital_object(bag_name: str, receipt: dict) -> dict:
    return {
        "jsonmodel_type": "digital_object",
        "digital_object_id": bag_name,
        "title": f"{DIGITAL_OBJECT_TITLE_PREFIX}{bag_name}",
        "publish": False,
        "file_versions": [
            {
                "jsonmodel_type": "file_version",
                "file_uri": receipt["uri"],
                "use_statement": USE_STATEMENT,
                "checksum": receipt["digest"],
                "checksum_method": "sha-256",
                "publish": False,
            }
        ],
    }


def ensure_backup_digital_object(bag_name: str, receipt: dict) -> str:
    """Return the bag’s digital object URI, creating the record unless an
    earlier, interrupted run already did."""
    digital_object_uri = cascflow.find_digital_object_uri(bag_name)
    if digital_object_uri is None:
        return cascflow.create_digital_object_record(
            backup_digital_object(bag_name, receipt)
        )
    existing = cascflow.archivesspace_get(digital_object_uri).json()
    if not any(
        file_version.get("file_uri") == receipt["uri"]
        and file_version.get("checksum") == receipt["digest"]
        for file_version in existing.get("file_versions", [])
    ):
        raise RuntimeError(
            f"❌ DIGITAL OBJECT {bag_name} EXISTS WITHOUT THIS BACKUP’S FILE VERSION: "
            f"{staff_url(digital_object_uri)}"
        )
    return digital_object_uri


def finalize_bag(context: str, receipt_file: Path) -> dict:
    """Record one receipted bag in ArchivesSpace, move it to the top level of
    the volume, and file its receipt with its batch. Each step checks
    whether an earlier, interrupted run already did it."""
    receipt = read_receipt(receipt_file)
    bag_name = receipt["bag"]
    batch_directory = find_batch(context, bag_name)
    in_sync = sync_path(context).joinpath(bag_name)
    at_top_level = volume_path(context).joinpath(bag_name)
    if in_sync.is_dir():
        bag_directory = in_sync
    elif at_top_level.is_dir():
        bag_directory = at_top_level
    else:
        raise FileNotFoundError(f"❌ BAG NOT FOUND: {bag_name}")
    if sha256_file(bag_directory.joinpath(TAG_MANIFEST)) != receipt["digest"]:
        raise RuntimeError(f"❌ TAG MANIFEST NO LONGER MATCHES ITS RECEIPT: {bag_name}")

    bag = bagit.Bag(str(bag_directory))
    accession = cascflow.archivesspace_get(bag.info[ACCESSION_URI_TAG]).json()
    if cascflow.accession_identifier(accession) != bag.info["External-Identifier"]:
        raise RuntimeError(
            f"❌ ACCESSION {bag.info[ACCESSION_URI_TAG]} IS NOT "
            f"{bag.info['External-Identifier']}: {bag_name}"
        )
    digital_object_uri = ensure_backup_digital_object(bag_name, receipt)
    cascflow.link_digital_object_to_accession(accession["uri"], digital_object_uri)

    if bag_directory == in_sync:
        if at_top_level.exists():
            raise FileExistsError(
                f"❌ ALREADY AT THE TOP LEVEL OF THE VOLUME: {bag_name}"
            )
        in_sync.rename(at_top_level)
    receipt_file.rename(batch_directory.joinpath("STAGE_3_COMPLETE", receipt_file.name))
    logger.info(f"✅ BACKED UP: {bag_name} ({staff_url(digital_object_uri)})")
    return {
        "bag": bag_name,
        "batch": batch_directory.name,
        "reference": load_batch(batch_directory).get("reference"),
        "accession": cascflow.accession_identifier(accession),
        "digital_object": staff_url(digital_object_uri),
    }


def finalize(context: str, report: Path | None = None) -> bool:
    """Finalize every receipted bag. A bag that fails is reported and left
    for the next run; the rest carry on. Returns whether every bag
    succeeded. With `report`, writes a JSON list of results, each saying
    whether its batch is now complete."""
    check_directories(context)
    results = []
    for receipt_file in sorted(receipt_path(context).glob("*.json")):
        bag_name = receipt_file.name.removesuffix(".json")
        try:
            results.append(finalize_bag(context, receipt_file))
        except Exception as exception:  # noqa: BLE001 -- reported, retried next run
            logger.exception(f"❌ NOT FINALIZED: {bag_name}")
            try:
                batch_directory = find_batch(context, bag_name)
                batch = batch_directory.name
                reference = load_batch(batch_directory).get("reference")
            except Exception:  # noqa: BLE001
                batch = reference = None
            results.append(
                {
                    "bag": bag_name,
                    "batch": batch,
                    "reference": reference,
                    "error": str(exception),
                }
            )
    for result in results:
        if result["batch"] is not None:
            result["batch_complete"] = batch_is_complete(
                batches_path(context).joinpath(result["batch"])
            )
    if not results:
        logger.info("☑️ NO RECEIPTS TO FINALIZE")
    if report is not None:
        report.write_text(json.dumps(results, indent=2) + "\n")
    return all("error" not in result for result in results)
