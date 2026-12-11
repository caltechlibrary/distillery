# file: distillery.py
# DIGITAL OBJECT PRESERVATION WORKFLOW

import argparse
import contextlib
import datetime
import hashlib
import json
import logging
import os
import posixpath
import shutil
import tempfile
import unicodedata

from pathlib import Path
from decouple import Config, Csv, RepositoryIni  # pypi: python-decouple

import athanor
import cascflow
import backup

parser = argparse.ArgumentParser(
    description="Digital preservation and intake backup workflows for Caltech Archives."
)
parser.add_argument(
    "--settings",
    default=None,
    help="Path to settings.ini file (optional). Defaults to settings.ini next to distillery.py.",
)
subparsers = parser.add_subparsers(dest="workflow", required=True)


def add_context_argument(subparser: argparse.ArgumentParser) -> None:
    subparser.add_argument(
        "--context", required=True, help="String. Supply a volume name."
    )


# workflow: preservation
preservation_parser = subparsers.add_parser(
    "preservation",
    help="Preserve digital objects described in ArchivesSpace as OCFL objects.",
)
preservation_subparsers = preservation_parser.add_subparsers(
    dest="command", required=True
)
add_context_argument(
    preservation_subparsers.add_parser(
        "validate", help="Validate connections, files, and data."
    )
)
add_context_argument(
    preservation_subparsers.add_parser(
        "execute", help="Execute the preservation process."
    )
)

# workflow: backup
backup_parser = subparsers.add_parser(
    "backup",
    help="Back up deliveries on an intake volume exactly as received.",
)
backup_subparsers = backup_parser.add_subparsers(dest="command", required=True)
add_context_argument(
    backup_subparsers.add_parser(
        "validate", help="Check the deliveries waiting to be backed up."
    )
)
backup_execute_parser = backup_subparsers.add_parser(
    "execute", help="Bag each delivery and move it where it is uploaded."
)
add_context_argument(backup_execute_parser)
backup_execute_parser.add_argument(
    "--reference",
    help="String. Recorded with the batch and reported by finalize, such as an issue number.",
)
backup_finalize_parser = backup_subparsers.add_parser(
    "finalize",
    help="Record each confirmed bag in ArchivesSpace and move it to the top of the volume.",
)
add_context_argument(backup_finalize_parser)
backup_finalize_parser.add_argument(
    "--report",
    help="Path. Write a JSON list of the bags finalized, or not, to this file.",
)

args = None
config = cascflow.config
logger = logging.getLogger("distillery")

DISTILLERY_SETTINGS_SPEC = [
    {"key": "ARCHIVESSPACE_API_URL", "kind": "url"},
    {"key": "ARCHIVESSPACE_USERNAME", "kind": "string"},
    {"key": "ARCHIVESSPACE_PASSWORD", "kind": "string"},
    {"key": "ARCHIVESSPACE_STAFF_URL", "kind": "url"},
    {"key": "ARCHIVESSPACE_REPOSITORY_ID", "kind": "int", "required": False},
    {"key": "AWS_ACCESS_KEY_ID", "kind": "string"},
    {"key": "AWS_SECRET_ACCESS_KEY", "kind": "string"},
    {"key": "RESOLVER_BUCKET", "kind": "string"},
    {"key": "OUR_NMA", "kind": "url"},
    {"key": "OUR_NAAN", "kind": "string"},
    {"key": "OUR_SHOULDER", "kind": "string", "required": False},
    {"key": "ARK_BLADE_LENGTH", "kind": "int", "required": False},
    {"key": "SOURCE_MOUNT_PARENT", "kind": "directory"},
    {"key": "RELATIVE_SOURCE_DIRECTORY", "kind": "string"},
    {"key": "RELATIVE_BATCH_DIRECTORY", "kind": "string"},
    {"key": "FILES_TO_REMOVE", "kind": "csv", "required": False},
    {"key": "PRESERVATION_MOUNT_POINT", "kind": "directory"},
    {"key": "RELATIVE_OCFL_STORAGE_DIRECTORY", "kind": "string"},
    {"key": "RELATIVE_OCFL_STAGING_DIRECTORY", "kind": "string"},
    {"key": "PRESERVATION_VAULT_BASE_URL", "kind": "url"},
    # needed only for batches that contain video (see ADR 0007)
    {"key": "FFMPEG_PATH", "kind": "executable", "required": False},
    {"key": "FFPROBE_PATH", "kind": "executable", "required": False},
]

# OCFL Extension 0007 (N Tuple Omit Prefix Storage Layout) configuration.
# Fixed architectural choices, not per-environment settings -- see
# ADR 0002. OCFL_VERSION_PADDING in particular must
# never change for an object once its first version exists.
OCFL_DELIMITER = "/"
OCFL_TUPLE_SIZE = 3
OCFL_NUMBER_OF_TUPLES = 2
OCFL_VERSION_PADDING = 4
OCFL_DIGEST_ALGORITHM = "sha256"

# OCFL storage root conformance (ADR 0002).
OCFL_STORAGE_ROOT_VERSION = "1.1"
OCFL_LAYOUT_DESCRIPTION = (
    "The OCFL Storage Layout Extension 0007 defines a flat list of "
    "storage root paths such that each OCFL object identifier, once an "
    "optional prefix is removed, is used to derive an n-tuple path "
    "segment; the remainder is retained as the final path segment."
)


def mint_ark_for_archival_object(archival_object: dict) -> str | None:
    import arkminter

    nma = config("OUR_NMA", default="").strip()
    naan = config("OUR_NAAN", default="").strip()
    if not nma or not naan:
        logger.warning(
            "⚠️ OUR_NMA OR OUR_NAAN NOT CONFIGURED; SKIPPING ARK MINTING: %s",
            archival_object.get("component_id", ""),
        )
        return None

    # Validate existing ARK (returns None if doesn't exist or is invalid)
    existing_ark = arkminter.get_existing_our_ark(archival_object, naan)
    if existing_ark:
        logger.info(
            "⊘ SKIPPING ARK MINTING (EXISTING ARK FOUND): %s → %s",
            archival_object.get("component_id", ""),
            existing_ark,
        )
        return None

    s3_client = cascflow.establish_s3_connection()
    if s3_client is None:
        raise RuntimeError("Failed to establish S3 connection")

    redirect_location = (
        config("ARCHIVESSPACE_STAFF_URL").rstrip("/")
        + f"/resolve/readonly?uri={archival_object['uri']}"
    )

    # Mint stub ARK with minimal metadata (title only)
    minted_ark = arkminter.mint_ark(
        bucket_name=config("RESOLVER_BUCKET"),
        redirect_target=redirect_location,
        nma=nma,
        naan=naan,
        title=str(archival_object.get("title", "")),
        shoulder=config("OUR_SHOULDER", default=""),
        blade_length=config("ARK_BLADE_LENGTH", default=6, cast=int),
        s3_client=s3_client,
    )

    # Set external_ark_url on archival_object
    archival_object["external_ark_url"] = f"https://{nma}/{minted_ark}"

    logger.info(f"✳️ ARK MINTED: {minted_ark}")
    return minted_ark


def ensure_digital_object(archival_object):
    """Ensure a digital object exists for the archival object."""
    digital_object_instances = [
        i for i in archival_object["instances"] if "digital_object" in i
    ]
    digital_object_count = len(digital_object_instances)
    logger.debug(f"🐞 DIGITAL OBJECT COUNT: {digital_object_count}")
    if digital_object_count > 1:
        raise ValueError(
            "❌ MULTIPLE DIGITAL OBJECTS FOUND: {}".format(
                archival_object["component_id"]
            )
        )
    elif digital_object_count < 1:
        digital_object_uri, archival_object = cascflow.create_digital_object(
            archival_object
        )
    else:
        digital_object_uri = digital_object_instances[0]["digital_object"]["ref"]

    # returns new archival_object with digital_object instance included
    return digital_object_uri, archival_object


def chunk_hashes(path: Path, algorithms=("sha256", "md5")) -> dict:
    """Compute one or more hex digests for a file in a single read pass."""
    hashers = {algorithm: hashlib.new(algorithm) for algorithm in algorithms}
    with open(path, "rb") as f:
        # read the file in 8MB chunks to avoid memory issues with large files
        for chunk in iter(lambda: f.read(8 * 1024 * 1024), b""):
            for hasher in hashers.values():
                hasher.update(chunk)
    return {algorithm: hasher.hexdigest() for algorithm, hasher in hashers.items()}


def ocfl_storage_root() -> Path:
    """Return the OCFL storage root -- what the sync tool watches to mirror to
    S3."""
    return Path(config("PRESERVATION_MOUNT_POINT")).joinpath(
        config("RELATIVE_OCFL_STORAGE_DIRECTORY")
    )


def ocfl_staging_root() -> Path:
    """Return the staging directory used to build OCFL content before an
    atomic rename into ocfl_storage_root() -- a sibling on the same
    filesystem (required for os.rename() to be atomic), not watched by
    the sync tool."""
    return Path(config("PRESERVATION_MOUNT_POINT")).joinpath(
        config("RELATIVE_OCFL_STAGING_DIRECTORY")
    )


def ocfl_object_root(object_id: str) -> Path:
    """Return the local OCFL storage path for an OCFL object id."""
    return ocfl_storage_root().joinpath(
        cascflow.ocfl.object_root_path(
            object_id,
            delimiter=OCFL_DELIMITER,
            tuple_size=OCFL_TUPLE_SIZE,
            number_of_tuples=OCFL_NUMBER_OF_TUPLES,
        )
    )


def ocfl_storage_root_is_initialized(storage_root: Path) -> bool:
    """A storage root counts as initialized once it exists and has any
    content -- an empty (or not-yet-created) directory is fair game to
    initialize from scratch."""
    return storage_root.exists() and any(storage_root.iterdir())


def ocfl_storage_root_conformance_problems(storage_root: Path) -> list:
    """Check an already-initialized storage root against OCFL 1.1 §3.1 --
    the root conformance declaration, ocfl_layout.json, and the Extension
    0007 config must all be present and match this instance's configured
    parameters. Returns a list of human-readable problems (empty if fully
    conformant). Assumes storage_root exists and has content; callers
    should check ocfl_storage_root_is_initialized() first."""
    declaration_path = storage_root.joinpath(f"0=ocfl_{OCFL_STORAGE_ROOT_VERSION}")
    layout_path = storage_root.joinpath("ocfl_layout.json")
    extension_config_path = storage_root.joinpath(
        "extensions", cascflow.ocfl.OCFL_EXTENSION_0007_NAME, "config.json"
    )
    expected_declaration = f"ocfl_{OCFL_STORAGE_ROOT_VERSION}\n"
    expected_extension_config = cascflow.ocfl.build_extension_0007_config(
        delimiter=OCFL_DELIMITER,
        tuple_size=OCFL_TUPLE_SIZE,
        number_of_tuples=OCFL_NUMBER_OF_TUPLES,
    )

    problems = []
    if not declaration_path.exists():
        problems.append(f"missing root conformance declaration: {declaration_path}")
    elif declaration_path.read_text() != expected_declaration:
        problems.append(
            f"unexpected root conformance declaration content: {declaration_path}"
        )
    if not layout_path.exists():
        problems.append(f"missing ocfl_layout.json: {layout_path}")
    elif (
        json.loads(layout_path.read_text()).get("extension")
        != cascflow.ocfl.OCFL_EXTENSION_0007_NAME
    ):
        problems.append(
            "ocfl_layout.json does not reference "
            f"{cascflow.ocfl.OCFL_EXTENSION_0007_NAME}: {layout_path}"
        )
    if not extension_config_path.exists():
        problems.append(f"missing extension config: {extension_config_path}")
    elif json.loads(extension_config_path.read_text()) != expected_extension_config:
        problems.append(
            f"extension config does not match configured parameters: {extension_config_path}"
        )
    return problems


def validate_ocfl_storage_root() -> None:
    """Read-only check, called from the validate command. Warns (does not
    raise) if the storage root isn't initialized yet -- execute will
    create it. Raises if it has content but isn't conformant."""
    storage_root = ocfl_storage_root()
    if not ocfl_storage_root_is_initialized(storage_root):
        logger.warning(
            "⚠️ OCFL STORAGE ROOT NOT YET INITIALIZED; REQUIRED FILES WILL "
            f"BE CREATED ON EXECUTE: {storage_root}"
        )
        return
    problems = ocfl_storage_root_conformance_problems(storage_root)
    if problems:
        message = "❌ OCFL STORAGE ROOT NOT CONFORMANT"
        logger.error(message)
        for problem in problems:
            logger.error(f"❌ {problem}")
        raise cascflow.ValidationFailed(message)
    logger.debug(f"✅ OCFL STORAGE ROOT CONFORMANT: {storage_root}")


def initialize_ocfl_storage_root() -> None:
    """Called once at the start of execute, before the batch loop. Creates
    the OCFL 1.1 §3.1 storage-root files if the storage root is empty or
    doesn't exist yet. If it already has content, re-validates conformance
    and raises rather than writing into a broken/mismatched storage root."""
    storage_root = ocfl_storage_root()
    if not ocfl_storage_root_is_initialized(storage_root):
        storage_root.mkdir(parents=True, exist_ok=True)
        storage_root.joinpath(f"0=ocfl_{OCFL_STORAGE_ROOT_VERSION}").write_text(
            f"ocfl_{OCFL_STORAGE_ROOT_VERSION}\n"
        )
        storage_root.joinpath("ocfl_layout.json").write_text(
            json.dumps(
                {
                    "extension": cascflow.ocfl.OCFL_EXTENSION_0007_NAME,
                    "description": OCFL_LAYOUT_DESCRIPTION,
                },
                indent=2,
            )
            + "\n"
        )
        extension_directory = storage_root.joinpath(
            "extensions", cascflow.ocfl.OCFL_EXTENSION_0007_NAME
        )
        extension_directory.mkdir(parents=True, exist_ok=True)
        extension_directory.joinpath("config.json").write_text(
            json.dumps(
                cascflow.ocfl.build_extension_0007_config(
                    delimiter=OCFL_DELIMITER,
                    tuple_size=OCFL_TUPLE_SIZE,
                    number_of_tuples=OCFL_NUMBER_OF_TUPLES,
                ),
                indent=2,
            )
            + "\n"
        )
        logger.info(f"✳️ OCFL STORAGE ROOT INITIALIZED: {storage_root}")
        return
    problems = ocfl_storage_root_conformance_problems(storage_root)
    if problems:
        message = "❌ OCFL STORAGE ROOT NOT CONFORMANT"
        logger.error(message)
        for problem in problems:
            logger.error(f"❌ {problem}")
        raise cascflow.ValidationFailed(message)


def load_ocfl_inventory(object_root: Path, object_id: str) -> dict:
    """Load an object's current inventory.json, or start a fresh shell."""
    inventory_path = object_root.joinpath("inventory.json")
    if inventory_path.exists():
        return json.loads(inventory_path.read_text())
    return cascflow.ocfl.build_inventory(
        object_id, digest_algorithm=OCFL_DIGEST_ALGORITHM
    )


def write_ocfl_inventory_files(directory: Path, inventory: dict) -> None:
    """Write inventory.json and its digest sidecar into `directory`."""
    inventory_bytes = json.dumps(inventory, indent=2).encode()
    inventory_digest = hashlib.new(
        inventory["digestAlgorithm"], inventory_bytes
    ).hexdigest()
    sidecar_name = f"inventory.json.{inventory['digestAlgorithm']}"
    directory.joinpath("inventory.json").write_bytes(inventory_bytes)
    directory.joinpath(sidecar_name).write_text(f"{inventory_digest} inventory.json\n")


def write_current_ocfl_inventory(
    object_root: Path, inventory: dict, staging_root: Path
) -> None:
    """Atomically replace the object root's current inventory.json (+
    sidecar), and ensure the OCFL object declaration file exists.

    Stages the new inventory in a temporary directory under
    `staging_root` (same filesystem as `object_root`) and os.rename()s
    each file into place, so nothing watching the storage root ever sees
    a partially-written file.
    """
    staging_dir = Path(tempfile.mkdtemp(dir=staging_root))
    try:
        write_ocfl_inventory_files(staging_dir, inventory)
        sidecar_name = f"inventory.json.{inventory['digestAlgorithm']}"
        object_root.mkdir(parents=True, exist_ok=True)
        os.rename(
            staging_dir.joinpath("inventory.json"),
            object_root.joinpath("inventory.json"),
        )
        os.rename(
            staging_dir.joinpath(sidecar_name), object_root.joinpath(sidecar_name)
        )
    finally:
        shutil.rmtree(staging_dir, ignore_errors=True)

    declaration_path = object_root.joinpath("0=ocfl_object_1.1")
    if not declaration_path.exists():
        declaration_path.write_text("ocfl_object_1.1\n")


def build_metadata_filename(archival_object: dict) -> str:
    """Return the OCFL logical path for archival_object's metadata snapshot,
    namespaced by its Component Unique Identifier so it can never collide
    across archival objects sharing the same OCFL storage root."""
    return f"_metadata-{archival_object['component_id']}.json"


def item_filepaths(item: Path) -> dict:
    """Return {logical path: source filepath} for one top-level source entry.

    A file at the top level keeps its own name. A directory's name says
    which archival object it is and is left out, and every file beneath it
    keeps its path relative to that directory, subdirectories included
    (ADR 0008). Logical paths use "/" and are sorted.
    """
    if item.is_file():
        return {item.name: item}
    if not item.is_dir():
        return {}
    return {
        path.relative_to(item).as_posix(): path
        for path in sorted(item.rglob("*"))
        if path.is_file()
    }


def build_version_files(
    archival_object: dict, filepaths_by_logical_path: dict
) -> tuple:
    """Return (digests, fixity, source_by_logical_path, archival_object_bytes)
    describing one new OCFL version for archival_object's preservation
    files plus a metadata snapshot (see build_metadata_filename()).

    `filepaths_by_logical_path` maps logical path -> source filepath (see
    item_filepaths()).
    `digests` maps logical path -> sha256 digest (the OCFL manifest digest).
    `fixity` maps "md5" -> {logical path: md5 digest} (see ADR 0004).
    """
    digests = {}
    fixity_md5 = {}
    source_by_logical_path = {}

    for logical_path, filepath in filepaths_by_logical_path.items():
        file_digests = chunk_hashes(filepath)
        digests[logical_path] = file_digests["sha256"]
        fixity_md5[logical_path] = file_digests["md5"]
        source_by_logical_path[logical_path] = filepath

    archival_object_bytes = json.dumps(archival_object, indent=4).encode()
    metadata_filename = build_metadata_filename(archival_object)
    digests[metadata_filename] = hashlib.sha256(archival_object_bytes).hexdigest()
    fixity_md5[metadata_filename] = hashlib.md5(archival_object_bytes).hexdigest()

    return (
        digests,
        {"md5": fixity_md5},
        source_by_logical_path,
        archival_object_bytes,
    )


def resolve_ocfl_user() -> tuple:
    """Resolve the (name, address) to attribute a new OCFL version to.

    GITHUB_ACTOR is always present as a default environment variable when
    running under GitHub Actions -- used directly as both the triggering
    user's name and the base of their GitHub profile URL. Falls back to
    identifying the pipeline itself when run from the command line.
    """
    actor = os.environ.get("GITHUB_ACTOR", "").strip()
    if actor:
        return actor, f"https://github.com/{actor}"
    return "distillery", "https://github.com/caltechlibrary/distillery"


def write_ocfl_version(archival_object: dict, filepaths_by_logical_path: dict) -> dict:
    """Add a new OCFL version for archival_object's preservation files
    ({logical path: source filepath}) plus a metadata snapshot; write it under
    the OCFL storage root.

    Builds the new version's content in a temporary staging directory
    (ocfl_staging_root()), then os.rename()s the whole thing into place in
    one atomic step -- anything watching the storage root (the sync tool)
    only ever sees a complete version directory appear, never a partial
    one.

    Returns the updated inventory dict (already written to disk).
    """
    object_id = cascflow.ark_base_compact_name(archival_object["external_ark_url"])
    object_root = ocfl_object_root(object_id)
    inventory = load_ocfl_inventory(object_root, object_id)
    existing_digests = set(inventory["manifest"].keys())

    digests, fixity, source_by_logical_path, archival_object_bytes = (
        build_version_files(archival_object, filepaths_by_logical_path)
    )
    metadata_filename = build_metadata_filename(archival_object)
    user_name, user_address = resolve_ocfl_user()

    inventory = cascflow.ocfl.add_version(
        inventory,
        files=digests,
        created=datetime.datetime.now(datetime.timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        ),
        user_name=user_name,
        user_address=user_address,
        version_padding=OCFL_VERSION_PADDING,
        fixity=fixity,
    )
    version_id = inventory["head"]

    staging_root = ocfl_staging_root()
    staging_root.mkdir(parents=True, exist_ok=True)
    staging_dir = Path(tempfile.mkdtemp(dir=staging_root))
    try:
        content_dir = staging_dir.joinpath("content")
        for logical_path, digest in digests.items():
            if digest in existing_digests:
                continue
            destination = content_dir.joinpath(logical_path)
            destination.parent.mkdir(parents=True, exist_ok=True)
            if logical_path == metadata_filename:
                destination.write_bytes(archival_object_bytes)
            else:
                shutil.copy2(source_by_logical_path[logical_path], destination)
        write_ocfl_inventory_files(staging_dir, inventory)

        object_root.mkdir(parents=True, exist_ok=True)
        os.rename(staging_dir, object_root.joinpath(version_id))
    except BaseException:
        shutil.rmtree(staging_dir, ignore_errors=True)
        raise

    write_current_ocfl_inventory(object_root, inventory, staging_root)
    logger.info(
        f"☑️  OCFL VERSION WRITTEN: {version_id} → {vault_object_root_url(inventory)}"
    )
    return inventory


# ArchivesSpace file_version.use_statement for the OCFL object root, a
# custom enumeration value that has to exist in the ArchivesSpace instance
# before it will accept a record using it (see ADR 0005).
OCFL_OBJECT_ROOT_USE_STATEMENT = "OCFL-Object-Root"


def vault_object_root_url(inventory: dict) -> str:
    """Return the HTTPS URL of this object's OCFL object root in the vault
    gateway, which serves the preservation storage root to authenticated
    staff, so archivists can click through to it from the staff UI and the
    GitHub issue log. PRESERVATION_VAULT_BASE_URL is the gateway's root,
    under which the tuple path resolves directly; the trailing slash asks
    for the directory listing without a redirect."""
    return (
        f"{config('PRESERVATION_VAULT_BASE_URL').rstrip('/')}/"
        f"{ocfl_object_root_path(inventory)}/"
    )


def construct_vault_file_version(inventory: dict) -> dict:
    """Build the ArchivesSpace file_version pointing at this object's OCFL
    object root in the vault gateway."""
    return {
        "file_uri": vault_object_root_url(inventory),
        "use_statement": OCFL_OBJECT_ROOT_USE_STATEMENT,
        "publish": False,
    }


OCFL_MANIFEST_NOTE_TYPE = "altformavail"  # "Existence and Location of Copies"

# Fullwidth solidus, standing in for "/" throughout the manifest note's
# label so the real path separators there read unambiguously; also used to
# replace any literal "/" occurring within a path segment's own value.
FULLWIDTH_SOLIDUS = "／"
EM_SPACE = " "


def ocfl_object_root_path(inventory: dict) -> str:
    """Return the OCFL object's Extension 0007 path relative to the storage
    root -- the tuple segments through the object root directory, joined
    with "/". Shared by the vault file_version and
    ocfl_relative_storage_path()."""
    return cascflow.ocfl.object_root_path(
        inventory["id"],
        delimiter=OCFL_DELIMITER,
        tuple_size=OCFL_TUPLE_SIZE,
        number_of_tuples=OCFL_NUMBER_OF_TUPLES,
    )


def ocfl_relative_storage_path(inventory: dict) -> str:
    """Return the OCFL object's storage path relative to
    PRESERVATION_MOUNT_POINT's own parent -- starting from the mounted
    volume's own name through the object root directory -- joined with
    "/". Used for the
    manifest note's label, which tells staff where the object lives on the
    NAS itself rather than behind the vault gateway."""
    return "/".join(
        (
            Path(config("PRESERVATION_MOUNT_POINT")).name,
            config("RELATIVE_OCFL_STORAGE_DIRECTORY"),
            ocfl_object_root_path(inventory),
        )
    )


def build_inventory_manifest_note_label(inventory: dict) -> str:
    """Build the manifest note's label: the OCFL object's on-disk path
    (mounted volume name, storage directory, tuple path, and
    object root directory name, joined by the fullwidth solidus for
    legibility), followed by the current head version."""
    segments = ocfl_relative_storage_path(inventory).split("/")
    path = FULLWIDTH_SOLIDUS.join(
        segment.replace("/", FULLWIDTH_SOLIDUS) for segment in segments
    )
    return f"{path}{EM_SPACE}(latest: {inventory['head']})"


def build_inventory_manifest_note(inventory: dict) -> dict:
    """Build the unpublished ArchivesSpace note summarizing an object's
    current OCFL inventory contents (see ADR 0005)."""
    head = inventory["head"]
    state = inventory["versions"][head]["state"]
    # Sorted (not iterated from `state` as-is, which is keyed by digest) so
    # this reads naturally for a human -- filenames alphabetically, not
    # shuffled by hash value.
    lines = sorted(
        logical_path
        for logical_paths in state.values()
        for logical_path in logical_paths
    )
    return {
        "jsonmodel_type": "note_digital_object",
        "type": OCFL_MANIFEST_NOTE_TYPE,
        "label": build_inventory_manifest_note_label(inventory),
        "content": ["\n".join(lines)],
        "publish": False,
    }


def update_inventory_manifest_note(digital_object: dict, inventory: dict) -> dict:
    """Replace (or add) the digital_object's OCFL inventory manifest note.

    Regenerated/overwritten on every update, not appended (§2). Matched by
    note type rather than label, since the label now embeds the current
    head version and so changes on every call."""
    note = build_inventory_manifest_note(inventory)
    notes = [
        n
        for n in digital_object.get("notes", [])
        if not (
            n.get("jsonmodel_type") == "note_digital_object"
            and n.get("type") == OCFL_MANIFEST_NOTE_TYPE
        )
    ]
    notes.append(note)
    digital_object["notes"] = notes
    return digital_object


def process_archival_object_preservation_files(
    archival_object: dict, digital_object_uri: str, filepaths_by_logical_path: dict
) -> None:
    """Write a new OCFL version for archival_object's preservation files,
    then update ArchivesSpace: a file_version pointing at the object root
    in the vault gateway, plus a regenerated unpublished manifest note
    (see ADR 0005)."""
    inventory = write_ocfl_version(archival_object, filepaths_by_logical_path)

    file_versions = [construct_vault_file_version(inventory)]
    cascflow.save_digital_object_file_versions(archival_object, file_versions)

    # re-fetch fresh so the note update POSTs a current lock_version, since
    # save_digital_object_file_versions already POSTed the digital_object once
    digital_object = cascflow.archivesspace_get(digital_object_uri).json()
    digital_object = update_inventory_manifest_note(digital_object, inventory)
    cascflow.archivesspace_post(digital_object_uri, digital_object)
    logger.info(f"☑️  DIGITAL OBJECT NOTE UPDATED: {digital_object_uri}")


def validate_settings_for_preservation(settings_validation_results: dict) -> None:
    missing = settings_validation_results.get("missing", [])
    invalid = settings_validation_results.get("invalid", [])
    if missing:
        message = "❌ REQUIRED SETTINGS NOT SET"
        logger.error(message)
        for setting in missing:
            logger.error(f"❌ {setting['key']}: {setting['detail']}")
    if invalid:
        message = "❌ INVALID SETTINGS VALUES"
        logger.error(message)
        for setting in invalid:
            logger.error(f"❌ {setting['key']}: {setting['detail']}")
    if missing or invalid:
        raise cascflow.ValidationFailed("❌ SETTINGS VALIDATION FAILED")

    logger.debug("✅ ALL REQUIRED SETTINGS ARE SET AND USABLE")


def validate_digital_files_for_preservation(validation_results: dict) -> None:
    # Distillery writes a _metadata-{component_id}.json snapshot at the top
    # of each OCFL version's content (ADR 0003); a source file with that
    # exact name directly in the item directory would silently collide
    # with it. One in a subdirectory has its own logical path and doesn't.
    # Relies on each top-level source entry's own name (entry.stem) being
    # byte-identical to its component_id -- true today (both come from the
    # same ArchivesSpace lookup), but nothing enforces it explicitly.
    def validate_no_reserved_filename_conflicts(source_path: Path) -> None:
        conflicts = sorted(
            str(entry.joinpath(f"_metadata-{entry.stem}.json"))
            for entry in source_path.iterdir()
            if entry.is_dir()
            and entry.joinpath(f"_metadata-{entry.stem}.json").is_file()
        )
        if conflicts:
            message = "❌ RESERVED FILENAME '_metadata-*.json' FOUND IN SOURCE FILES"
            logger.error(message)
            for conflict in conflicts:
                logger.error(f"❌ {conflict}")
            raise cascflow.ValidationFailed(message)

    # Return total bytes for one top-level archival-object entry.
    def get_entry_size_bytes(entry: Path) -> int:
        if entry.is_file():
            return entry.stat().st_size
        if entry.is_dir():
            return sum(
                filepath.stat().st_size
                for filepath in entry.rglob("*")
                if filepath.is_file()
            )
        return 0

    # Compare each top-level entry size against free bytes on the temp directory mount,
    # since that is where the build_directory will be created during execute.
    def validate_available_storage_for_archival_objects(source_path: Path) -> None:
        # Warn/fail thresholds based on ratio-to-free-space and projected free-space floors.
        warning_threshold_ratio = 0.80
        fail_threshold_ratio = 0.90
        staging_overhead_ratio = 1.05
        warning_free_floor_bytes = 20 * (1024**3)
        fail_free_floor_bytes = 5 * (1024**3)
        preservation_mount = config("PRESERVATION_MOUNT_POINT")
        free_bytes = shutil.disk_usage(preservation_mount).free
        logger.info(
            f"💽 AVAILABLE DISK SPACE ON PRESERVATION_MOUNT_POINT ({preservation_mount}): {free_bytes / (1024**3):.2f} GiB"
        )

        oversized_entries = []
        near_capacity_entries = []

        for entry in sorted(source_path.iterdir(), key=lambda p: p.name):
            if not entry.exists():
                continue
            entry_size_bytes = get_entry_size_bytes(entry)
            if entry_size_bytes == 0:
                continue
            usage_ratio = (
                entry_size_bytes / free_bytes if free_bytes > 0 else float("inf")
            )
            # Account for staging/log overhead when estimating post-copy free space.
            projected_bytes_needed = int(entry_size_bytes * staging_overhead_ratio)
            projected_free_bytes = free_bytes - projected_bytes_needed
            if (
                usage_ratio >= fail_threshold_ratio
                or projected_free_bytes < fail_free_floor_bytes
            ):
                oversized_entries.append(
                    (entry.name, entry_size_bytes, usage_ratio, projected_free_bytes)
                )
            elif (
                usage_ratio >= warning_threshold_ratio
                or projected_free_bytes < warning_free_floor_bytes
            ):
                near_capacity_entries.append(
                    (entry.name, entry_size_bytes, usage_ratio, projected_free_bytes)
                )

        for (
            entry_name,
            entry_size_bytes,
            usage_ratio,
            projected_free_bytes,
        ) in near_capacity_entries:
            logger.warning(
                "⚠️ ARCHIVAL OBJECT APPROACHES AVAILABLE SPACE: "
                f"{entry_name} ({entry_size_bytes / (1024**3):.2f} GiB, "
                f"{usage_ratio * 100:.1f}% of free space, "
                f"projected free: {projected_free_bytes / (1024**3):.2f} GiB)"
            )

        if oversized_entries:
            message = "❌ INSUFFICIENT LOCAL SPACE FOR ONE OR MORE ARCHIVAL OBJECTS"
            logger.error(message)
            for (
                entry_name,
                entry_size_bytes,
                usage_ratio,
                projected_free_bytes,
            ) in oversized_entries:
                logger.error(
                    f"❌ {entry_name} requires {entry_size_bytes / (1024**3):.2f} GiB "
                    f"({usage_ratio * 100:.1f}% of free space, "
                    f"projected free: {projected_free_bytes / (1024**3):.2f} GiB)"
                )
            raise cascflow.ValidationFailed(message)

    eligible_archival_objects = validation_results.get("eligible_archival_objects", {})
    ineligible_archival_objects = validation_results.get(
        "ineligible_archival_objects", []
    )
    # cascflow's own file count and nested and empty directory lists look
    # only one level down; Distillery preserves subdirectories (ADR 0008),
    # so it counts every file beneath each item itself.
    source_path = validation_results["source_path"]
    filepaths_by_item = {
        entry: item_filepaths(entry)
        for entry in sorted(source_path.iterdir(), key=lambda p: p.name)
    }
    file_count = sum(
        len(filepaths_by_logical_path)
        for filepaths_by_logical_path in filepaths_by_item.values()
    )
    empty_items = [
        entry
        for entry, filepaths_by_logical_path in filepaths_by_item.items()
        if entry.is_dir() and not filepaths_by_logical_path
    ]
    ## messaging
    if eligible_archival_objects:
        logger.info(
            f"{next(iter(eligible_archival_objects))}{', …' if len(eligible_archival_objects) > 1 else ''}"
        )
        for component_id in eligible_archival_objects.keys():
            logger.info(f"🉑 {component_id}")
        logger.info(f"🗂 ARCHIVAL OBJECT COUNT: {len(eligible_archival_objects)}")
        logger.info(f"📄 FILE COUNT: {file_count}")
    ## validation and messaging
    if file_count == 0:
        message = "❌ NO FILES FOUND"
        logger.error(message)
        raise cascflow.ValidationFailed(message)
    if ineligible_archival_objects:
        message = "❌ INELIGIBLE ARCHIVAL OBJECTS FOUND"
        logger.error(message)
        for ineligible_archival_object in ineligible_archival_objects:
            logger.error(f"❌ {ineligible_archival_object['detail']}")
        raise cascflow.ValidationFailed(message)
    if empty_items:
        message = "❌ EMPTY DIRECTORIES FOUND"
        logger.error(message)
        for empty_item in empty_items:
            logger.error(f"❌ {empty_item}")
        raise cascflow.ValidationFailed(message)
    validate_no_reserved_filename_conflicts(source_path)
    warn_about_single_directory_items(source_path, filepaths_by_item)
    warn_about_empty_subdirectories(source_path, filepaths_by_item)
    warn_about_unportable_paths(filepaths_by_item)
    validate_available_storage_for_archival_objects(source_path)


def warn_about_single_directory_items(
    source_path: Path, filepaths_by_item: dict
) -> None:
    """Warn about each item directory that holds one directory and nothing
    else, such as a ZIP’s wrapper folder. It is preserved as it is, which
    keeps the original files apart from the metadata snapshot; the warning
    asks someone to check that it is wanted."""
    for entry in filepaths_by_item:
        if not entry.is_dir():
            continue
        children = list(entry.iterdir())
        if len(children) == 1 and children[0].is_dir():
            logger.warning(
                f"⚠️ ONLY ONE DIRECTORY IN {entry.name}; ITS FILES WILL BE "
                f"PRESERVED UNDER content/{children[0].name}/"
            )


def warn_about_empty_subdirectories(source_path: Path, filepaths_by_item: dict) -> None:
    """Warn about directories inside an item that hold no files at any
    depth. OCFL records files, not directories, so they are not preserved.
    Lists only the outermost of each set of nested empty directories."""
    empty_directories = []
    for entry, filepaths_by_logical_path in filepaths_by_item.items():
        if not entry.is_dir():
            continue
        # every directory that holds a file at some depth
        holding_files = {
            parent
            for logical_path in filepaths_by_logical_path
            for parent in Path(logical_path).parents
        }
        for directory in sorted(path for path in entry.rglob("*") if path.is_dir()):
            relative = directory.relative_to(entry)
            if relative in holding_files:
                continue
            if any(directory.is_relative_to(empty) for empty in empty_directories):
                continue
            empty_directories.append(directory)
    if empty_directories:
        logger.warning("⚠️ EMPTY DIRECTORIES WILL NOT BE PRESERVED")
        for directory in empty_directories:
            logger.warning(f"⚠️ {directory.relative_to(source_path)}/")


# A logical path longer than this may not fit when the object is copied out
# of preservation storage: the object's own path inside the storage root,
# such as "b3x/q7z/b3xq7z/v0001/content/", adds 29 characters, and Windows
# still limits a full path to 260 by default.
LONG_LOGICAL_PATH_CHARACTERS = 200
# Most filesystems, the NAS's included, limit one name to 255 bytes.
LONG_NAME_BYTES = 255
# Characters Windows and SMB can't store in a name. Through SMB, macOS
# stores them as look-alike private-use characters instead, so the name
# a person sees elsewhere no longer matches.
WINDOWS_RESERVED_CHARACTERS = set('<>:"\\|?*')


def path_portability_problems(logical_path: str) -> list:
    """Return the reasons a logical path may not copy cleanly to another
    filesystem, or an empty list."""
    problems = []
    if not unicodedata.is_normalized("NFC", logical_path):
        problems.append(
            "not in Unicode NFC form, so it may not match the same name typed "
            "or copied on another system"
        )
    if len(logical_path) > LONG_LOGICAL_PATH_CHARACTERS:
        problems.append(
            f"{len(logical_path)} characters long, over {LONG_LOGICAL_PATH_CHARACTERS}"
        )
    for name in logical_path.split("/"):
        if len(name.encode()) > LONG_NAME_BYTES:
            problems.append(f"a name over {LONG_NAME_BYTES} bytes: {name}")
        reserved = sorted(
            {c for c in name if c in WINDOWS_RESERVED_CHARACTERS or ord(c) < 32}
        )
        if reserved:
            problems.append(
                f"characters Windows can’t store in {name!r}: "
                + " ".join(repr(c) for c in reserved)
            )
        if name.endswith((" ", ".")):
            problems.append(f"a name ending in a space or period: {name!r}")
    return problems


def warn_about_unportable_paths(filepaths_by_item: dict) -> None:
    """Warn about logical paths that may not copy cleanly to another
    filesystem, and about paths in one item that differ only in letter case
    or Unicode form, which overwrite each other on a filesystem that
    doesn’t tell them apart, such as macOS’s by default."""
    unportable = []
    lookalikes = []
    for entry, filepaths_by_logical_path in filepaths_by_item.items():
        seen = {}
        for logical_path in filepaths_by_logical_path:
            for problem in path_portability_problems(logical_path):
                unportable.append((entry.name, logical_path, problem))
            key = unicodedata.normalize("NFC", logical_path).casefold()
            if key in seen:
                lookalikes.append((entry.name, seen[key], logical_path))
            else:
                seen[key] = logical_path
    if unportable:
        logger.warning("⚠️ PATHS THAT MAY NOT COPY CLEANLY TO OTHER SYSTEMS")
        for item_name, logical_path, problem in unportable:
            logger.warning(f"⚠️ {item_name}: {logical_path} is {problem}")
    if lookalikes:
        logger.warning("⚠️ PATHS THAT DIFFER ONLY IN LETTER CASE OR UNICODE FORM")
        for item_name, first, second in lookalikes:
            logger.warning(f"⚠️ {item_name}: {first} and {second}")


def assess_videos(filepaths: list) -> dict:
    """Ask Athanor what to do with each video among filepaths (ADR 0007).

    Returns lists of athanor.Assessment under "transcode" (uncompressed
    video to replace with FFV1), "needs_review" (something would be lost in
    FFV1/MKV), and "keep" (lossy video, preserved as it is).
    """
    assessments = {"transcode": [], "needs_review": [], "keep": []}
    videos = [path for path in filepaths if path.suffix.lower() in athanor.VIDEO_EXTS]
    if not videos:
        return assessments
    ffprobe = config("FFPROBE_PATH", default="")
    if not ffprobe:
        message = "❌ FFPROBE_PATH IS NOT SET; IT IS NEEDED TO CHECK VIDEO FILES"
        logger.error(message)
        raise cascflow.ValidationFailed(message)
    for path in videos:
        assessment = athanor.assess(path, ffprobe=ffprobe)
        if not assessment.transcode:
            assessments["keep"].append(assessment)
        elif assessment.problems:
            assessments["needs_review"].append(assessment)
        else:
            assessments["transcode"].append(assessment)
    return assessments


def check_video_assessments(assessments: dict) -> None:
    """Raise when any video needs review, or when FFV1 transcoding is
    needed but FFMPEG_PATH is not set."""
    if assessments["needs_review"]:
        message = "❌ VIDEO FILES NEED REVIEW BEFORE PRESERVATION"
        logger.error(message)
        for assessment in assessments["needs_review"]:
            for problem in assessment.problems:
                logger.error(f"❌ {assessment.path.name}: {problem}")
        raise cascflow.ValidationFailed(message)
    if assessments["transcode"] and not config("FFMPEG_PATH", default=""):
        message = "❌ FFMPEG_PATH IS NOT SET; IT IS NEEDED TO TRANSCODE VIDEO FILES"
        logger.error(message)
        raise cascflow.ValidationFailed(message)


def validate_videos_for_preservation(source_path: Path) -> dict:
    """Report what will happen to each video in the batch (ADR 0007), and
    return the assessments (see assess_videos()).

    Logged at INFO, so the plan appears in the validation comment that
    archivists approve.
    """
    filepaths = sorted(path for path in source_path.rglob("*") if path.is_file())
    assessments = assess_videos(filepaths)
    for assessment in assessments["transcode"]:
        size = assessment.path.stat().st_size / (1024**3)
        logger.info(
            f"🎞️ TRANSCODE TO FFV1: {assessment.path.relative_to(source_path)} ({size:.2f} GiB)"
        )
    for assessment in assessments["keep"]:
        logger.info(
            f"🎞️ PRESERVE AS IS: {assessment.path.relative_to(source_path)} ({assessment.reason})"
        )
    check_video_assessments(assessments)
    return assessments


# A preview lists this many files in each directory, then a count of the
# rest, so that a directory of hundreds of images doesn't bury the
# structure.
PREVIEW_FILES_PER_DIRECTORY = 10


def render_content_tree(logical_paths: list) -> list:
    """Return `tree`-style lines for the given logical paths under a
    `content/` root, directories marked with a trailing "/"."""
    root = {}
    for logical_path in logical_paths:
        node = root
        *directories, name = logical_path.split("/")
        for directory in directories:
            node = node.setdefault(directory + "/", {})
        node[name] = None

    lines = ["content/"]

    def walk(node: dict, prefix: str) -> None:
        names = sorted(node, key=lambda name: name.rstrip("/"))
        file_names = [name for name in names if node[name] is None]
        hidden = set(file_names[PREVIEW_FILES_PER_DIRECTORY:])
        entries = [name for name in names if name not in hidden]
        if hidden:
            noun = "file" if len(hidden) == 1 else "files"
            entries.append(f"… and {len(hidden)} more {noun}")
        for index, name in enumerate(entries):
            last = index == len(entries) - 1
            lines.append(f"{prefix}{'└── ' if last else '├── '}{name}")
            if node.get(name) is not None:
                walk(node[name], prefix + ("    " if last else "│   "))

    walk(root, "")
    return lines


def log_content_previews(source_path: Path, assessments: dict) -> None:
    """Log, for each item, the tree of what its OCFL version’s content/
    directory will hold: its files, with videos replaced as
    planned_logical_paths() describes, and the metadata snapshot. Each
    tree is a fenced code block, so it keeps its layout in the GitHub
    issue comment that shows the validation results."""
    for entry in sorted(source_path.iterdir(), key=lambda p: p.name):
        filepaths_by_logical_path = item_filepaths(entry)
        if not filepaths_by_logical_path:
            continue
        logical_paths = planned_logical_paths(
            filepaths_by_logical_path, assessments
        ) + [build_metadata_filename({"component_id": entry.stem})]
        logger.info(f"🌳 {entry.name}")
        logger.info("```text")
        for line in render_content_tree(logical_paths):
            logger.info(line)
        logger.info("```")


def verified_checksum_files(videos: list, filepaths: list) -> set:
    """Check each video against its saved <video>.md5 file among filepaths,
    and return the checksum files that matched.

    A mismatch raises, which stops the batch before anything is written.
    """
    present = set(filepaths)
    checksum_files = set()
    for video in videos:
        checksum_file = video.with_name(f"{video.name}.md5")
        if checksum_file not in present:
            continue
        saved = checksum_file.read_text(errors="replace").split()
        calculated = chunk_hashes(video, ("md5",))["md5"]
        if not saved or saved[0].lower() != calculated:
            message = f"❌ MD5 FILE MISMATCH: {video.name}"
            logger.error(message)
            logger.error(f"❌ {video.name}: {calculated}")
            logger.error(f"❌ {checksum_file.name}: {saved[0] if saved else '(empty)'}")
            raise cascflow.ValidationFailed(message)
        logger.debug(f"✅ MD5 FILE MATCH: {video.name}")
        checksum_files.add(checksum_file)
    return checksum_files


def sibling_logical_path(logical_path: str, name: str) -> str:
    """Return the logical path of a file named `name` in the same directory
    as `logical_path`."""
    parent = posixpath.dirname(logical_path)
    return f"{parent}/{name}" if parent else name


def preserved_video_names(assessments: dict, filepaths_by_logical_path: dict) -> dict:
    """Return {source path: [names]} for each video in
    `filepaths_by_logical_path` that is transcoded, naming the FFV1 MKV and
    TRANSCODE.md log that replace it,
    and {source path: []} for each video's .md5 file that is dropped.

    Videos preserved as they are stay, and their .md5 files are dropped
    once checked; transcoded videos are replaced, and their .md5 files are
    dropped too, since Athanor records both checksums in the log.
    """
    present = set(filepaths_by_logical_path.values())
    replaced = {}
    for transcoded, group in ((True, "transcode"), (False, "keep")):
        for assessment in assessments[group]:
            video = assessment.path
            if video not in present:
                continue
            checksum_file = video.with_name(f"{video.name}.md5")
            if checksum_file in present:
                replaced[checksum_file] = []
            if transcoded:
                replaced[video] = [
                    path.name for path in athanor.output_paths(video, video.parent)
                ]
    return replaced


def planned_logical_paths(filepaths_by_logical_path: dict, assessments: dict) -> list:
    """Return the sorted logical paths an item's OCFL version will hold,
    not counting the metadata snapshot: `filepaths_by_logical_path` with
    each uncompressed video replaced by its FFV1 MKV and log, and every video's .md5 file
    left out (ADR 0007)."""
    replaced = preserved_video_names(assessments, filepaths_by_logical_path)
    planned = []
    for logical_path, path in filepaths_by_logical_path.items():
        if path in replaced:
            planned.extend(
                sibling_logical_path(logical_path, name) for name in replaced[path]
            )
        else:
            planned.append(logical_path)
    return sorted(planned)


@contextlib.contextmanager
def transcoded_videos(filepaths_by_logical_path: dict):
    """Yield `filepaths_by_logical_path` with each uncompressed
    video replaced by its verified FFV1 MKV and TRANSCODE.md log (ADR
    0007), and with every video’s .md5 file left out. The MKV and log take
    the video’s place in its own directory.

    Athanor checks each transcoded video against its .md5 file and records
    both checksums in the log; each video preserved as it is gets checked
    here, and the inventory’s fixity block carries its MD5 from then on. Any
    failure raises, which stops the batch before anything is written. The
    MKVs are built in working directories under ocfl_staging_root(), on the
    same volume the OCFL version is copied to, one for each video so that
    videos of the same name in different directories don’t collide, and
    removed on exit.
    """
    filepaths = list(filepaths_by_logical_path.values())
    assessments = assess_videos(filepaths)
    check_video_assessments(assessments)
    checksum_files = verified_checksum_files(
        [assessment.path for assessment in assessments["keep"]], filepaths
    )
    if not assessments["transcode"]:
        yield {
            logical_path: path
            for logical_path, path in filepaths_by_logical_path.items()
            if path not in checksum_files
        }
        return

    logical_path_by_source = {
        path: logical_path for logical_path, path in filepaths_by_logical_path.items()
    }
    # a transcoded video's MKV or log can't take the name of a file
    # already beside it, or of another video's
    planned = planned_logical_paths(filepaths_by_logical_path, assessments)
    conflicts = sorted({path for path in planned if planned.count(path) > 1})
    if conflicts:
        message = (
            f"❌ TRANSCODED FILENAME ALREADY IN SOURCE FILES: {', '.join(conflicts)}"
        )
        logger.error(message)
        raise cascflow.ValidationFailed(message)

    staging_root = ocfl_staging_root()
    staging_root.mkdir(parents=True, exist_ok=True)
    work_dir = Path(tempfile.mkdtemp(dir=staging_root))
    try:
        replacements = {}
        for number, assessment in enumerate(assessments["transcode"]):
            video_dir = work_dir.joinpath(str(number))
            video_dir.mkdir()
            logger.info(
                f"⏳ TRANSCODING TO FFV1: {logical_path_by_source[assessment.path]}"
            )
            try:
                result = athanor.transcode(
                    assessment.path,
                    video_dir,
                    ffmpeg=config("FFMPEG_PATH"),
                    ffprobe=config("FFPROBE_PATH"),
                    assessment=assessment,
                )
            except athanor.VerificationFailed as error:
                # A check found a mismatch, such as a source that doesn't
                # match its .md5 file, and the message says which. Athanor's
                # other errors are tools failing to run, and keep their
                # traceback.
                message = f"❌ VERIFICATION FAILED: {error}"
                logger.error(message)
                raise cascflow.ValidationFailed(message) from error
            logger.info(
                f"☑️  TRANSCODED TO FFV1: {result.output.name} "
                f"({result.source_bytes / (1024**3):.2f} GiB → {result.output_bytes / (1024**3):.2f} GiB)"
            )
            replacements[assessment.path] = [result.output, result.log]

        checksum_files |= {path.with_name(f"{path.name}.md5") for path in replacements}
        preserved = {}
        for logical_path, path in filepaths_by_logical_path.items():
            if path in replacements:
                for output in replacements[path]:
                    preserved[sibling_logical_path(logical_path, output.name)] = output
            elif path not in checksum_files:
                preserved[logical_path] = path
        yield dict(sorted(preserved.items()))
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)


def main():
    global args, config, logger
    args = parser.parse_args()
    # set up settings path and logging
    if args.settings is not None:
        settings_path = Path(args.settings).expanduser().resolve()
    else:
        settings_path = Path(__file__).parent.joinpath("settings.ini").resolve()
    if not settings_path.exists():
        raise FileNotFoundError(f"Settings file not found: {settings_path}")
    # configure cascflow to use our settings.ini file
    config_instance = Config(RepositoryIni(settings_path.as_posix()))
    cascflow.set_config(config_instance)
    # reassign module-level config to use the cascflow config instance with our settings
    config = cascflow.config

    cascflow.setup_logging(str(settings_path))
    logger = logging.getLogger("distillery")
    # handle the commands
    if args.workflow == "preservation" and args.command == "validate":
        settings_validation_results = cascflow.validate_settings(
            DISTILLERY_SETTINGS_SPEC
        )
        validate_settings_for_preservation(settings_validation_results)
        validate_ocfl_storage_root()
        validation_results = cascflow.validate_digital_files(args.context)
        validate_digital_files_for_preservation(validation_results)
        assessments = validate_videos_for_preservation(
            validation_results["source_path"]
        )
        log_content_previews(validation_results["source_path"], assessments)
    elif args.workflow == "preservation" and args.command == "execute":
        initialize_ocfl_storage_root()
        batch_set_id = datetime.datetime.now().strftime("%Y-%m-%d-%H%M%S")
        for (
            batch_directory,
            stage_2_path_obj,
            _top_level_filepaths,
            archival_object,
            arrangement,
        ) in cascflow.execute(args.context, batch_set_id, "preservation"):
            files_to_remove = config("FILES_TO_REMOVE", default="", cast=Csv())
            if not isinstance(files_to_remove, list):
                files_to_remove = []
            # cascflow yields only an item's top-level files; Distillery
            # preserves every file beneath it (ADR 0008)
            filepaths_by_logical_path = {
                logical_path: filepath
                for logical_path, filepath in item_filepaths(stage_2_path_obj).items()
                if filepath.name not in files_to_remove
            }
            # transcode before changing anything in ArchivesSpace, so a
            # failed transcode stops the batch with nothing half done
            with transcoded_videos(
                filepaths_by_logical_path
            ) as filepaths_by_logical_path:
                logger.debug(
                    f"🐞 PRESERVATION FILES: {list(filepaths_by_logical_path)}"
                )
                # Mint ARK (or skip if already exists); this also sets external_ark_url
                # on archival_object -- must happen before ensure_digital_object(),
                # since a newly-created digital_object’s id is derived from the ARK
                mint_ark_for_archival_object(archival_object)
                # NOTE returned archival_object will include any created digital_object instance
                digital_object_uri, archival_object = ensure_digital_object(
                    archival_object
                )
                # POST archival_object back to ArchivesSpace to persist external_ark_url if it was set
                if archival_object.get("external_ark_url"):
                    cascflow.archivesspace_post(archival_object["uri"], archival_object)
                    logger.debug(
                        f"☑️  ARCHIVAL OBJECT UPDATED WITH external_ark_url: {archival_object['uri']}"
                    )
                if filepaths_by_logical_path:
                    process_archival_object_preservation_files(
                        archival_object, digital_object_uri, filepaths_by_logical_path
                    )
            cascflow.move_to_stage_3(stage_2_path_obj, batch_directory)
    elif args.workflow == "backup":
        validate_settings_for_preservation(
            cascflow.validate_settings(backup.BACKUP_SETTINGS_SPEC)
        )
        if args.command == "validate":
            backup.validate(args.context)
        elif args.command == "execute":
            backup.execute(args.context, args.reference)
        elif args.command == "finalize":
            report = Path(args.report) if args.report else None
            if not backup.finalize(args.context, report):
                raise SystemExit(1)
    else:
        parser.print_help()


if __name__ == "__main__":
    try:
        main()
    except cascflow.ValidationFailed:
        # its problems are already logged
        raise SystemExit(1)
    except Exception as exception:
        logger.error(f"❌ UNEXPECTED ERROR: {exception}")
        raise
