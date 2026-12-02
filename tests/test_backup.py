import hashlib
import json
import os
from pathlib import Path

import bagit
import pytest

import cascflow
import backup

ACCESSIONS = {
    "2023-00018": {
        "uri": "/repositories/2/accessions/18",
        "id_0": "2023",
        "id_1": "00018",
    },
    "2023-00019-FIC": {
        "uri": "/repositories/2/accessions/19",
        "id_0": "2023",
        "id_1": "00019",
        "id_2": "FIC",
    },
}
ACCESSIONS_BY_URI = {accession["uri"]: accession for accession in ACCESSIONS.values()}

# The production layout: the sync and receipt directories sit inside the
# batch directory, beside the batches.
SOURCE = "_DISTILLERY_BACKUP"
SYNC = "_batches/_BACKUP_SYNC"
RECEIPTS = "_batches/_BACKUP_VERIFIED"

# 2001-02-03T04:05:06.123456789Z
OLD_MTIME_NS = 981173106_123456789


class FakeResponse:
    def __init__(self, data):
        self._data = data

    def json(self):
        return self._data


@pytest.fixture
def volume(tmp_path, monkeypatch):
    """An intake volume with the backup directories, and fakes for the
    settings, ArchivesSpace, and the bucket listing."""
    settings = {
        "SOURCE_MOUNT_PARENT": str(tmp_path),
        "RELATIVE_BATCH_DIRECTORY": "_batches",
        "RELATIVE_BACKUP_SOURCE_DIRECTORY": SOURCE,
        "RELATIVE_BACKUP_SYNC_DIRECTORY": SYNC,
        "RELATIVE_BACKUP_RECEIPT_DIRECTORY": RECEIPTS,
        "BACKUP_BUCKET": "backup-bucket",
        "ARCHIVESSPACE_STAFF_URL": "https://aspace.example.org/staff",
    }
    root = tmp_path / "Intake"
    for name in ("_batches", SOURCE, SYNC, RECEIPTS):
        root.joinpath(name).mkdir(parents=True)

    def fake_config(key, default=None, cast=None):
        return settings.get(key, default)

    monkeypatch.setattr(cascflow.cascflow, "_config", fake_config)

    def fake_find_accession(identifier):
        if identifier not in ACCESSIONS:
            raise ValueError(f"❌ ACCESSION NOT FOUND: {identifier}")
        return dict(ACCESSIONS[identifier], title=f"Accession {identifier}")

    archivesspace = {"digital_objects": {}, "links": []}

    def fake_create(digital_object):
        uri = f"/repositories/2/digital_objects/{len(archivesspace['digital_objects']) + 1}"
        archivesspace["digital_objects"][uri] = digital_object
        return uri

    def fake_find_digital_object_uri(digital_object_id):
        for uri, digital_object in archivesspace["digital_objects"].items():
            if digital_object["digital_object_id"] == digital_object_id:
                return uri
        return None

    def fake_get(uri, params=None):
        if uri in ACCESSIONS_BY_URI:
            return FakeResponse(ACCESSIONS_BY_URI[uri])
        return FakeResponse(archivesspace["digital_objects"][uri])

    def fake_link(accession_uri, digital_object_uri):
        archivesspace["links"].append((accession_uri, digital_object_uri))
        return True

    for name, fake in {
        "find_accession": fake_find_accession,
        "find_digital_object_uri": fake_find_digital_object_uri,
        "create_digital_object_record": fake_create,
        "link_digital_object_to_accession": fake_link,
        "archivesspace_get": fake_get,
    }.items():
        monkeypatch.setattr(backup.cascflow, name, fake, raising=False)
    bucket = set()
    monkeypatch.setattr(backup, "bucket_top_level_names", lambda: set(bucket))
    return {"root": root, "archivesspace": archivesspace, "bucket": bucket}


def make_delivery(root: Path, name: str) -> Path:
    delivery = root / SOURCE / name
    delivery.joinpath("letters", "1950").mkdir(parents=True)
    delivery.joinpath("empty").mkdir()
    delivery.joinpath("letters", "1950", "letter.txt").write_text("Dear colleague")
    delivery.joinpath("notes.txt").write_text("notes")
    delivery.joinpath(".DS_Store").write_bytes(b"\x00\x01")
    delivery.joinpath("letters", "@eaDir").mkdir()
    delivery.joinpath("letters", "@eaDir", "thumb.jpg").write_bytes(b"thumb")
    for path in [*delivery.rglob("*"), delivery]:
        os.utime(path, ns=(OLD_MTIME_NS, OLD_MTIME_NS))
    return delivery


def write_receipt(root: Path, bag_name: str) -> dict:
    tag_manifest = root / SYNC / bag_name / "tagmanifest-sha256.txt"
    receipt = {
        "bag": bag_name,
        "uri": f"s3://backup-bucket/{bag_name}/tagmanifest-sha256.txt",
        "algorithm": "sha256",
        "digest": hashlib.sha256(tag_manifest.read_bytes()).hexdigest(),
        "verified_at": "2026-11-24T12:00:00Z",
    }
    root.joinpath(RECEIPTS, f"{bag_name}.json").write_text(json.dumps(receipt))
    return receipt


@pytest.mark.parametrize(
    ("directory_name", "slug", "identifier"),
    [
        ("SmithAB__2023-00018", "SmithAB", "2023-00018"),
        ("SmithAB_2023-00018", "SmithAB", "2023-00018"),
        ("SmithAB___2023-00018", "SmithAB", "2023-00018"),
        (
            "HaleTelescopePhotos__2023-00019-FIC",
            "HaleTelescopePhotos",
            "2023-00019-FIC",
        ),
        ("fic-drafts__2023-00019-FIC", "fic-drafts", "2023-00019-FIC"),
        ("FIC__2023-00019", "FIC", "2023-00019"),
        ("Smith_AB__2023-00018", "Smith_AB", "2023-00018"),
        ("Smith_AB_2023-00018", "Smith_AB", "2023-00018"),
        (
            "Hale__Telescope_Photos__2023-00019-FIC",
            "Hale__Telescope_Photos",
            "2023-00019-FIC",
        ),
        ("2022-00007__2023-00018", "2022-00007", "2023-00018"),
    ],
)
def test_parse_bag_name_splits_slug_and_identifier(directory_name, slug, identifier):
    bag_name = backup.parse_bag_name(directory_name)

    assert bag_name == backup.BagName(slug, identifier)
    assert bag_name.name == f"{slug}__{identifier}"


@pytest.mark.parametrize(
    "directory_name",
    [
        "2023-00018",
        "__2023-00018",
        "SmithAB__2023-0018",
        "SmithAB__2023-00018-XYZ",
        "SmithAB-2023-00018",
        "Smith AB__2023-00018",
        "-SmithAB__2023-00018",
        "_SmithAB__2023-00018",
        "SmithAB-__2023-00018",
        "2023-00018__SmithAB",
    ],
)
def test_parse_bag_name_rejects_other_names(directory_name):
    assert backup.parse_bag_name(directory_name) is None


def test_alternate_identifier_adds_or_removes_fic():
    assert backup.alternate_identifier("2023-00018") == "2023-00018-FIC"
    assert backup.alternate_identifier("2023-00018-FIC") == "2023-00018"


def test_inspect_delivery_lists_what_it_sets_aside_and_apple_double_files(volume):
    delivery = make_delivery(volume["root"], "SmithAB__2023-00018")
    delivery.joinpath("._notes.txt").write_bytes(b"resource fork")
    delivery.joinpath(".Spotlight-V100").mkdir()
    delivery.joinpath(".Spotlight-V100", "store.db").write_bytes(b"index")

    contents = backup.inspect_delivery(delivery, "SmithAB__2023-00018")

    assert contents.problems == []
    assert contents.file_count == 3
    assert contents.apple_double_files == ["._notes.txt"]
    assert contents.set_aside == [".Spotlight-V100/", ".DS_Store", "letters/@eaDir/"]


def test_inspect_delivery_stops_on_symlinks_and_unlistable_names(volume):
    delivery = make_delivery(volume["root"], "SmithAB__2023-00018")
    delivery.joinpath("link.txt").symlink_to(delivery / "notes.txt")
    delivery.joinpath("bell\x07.txt").write_text("ding")

    contents = backup.inspect_delivery(delivery, "SmithAB__2023-00018")

    assert "link.txt: symbolic link" in contents.problems
    assert any("control character" in problem for problem in contents.problems)


def test_inspect_delivery_stops_on_a_delivery_without_files(volume):
    delivery = volume["root"] / SOURCE / "SmithAB__2023-00018"
    delivery.joinpath("empty").mkdir(parents=True)

    contents = backup.inspect_delivery(delivery, "SmithAB__2023-00018")

    assert contents.problems == ["no files"]


def test_validate_accepts_a_delivery_and_reports_it(volume, caplog):
    make_delivery(volume["root"], "SmithAB__2023-00018")

    with caplog.at_level("INFO", logger="distillery.backup"):
        deliveries = backup.validate("Intake")

    assert [delivery.bag_name.name for delivery in deliveries] == [
        "SmithAB__2023-00018"
    ]
    assert caplog.messages[0] == "SmithAB__2023-00018"


def test_validate_suggests_the_identifier_with_fic(volume, caplog):
    make_delivery(volume["root"], "HalePhotos__2023-00019")

    with pytest.raises(RuntimeError, match="VALIDATION FAILED"):
        backup.validate("Intake")

    assert any("did you mean 2023-00019-FIC?" in message for message in caplog.messages)


def test_validate_shows_the_order_for_a_name_with_the_identifier_first(volume, caplog):
    make_delivery(volume["root"], "2023-00018__Smith_AB")

    with pytest.raises(RuntimeError, match="VALIDATION FAILED"):
        backup.validate("Intake")

    assert any(
        "(the identifier goes last: Smith_AB__2023-00018)" in message
        for message in caplog.messages
    )


def test_validate_rejects_a_name_already_used_ignoring_case(volume, caplog):
    make_delivery(volume["root"], "SmithAB__2023-00018")
    volume["root"].joinpath("smithab__2023-00018").mkdir()

    with pytest.raises(RuntimeError, match="VALIDATION FAILED"):
        backup.validate("Intake")

    assert any(
        "already used in the top level" in message for message in caplog.messages
    )


def test_validate_rejects_a_name_already_in_the_bucket(volume, caplog):
    make_delivery(volume["root"], "SmithAB_2023-00018")
    volume["bucket"].add("smithab__2023-00018")

    with pytest.raises(RuntimeError, match="VALIDATION FAILED"):
        backup.validate("Intake")

    assert any(
        "already used in the backup bucket" in message for message in caplog.messages
    )


def test_validate_rejects_loose_files_and_badly_named_directories(volume, caplog):
    source = volume["root"] / SOURCE
    source.joinpath("loose.txt").write_text("x")
    source.joinpath("SmithAB").mkdir()

    with pytest.raises(RuntimeError, match="VALIDATION FAILED"):
        backup.validate("Intake")

    assert any("loose.txt: not a directory" in message for message in caplog.messages)
    assert any("SmithAB: name must be" in message for message in caplog.messages)


def leave_system_entries(source: Path) -> list[str]:
    """Add what Finder, Windows, and the NAS leave in a folder someone
    browses, and return their names."""
    source.joinpath(".DS_Store").write_bytes(b"\x00\x00\x00\x01Bud1")
    source.joinpath("Thumbs.db").write_bytes(b"thumbs")
    source.joinpath("._SmithAB__2023-00018").write_bytes(b"\x00\x05\x16\x07")
    source.joinpath(".TemporaryItems").mkdir()
    source.joinpath("@eaDir").mkdir()
    return sorted(entry.name for entry in source.iterdir())


def test_validate_ignores_what_an_os_leaves_beside_the_deliveries(volume, caplog):
    make_delivery(volume["root"], "SmithAB__2023-00018")
    leave_system_entries(volume["root"] / SOURCE)

    deliveries = backup.validate("Intake")

    assert [delivery.bag_name.name for delivery in deliveries] == [
        "SmithAB__2023-00018"
    ]
    assert not any(message.startswith("❌") for message in caplog.messages)


def test_validate_finds_no_deliveries_among_only_os_files(volume, caplog):
    leave_system_entries(volume["root"] / SOURCE)

    with pytest.raises(RuntimeError, match="VALIDATION FAILED"):
        backup.validate("Intake")

    assert "❌ no deliveries found" in caplog.messages


def test_execute_leaves_os_files_in_the_source_directory(volume):
    root = volume["root"]
    make_delivery(root, "SmithAB__2023-00018")
    left = leave_system_entries(root / SOURCE)

    backup.execute("Intake", "42")

    assert root.joinpath(SYNC, "SmithAB__2023-00018").is_dir()
    assert sorted(entry.name for entry in (root / SOURCE).iterdir()) == [
        name for name in left if name != "SmithAB__2023-00018"
    ]


def test_execute_bags_the_delivery_as_received_and_moves_it_to_sync(volume):
    root = volume["root"]
    make_delivery(root, "SmithAB_2023-00018")

    backup.execute("Intake", reference="42")

    bag_directory = root / SYNC / "SmithAB__2023-00018"
    bag = bagit.Bag(str(bag_directory))
    bag.validate()
    assert bag.info["External-Identifier"] == "2023-00018"
    assert bag.info["ArchivesSpace-Accession-URI"] == "/repositories/2/accessions/18"
    assert sorted(bag.payload_entries()) == [
        "data/letters/1950/letter.txt",
        "data/notes.txt",
    ]
    assert "file-info.tsv" in bag.tagfile_entries()

    rows = bag_directory.joinpath("file-info.tsv").read_text().splitlines()
    assert rows[0] == "path\ttype\tbytes\tmodified"
    assert "data\tdirectory\t\t2001-02-03T04:05:06.123456789Z" in rows
    assert "data/empty\tdirectory\t\t2001-02-03T04:05:06.123456789Z" in rows
    assert "data/notes.txt\tfile\t5\t2001-02-03T04:05:06.123456789Z" in rows
    assert not any("@eaDir" in row or ".DS_Store" in row for row in rows)

    for path in (
        "data",
        "data/empty",
        "data/letters",
        "data/letters/1950",
        "data/notes.txt",
    ):
        assert bag_directory.joinpath(path).stat().st_mtime_ns == OLD_MTIME_NS

    (batch_directory,) = (root / "_batches").glob("*--backup")
    assert batch_directory.name.endswith("--backup")
    assert json.loads(batch_directory.joinpath("batch.json").read_text()) == {
        "reference": "42",
        "bags": ["SmithAB__2023-00018"],
    }
    assert batch_directory.joinpath(
        "SET_ASIDE", "SmithAB__2023-00018", "letters", "@eaDir", "thumb.jpg"
    ).is_file()
    assert batch_directory.joinpath(
        "SET_ASIDE", "SmithAB__2023-00018", ".DS_Store"
    ).is_file()
    assert list((root / SOURCE).iterdir()) == []


def test_execute_sets_operating_system_files_aside_and_bags_apple_double_files(volume):
    root = volume["root"]
    delivery = make_delivery(root, "SmithAB__2023-00018")
    delivery.joinpath("letters", "Thumbs.db").write_bytes(b"thumbnails")
    delivery.joinpath("letters", "._letter.txt").write_bytes(b"resource fork")
    delivery.joinpath(".Trashes", "501").mkdir(parents=True)
    delivery.joinpath(".Trashes", "501", "old.txt").write_text("old")

    backup.execute("Intake")

    bag = bagit.Bag(str(root / SYNC / "SmithAB__2023-00018"))
    bag.validate()
    assert sorted(bag.payload_entries()) == [
        "data/letters/._letter.txt",
        "data/letters/1950/letter.txt",
        "data/notes.txt",
    ]
    (batch_directory,) = (root / "_batches").glob("*--backup")
    set_aside = batch_directory / "SET_ASIDE" / "SmithAB__2023-00018"
    assert set_aside.joinpath("letters", "Thumbs.db").is_file()
    assert set_aside.joinpath(".Trashes", "501", "old.txt").is_file()


def test_finalize_records_the_bag_and_moves_it_to_the_top_level(volume, tmp_path):
    root = volume["root"]
    make_delivery(root, "SmithAB__2023-00018")
    backup.execute("Intake", reference="42")
    receipt = write_receipt(root, "SmithAB__2023-00018")
    report = tmp_path / "report.json"

    assert backup.finalize("Intake", report) is True

    assert root.joinpath("SmithAB__2023-00018", "data", "notes.txt").is_file()
    assert not root.joinpath(SYNC, "SmithAB__2023-00018").exists()
    (batch_directory,) = (root / "_batches").glob("*--backup")
    assert batch_directory.joinpath(
        "STAGE_3_COMPLETE", "SmithAB__2023-00018.json"
    ).is_file()
    assert list((root / RECEIPTS).iterdir()) == []

    ((uri, digital_object),) = volume["archivesspace"]["digital_objects"].items()
    assert digital_object == {
        "jsonmodel_type": "digital_object",
        "digital_object_id": "SmithAB__2023-00018",
        "title": "ArchivesIntake Backup: SmithAB__2023-00018",
        "publish": False,
        "file_versions": [
            {
                "jsonmodel_type": "file_version",
                "file_uri": "s3://backup-bucket/SmithAB__2023-00018/tagmanifest-sha256.txt",
                "use_statement": "BagIt-Tag-Manifest",
                "checksum": receipt["digest"],
                "checksum_method": "sha-256",
                "publish": False,
            }
        ],
    }
    assert volume["archivesspace"]["links"] == [("/repositories/2/accessions/18", uri)]
    assert json.loads(report.read_text()) == [
        {
            "bag": "SmithAB__2023-00018",
            "batch": batch_directory.name,
            "reference": "42",
            "accession": "2023-00018",
            "digital_object": f"https://aspace.example.org/staff/resolve/readonly?uri={uri}",
            "batch_complete": True,
        }
    ]


def test_finalize_reports_a_batch_incomplete_until_every_bag_is_done(volume, tmp_path):
    root = volume["root"]
    make_delivery(root, "SmithAB__2023-00018")
    make_delivery(root, "HalePhotos__2023-00019-FIC")
    backup.execute("Intake", reference="42")
    write_receipt(root, "SmithAB__2023-00018")
    report = tmp_path / "report.json"

    assert backup.finalize("Intake", report) is True
    assert json.loads(report.read_text())[0]["batch_complete"] is False

    write_receipt(root, "HalePhotos__2023-00019-FIC")
    assert backup.finalize("Intake", report) is True
    assert json.loads(report.read_text())[0]["batch_complete"] is True


def test_finalize_resumes_after_an_interrupted_run(volume, tmp_path):
    root = volume["root"]
    make_delivery(root, "SmithAB__2023-00018")
    backup.execute("Intake", reference="42")
    receipt = write_receipt(root, "SmithAB__2023-00018")
    # an earlier run created the record and moved the bag, then stopped
    volume["archivesspace"]["digital_objects"]["/repositories/2/digital_objects/1"] = (
        backup.backup_digital_object("SmithAB__2023-00018", receipt)
    )
    root.joinpath(SYNC, "SmithAB__2023-00018").rename(root / "SmithAB__2023-00018")

    assert backup.finalize("Intake", tmp_path / "report.json") is True
    assert len(volume["archivesspace"]["digital_objects"]) == 1
    assert list((root / RECEIPTS).iterdir()) == []


def test_finalize_leaves_a_bag_whose_tag_manifest_changed(volume, tmp_path):
    root = volume["root"]
    make_delivery(root, "SmithAB__2023-00018")
    backup.execute("Intake", reference="42")
    write_receipt(root, "SmithAB__2023-00018")
    root.joinpath(SYNC, "SmithAB__2023-00018", "tagmanifest-sha256.txt").write_text(
        "changed\n"
    )
    report = tmp_path / "report.json"

    assert backup.finalize("Intake", report) is False

    (result,) = json.loads(report.read_text())
    assert "NO LONGER MATCHES" in result["error"]
    assert result["reference"] == "42"
    assert result["batch_complete"] is False
    assert root.joinpath(SYNC, "SmithAB__2023-00018").is_dir()
    assert volume["archivesspace"]["digital_objects"] == {}


def make_batch(root, name, bag_names, complete=()):
    batch_directory = root / "_batches" / f"{name}--backup"
    batch_directory.joinpath("STAGE_3_COMPLETE").mkdir(parents=True)
    batch_directory.joinpath("batch.json").write_text(
        json.dumps({"reference": name, "bags": bag_names})
    )
    for bag_name in complete:
        batch_directory.joinpath("STAGE_3_COMPLETE", f"{bag_name}.json").write_text(
            "{}"
        )
    return batch_directory


def test_find_batch_takes_the_newest_unfinished_batch(volume):
    root = volume["root"]
    # a finished backup of the same name, then an abandoned attempt
    make_batch(
        root,
        "2026-01-05-090000",
        ["SmithAB__2023-00018"],
        complete=["SmithAB__2023-00018"],
    )
    make_batch(root, "2026-03-02-100000", ["SmithAB__2023-00018"])
    current = make_batch(root, "2026-03-02-110000", ["SmithAB__2023-00018"])
    make_batch(root, "2026-03-02-120000", ["HalePhotos__2023-00019-FIC"])

    assert backup.find_batch("Intake", "SmithAB__2023-00018") == current


def test_find_batch_refuses_a_bag_every_batch_has_finished(volume):
    make_batch(
        volume["root"],
        "2026-01-05-090000",
        ["SmithAB__2023-00018"],
        complete=["SmithAB__2023-00018"],
    )

    with pytest.raises(RuntimeError, match="NO UNFINISHED BATCH"):
        backup.find_batch("Intake", "SmithAB__2023-00018")


def test_finalize_ignores_an_earlier_finished_backup_of_the_same_name(volume, tmp_path):
    root = volume["root"]
    earlier = make_batch(
        root,
        "2020-01-01-000000",
        ["SmithAB__2023-00018"],
        complete=["SmithAB__2023-00018"],
    )
    make_delivery(root, "SmithAB__2023-00018")
    backup.execute("Intake", reference="42")
    write_receipt(root, "SmithAB__2023-00018")

    assert backup.finalize("Intake", tmp_path / "report.json") is True

    (result,) = json.loads((tmp_path / "report.json").read_text())
    assert result["batch"] != earlier.name
    assert result["reference"] == "42"


def test_check_directories_requires_every_directory(volume):
    volume["root"].joinpath(SYNC).rmdir()

    with pytest.raises(FileNotFoundError, match="BACKUP DIRECTORIES NOT FOUND"):
        backup.check_directories("Intake")


def test_inspect_delivery_sets_a_mac_icon_file_aside_but_stops_on_ambiguous_paths(
    volume,
):
    delivery = make_delivery(volume["root"], "SmithAB__2023-00018")
    delivery.joinpath("Icon\r").write_bytes(b"")
    delivery.joinpath("budget%0D.txt").write_text("x")

    contents = backup.inspect_delivery(delivery, "SmithAB__2023-00018")

    assert "Icon\r" in contents.set_aside
    assert [problem for problem in contents.problems] == [
        "'budget%0D.txt': path contains %0A or %0D, which a BagIt manifest reads as a line break"
    ]


def test_execute_sets_a_mac_icon_file_aside(volume):
    root = volume["root"]
    delivery = make_delivery(root, "SmithAB__2023-00018")
    delivery.joinpath("letters", "Icon\r").write_bytes(b"")

    backup.execute("Intake")

    bag = bagit.Bag(str(root / SYNC / "SmithAB__2023-00018"))
    bag.validate()
    assert "data/letters/Icon\r" not in bag.payload_entries()
    (batch_directory,) = (root / "_batches").glob("*--backup")
    assert batch_directory.joinpath(
        "SET_ASIDE", "SmithAB__2023-00018", "letters", "Icon\r"
    ).is_file()
