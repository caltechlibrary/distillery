from pathlib import Path
import hashlib
import json
import logging
import shutil
import subprocess

import pytest

import arkminter
import athanor
import cascflow
import distillery


def make_settings_validation_results(**overrides):
    base = {"results": [], "missing": [], "invalid": []}
    base.update(overrides)
    return base


def make_validation_results(source_path, **overrides):
    base = {
        "eligible_archival_objects": {"aspace_1": {}},
        "ineligible_archival_objects": [],
        "nested_directories": [],
        "empty_directories": [],
        "file_count": 1,
        "source_path": source_path,
    }
    base.update(overrides)
    return base


class PlentyOfDiskSpace:
    total = 10 * (1024**3)
    used = 1 * (1024**3)
    free = 9 * (1024**3)


def allow_storage_check(monkeypatch, tmp_path):
    monkeypatch.setattr(distillery, "config", lambda key, **kwargs: str(tmp_path))
    monkeypatch.setattr(distillery.shutil, "disk_usage", lambda _p: PlentyOfDiskSpace())


def test_chunk_hashes_returns_expected_digests_for_known_bytes(tmp_path):
    filepath = tmp_path / "known.bin"
    filepath.write_bytes(b"hello world")

    digests = distillery.chunk_hashes(filepath)

    assert digests == {
        "sha256": "b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9",
        "md5": "5eb63bbbe01eeed093cb22bb8f5acdc3",
    }


def test_chunk_hashes_supports_a_subset_of_algorithms(tmp_path):
    filepath = tmp_path / "known.bin"
    filepath.write_bytes(b"hello world")

    digests = distillery.chunk_hashes(filepath, algorithms=("md5",))

    assert digests == {"md5": "5eb63bbbe01eeed093cb22bb8f5acdc3"}


def make_preservation_mount_config(mount_parent, **overrides):
    values = {
        "PRESERVATION_MOUNT_POINT": str(mount_parent),
        "RELATIVE_OCFL_STORAGE_DIRECTORY": "ocfl-storage",
        "RELATIVE_OCFL_STAGING_DIRECTORY": "ocfl-staging",
        "PRESERVATION_VAULT_BASE_URL": "https://vault.example.edu",
    }
    values.update(overrides)
    return lambda key, **kwargs: values.get(key, kwargs.get("default"))


def test_ocfl_storage_root_combines_mount_parent_and_relative_directory(monkeypatch):
    monkeypatch.setattr(distillery, "config", make_preservation_mount_config("/mnt"))

    storage_root = distillery.ocfl_storage_root()

    assert storage_root == Path("/mnt/ocfl-storage")


def test_ocfl_staging_root_combines_mount_parent_and_relative_directory(monkeypatch):
    monkeypatch.setattr(distillery, "config", make_preservation_mount_config("/mnt"))

    staging_root = distillery.ocfl_staging_root()

    assert staging_root == Path("/mnt/ocfl-staging")


def test_ocfl_object_root_combines_storage_root_and_extension_path(monkeypatch):
    monkeypatch.setattr(distillery, "config", make_preservation_mount_config("/mnt"))

    object_root = distillery.ocfl_object_root("https://n2t.net/ark:99999/b3xq7z")

    assert object_root == Path("/mnt/ocfl-storage/b3x/q7z/b3xq7z")


def write_conformant_ocfl_storage_root(storage_root: Path) -> None:
    storage_root.mkdir(parents=True, exist_ok=True)
    storage_root.joinpath("0=ocfl_1.1").write_text("ocfl_1.1\n")
    storage_root.joinpath("ocfl_layout.json").write_text(
        json.dumps(
            {
                "extension": cascflow.ocfl.OCFL_EXTENSION_0007_NAME,
                "description": "a description",
            }
        )
    )
    extension_directory = storage_root.joinpath(
        "extensions", cascflow.ocfl.OCFL_EXTENSION_0007_NAME
    )
    extension_directory.mkdir(parents=True, exist_ok=True)
    extension_directory.joinpath("config.json").write_text(
        json.dumps(
            cascflow.ocfl.build_extension_0007_config(
                delimiter=distillery.OCFL_DELIMITER,
                tuple_size=distillery.OCFL_TUPLE_SIZE,
                number_of_tuples=distillery.OCFL_NUMBER_OF_TUPLES,
            )
        )
    )


def test_ocfl_storage_root_is_initialized_false_for_missing_directory(tmp_path):
    storage_root = tmp_path / "does-not-exist"

    assert distillery.ocfl_storage_root_is_initialized(storage_root) is False


def test_ocfl_storage_root_is_initialized_false_for_empty_directory(tmp_path):
    storage_root = tmp_path / "empty"
    storage_root.mkdir()

    assert distillery.ocfl_storage_root_is_initialized(storage_root) is False


def test_ocfl_storage_root_is_initialized_true_when_content_present(tmp_path):
    storage_root = tmp_path / "storage"
    storage_root.mkdir()
    storage_root.joinpath("something").write_text("x")

    assert distillery.ocfl_storage_root_is_initialized(storage_root) is True


def test_ocfl_storage_root_conformance_problems_empty_when_fully_conformant(tmp_path):
    storage_root = tmp_path / "storage"
    write_conformant_ocfl_storage_root(storage_root)

    assert distillery.ocfl_storage_root_conformance_problems(storage_root) == []


def test_ocfl_storage_root_conformance_problems_reports_missing_declaration(tmp_path):
    storage_root = tmp_path / "storage"
    write_conformant_ocfl_storage_root(storage_root)
    storage_root.joinpath("0=ocfl_1.1").unlink()

    problems = distillery.ocfl_storage_root_conformance_problems(storage_root)

    assert any(
        "missing root conformance declaration" in problem for problem in problems
    )


def test_ocfl_storage_root_conformance_problems_reports_wrong_declaration_content(
    tmp_path,
):
    storage_root = tmp_path / "storage"
    write_conformant_ocfl_storage_root(storage_root)
    storage_root.joinpath("0=ocfl_1.1").write_text("not the right content\n")

    problems = distillery.ocfl_storage_root_conformance_problems(storage_root)

    assert any(
        "unexpected root conformance declaration content" in problem
        for problem in problems
    )


def test_ocfl_storage_root_conformance_problems_reports_missing_layout(tmp_path):
    storage_root = tmp_path / "storage"
    write_conformant_ocfl_storage_root(storage_root)
    storage_root.joinpath("ocfl_layout.json").unlink()

    problems = distillery.ocfl_storage_root_conformance_problems(storage_root)

    assert any("missing ocfl_layout.json" in problem for problem in problems)


def test_ocfl_storage_root_conformance_problems_reports_layout_wrong_extension(
    tmp_path,
):
    storage_root = tmp_path / "storage"
    write_conformant_ocfl_storage_root(storage_root)
    storage_root.joinpath("ocfl_layout.json").write_text(
        json.dumps({"extension": "some-other-extension", "description": "x"})
    )

    problems = distillery.ocfl_storage_root_conformance_problems(storage_root)

    assert any("ocfl_layout.json does not reference" in problem for problem in problems)


def test_ocfl_storage_root_conformance_problems_reports_missing_extension_config(
    tmp_path,
):
    storage_root = tmp_path / "storage"
    write_conformant_ocfl_storage_root(storage_root)
    storage_root.joinpath(
        "extensions", cascflow.ocfl.OCFL_EXTENSION_0007_NAME, "config.json"
    ).unlink()

    problems = distillery.ocfl_storage_root_conformance_problems(storage_root)

    assert any("missing extension config" in problem for problem in problems)


def test_ocfl_storage_root_conformance_problems_reports_extension_config_mismatch(
    tmp_path,
):
    storage_root = tmp_path / "storage"
    write_conformant_ocfl_storage_root(storage_root)
    storage_root.joinpath(
        "extensions", cascflow.ocfl.OCFL_EXTENSION_0007_NAME, "config.json"
    ).write_text(json.dumps({"extensionName": "wrong"}))

    problems = distillery.ocfl_storage_root_conformance_problems(storage_root)

    assert any(
        "extension config does not match configured parameters" in problem
        for problem in problems
    )


def test_validate_ocfl_storage_root_warns_when_uninitialized(
    monkeypatch, tmp_path, caplog
):
    monkeypatch.setattr(distillery, "config", make_preservation_mount_config(tmp_path))

    with caplog.at_level(logging.WARNING, logger="distillery"):
        distillery.validate_ocfl_storage_root()

    assert "OCFL STORAGE ROOT NOT YET INITIALIZED" in caplog.text


def test_validate_ocfl_storage_root_silent_when_conformant(
    monkeypatch, tmp_path, caplog
):
    monkeypatch.setattr(distillery, "config", make_preservation_mount_config(tmp_path))
    write_conformant_ocfl_storage_root(tmp_path / "ocfl-storage")

    with caplog.at_level(logging.WARNING, logger="distillery"):
        distillery.validate_ocfl_storage_root()

    assert caplog.text == ""


def test_validate_ocfl_storage_root_raises_when_nonconformant(monkeypatch, tmp_path):
    monkeypatch.setattr(distillery, "config", make_preservation_mount_config(tmp_path))
    storage_root = tmp_path / "ocfl-storage"
    write_conformant_ocfl_storage_root(storage_root)
    storage_root.joinpath("0=ocfl_1.1").unlink()

    with pytest.raises(RuntimeError):
        distillery.validate_ocfl_storage_root()


def test_initialize_ocfl_storage_root_creates_required_files_when_uninitialized(
    monkeypatch, tmp_path
):
    monkeypatch.setattr(distillery, "config", make_preservation_mount_config(tmp_path))

    distillery.initialize_ocfl_storage_root()

    storage_root = tmp_path / "ocfl-storage"
    assert storage_root.joinpath("0=ocfl_1.1").read_text() == "ocfl_1.1\n"
    layout = json.loads(storage_root.joinpath("ocfl_layout.json").read_text())
    assert layout["extension"] == cascflow.ocfl.OCFL_EXTENSION_0007_NAME
    extension_config = json.loads(
        storage_root.joinpath(
            "extensions", cascflow.ocfl.OCFL_EXTENSION_0007_NAME, "config.json"
        ).read_text()
    )
    assert extension_config == cascflow.ocfl.build_extension_0007_config(
        delimiter=distillery.OCFL_DELIMITER,
        tuple_size=distillery.OCFL_TUPLE_SIZE,
        number_of_tuples=distillery.OCFL_NUMBER_OF_TUPLES,
    )
    assert distillery.ocfl_storage_root_conformance_problems(storage_root) == []


def test_initialize_ocfl_storage_root_noop_when_already_conformant(
    monkeypatch, tmp_path
):
    monkeypatch.setattr(distillery, "config", make_preservation_mount_config(tmp_path))
    storage_root = tmp_path / "ocfl-storage"
    write_conformant_ocfl_storage_root(storage_root)
    declaration_path = storage_root.joinpath("0=ocfl_1.1")
    original_mtime = declaration_path.stat().st_mtime_ns

    distillery.initialize_ocfl_storage_root()

    assert declaration_path.stat().st_mtime_ns == original_mtime


def test_initialize_ocfl_storage_root_raises_when_nonconformant(monkeypatch, tmp_path):
    monkeypatch.setattr(distillery, "config", make_preservation_mount_config(tmp_path))
    storage_root = tmp_path / "ocfl-storage"
    write_conformant_ocfl_storage_root(storage_root)
    storage_root.joinpath("ocfl_layout.json").unlink()

    with pytest.raises(RuntimeError):
        distillery.initialize_ocfl_storage_root()


def test_load_ocfl_inventory_builds_fresh_shell_when_missing(tmp_path):
    object_root = tmp_path / "obj"

    inventory = distillery.load_ocfl_inventory(object_root, "id1")

    assert inventory["id"] == "id1"
    assert inventory["head"] is None
    assert inventory["digestAlgorithm"] == "sha256"


def test_load_ocfl_inventory_loads_existing_file(tmp_path):
    object_root = tmp_path / "obj"
    object_root.mkdir()
    existing = {"id": "id1", "head": "v0001"}
    object_root.joinpath("inventory.json").write_text(json.dumps(existing))

    inventory = distillery.load_ocfl_inventory(object_root, "id1")

    assert inventory == existing


def test_write_ocfl_inventory_files_writes_inventory_and_sidecar(tmp_path):
    directory = tmp_path / "somewhere"
    directory.mkdir()
    inventory = cascflow.ocfl.build_inventory("id1")
    inventory = cascflow.ocfl.add_version(
        inventory, {"a.txt": "digest_a"}, created="t1"
    )

    distillery.write_ocfl_inventory_files(directory, inventory)

    assert json.loads(directory.joinpath("inventory.json").read_text()) == inventory
    sidecar = directory.joinpath("inventory.json.sha256").read_text()
    assert sidecar.endswith(" inventory.json\n")


def test_write_current_ocfl_inventory_writes_declaration_and_cleans_up_staging(
    tmp_path,
):
    object_root = tmp_path / "obj"
    staging_root = tmp_path / "staging"
    staging_root.mkdir()
    inventory = cascflow.ocfl.build_inventory("id1")
    inventory = cascflow.ocfl.add_version(
        inventory, {"a.txt": "digest_a"}, created="t1"
    )

    distillery.write_current_ocfl_inventory(object_root, inventory, staging_root)

    assert object_root.joinpath("0=ocfl_object_1.1").read_text() == "ocfl_object_1.1\n"
    assert json.loads(object_root.joinpath("inventory.json").read_text()) == inventory
    assert object_root.joinpath("inventory.json.sha256").exists()
    # the temporary staging directory used internally is cleaned up
    assert list(staging_root.iterdir()) == []


def test_write_current_ocfl_inventory_replaces_on_a_later_call(tmp_path):
    object_root = tmp_path / "obj"
    staging_root = tmp_path / "staging"
    staging_root.mkdir()
    v1 = cascflow.ocfl.add_version(
        cascflow.ocfl.build_inventory("id1"), {"a.txt": "digest_a"}, created="t1"
    )
    v2 = cascflow.ocfl.add_version(
        v1, {"a.txt": "digest_a", "b.txt": "d2"}, created="t2"
    )

    distillery.write_current_ocfl_inventory(object_root, v1, staging_root)
    distillery.write_current_ocfl_inventory(object_root, v2, staging_root)

    assert json.loads(object_root.joinpath("inventory.json").read_text()) == v2
    # the declaration file isn't rewritten/duplicated on the later call
    assert object_root.joinpath("0=ocfl_object_1.1").read_text() == "ocfl_object_1.1\n"


def test_build_metadata_filename_namespaces_by_component_id():
    archival_object = {"component_id": "aspace_1"}

    assert distillery.build_metadata_filename(archival_object) == (
        "_metadata-aspace_1.json"
    )


def test_build_version_files_maps_filenames_to_digests_and_sources(tmp_path):
    file1 = tmp_path / "a.txt"
    file2 = tmp_path / "b.txt"
    file1.write_bytes(b"aaa")
    file2.write_bytes(b"bbb")
    archival_object = {"component_id": "aspace_1", "title": "Test"}

    digests, fixity, sources, ao_bytes = distillery.build_version_files(
        archival_object, {"a.txt": file1, "b.txt": file2}
    )

    assert set(digests.keys()) == {"a.txt", "b.txt", "_metadata-aspace_1.json"}
    assert digests["a.txt"] == hashlib.sha256(b"aaa").hexdigest()
    assert fixity["md5"]["a.txt"] == hashlib.md5(b"aaa").hexdigest()
    assert sources["a.txt"] == file1
    assert ao_bytes == json.dumps(archival_object, indent=4).encode()
    assert digests["_metadata-aspace_1.json"] == hashlib.sha256(ao_bytes).hexdigest()
    assert fixity["md5"]["_metadata-aspace_1.json"] == hashlib.md5(ao_bytes).hexdigest()


def test_write_ocfl_version_writes_content_and_inventory(tmp_path, monkeypatch):
    mount_parent = tmp_path / "mount"
    monkeypatch.setattr(
        distillery, "config", make_preservation_mount_config(mount_parent)
    )
    source_dir = tmp_path / "source"
    source_dir.mkdir()
    filepath = source_dir / "photo.tif"
    filepath.write_bytes(b"photo-bytes")
    archival_object = {
        "component_id": "aspace_1",
        "external_ark_url": "https://n2t.net/ark:99999/b3xq7z",
    }

    inventory = distillery.write_ocfl_version(archival_object, {"photo.tif": filepath})

    assert inventory["head"] == "v0001"
    object_root = mount_parent / "ocfl-storage" / "b3x" / "q7z" / "b3xq7z"
    assert (
        object_root / "v0001" / "content" / "photo.tif"
    ).read_bytes() == b"photo-bytes"
    assert (object_root / "v0001" / "content" / "_metadata-aspace_1.json").exists()
    assert (object_root / "inventory.json").exists()
    # the temporary staging directory used internally is cleaned up
    assert list((mount_parent / "ocfl-staging").iterdir()) == []


def test_write_ocfl_version_logs_vault_url_of_object_root(
    tmp_path, monkeypatch, caplog
):
    mount_parent = tmp_path / "mount"
    monkeypatch.setattr(
        distillery, "config", make_preservation_mount_config(mount_parent)
    )
    source_dir = tmp_path / "source"
    source_dir.mkdir()
    filepath = source_dir / "photo.tif"
    filepath.write_bytes(b"photo-bytes")
    archival_object = {
        "component_id": "aspace_1",
        "external_ark_url": "https://n2t.net/ark:99999/b3xq7z",
    }

    with caplog.at_level(logging.INFO, logger=distillery.logger.name):
        distillery.write_ocfl_version(archival_object, {"photo.tif": filepath})

    assert (
        "OCFL VERSION WRITTEN: v0001 → https://vault.example.edu/b3x/q7z/b3xq7z/"
        in caplog.text
    )
    assert str(mount_parent) not in caplog.text


def test_write_ocfl_version_writes_ark_compact_name_as_inventory_id(
    tmp_path, monkeypatch
):
    mount_parent = tmp_path / "mount"
    monkeypatch.setattr(
        distillery, "config", make_preservation_mount_config(mount_parent)
    )
    source_dir = tmp_path / "source"
    source_dir.mkdir()
    filepath = source_dir / "photo.tif"
    filepath.write_bytes(b"photo-bytes")
    archival_object = {
        "component_id": "aspace_1",
        "external_ark_url": "https://n2t.net/ark:99999/b3xq7z",
    }

    inventory = distillery.write_ocfl_version(archival_object, {"photo.tif": filepath})

    assert inventory["id"] == "ark:99999/b3xq7z"


def test_write_ocfl_version_does_not_recopy_unchanged_content_on_second_version(
    tmp_path, monkeypatch
):
    mount_parent = tmp_path / "mount"
    monkeypatch.setattr(
        distillery, "config", make_preservation_mount_config(mount_parent)
    )
    source_dir = tmp_path / "source"
    source_dir.mkdir()
    photo = source_dir / "photo.tif"
    photo.write_bytes(b"photo-bytes")
    audio = source_dir / "audio.wav"
    audio.write_bytes(b"audio-bytes")
    archival_object = {
        "component_id": "aspace_1",
        "external_ark_url": "https://n2t.net/ark:99999/b3xq7z",
    }

    distillery.write_ocfl_version(archival_object, {"photo.tif": photo})
    inventory = distillery.write_ocfl_version(
        archival_object, {"photo.tif": photo, "audio.wav": audio}
    )

    object_root = mount_parent / "ocfl-storage" / "b3x" / "q7z" / "b3xq7z"
    assert inventory["head"] == "v0002"
    # photo.tif's bytes (and _metadata-aspace_1.json's, since it's unchanged
    # too) were already stored in v0001 -- v0002 shouldn't duplicate them
    assert not (object_root / "v0002" / "content" / "photo.tif").exists()
    assert not (object_root / "v0002" / "content" / "_metadata-aspace_1.json").exists()
    assert (
        object_root / "v0002" / "content" / "audio.wav"
    ).read_bytes() == b"audio-bytes"


def test_resolve_ocfl_user_uses_github_actor_and_profile_url_when_present(
    monkeypatch,
):
    monkeypatch.setenv("GITHUB_ACTOR", "someuser")

    assert distillery.resolve_ocfl_user() == (
        "someuser",
        "https://github.com/someuser",
    )


def test_resolve_ocfl_user_falls_back_to_distillery_identity_when_actor_not_set(
    monkeypatch,
):
    monkeypatch.delenv("GITHUB_ACTOR", raising=False)

    assert distillery.resolve_ocfl_user() == (
        "distillery",
        "https://github.com/caltechlibrary/distillery",
    )


def test_ocfl_relative_storage_path_joins_mount_storage_and_tuple_path(monkeypatch):
    monkeypatch.setattr(distillery, "config", make_preservation_mount_config("/mnt"))
    inventory = cascflow.ocfl.build_inventory("ark:99999/b3xq7z")

    path = distillery.ocfl_relative_storage_path(inventory)

    assert path == "mnt/ocfl-storage/b3x/q7z/b3xq7z"


def test_construct_vault_file_version_builds_https_uri_to_object_root(
    monkeypatch,
):
    monkeypatch.setattr(
        distillery,
        "config",
        make_preservation_mount_config(
            "/mnt", PRESERVATION_VAULT_BASE_URL="https://vault.example.edu"
        ),
    )
    inventory = cascflow.ocfl.build_inventory("ark:99999/b3xq7z")

    file_version = distillery.construct_vault_file_version(inventory)

    assert file_version == {
        "file_uri": "https://vault.example.edu/b3x/q7z/b3xq7z/",
        "use_statement": "OCFL-Object-Root",
        "publish": False,
    }


def test_construct_vault_file_version_tolerates_trailing_slash_in_base_url(
    monkeypatch,
):
    monkeypatch.setattr(
        distillery,
        "config",
        make_preservation_mount_config(
            "/mnt", PRESERVATION_VAULT_BASE_URL="https://vault.example.edu/"
        ),
    )
    inventory = cascflow.ocfl.build_inventory("ark:99999/b3xq7z")

    file_version = distillery.construct_vault_file_version(inventory)

    assert file_version["file_uri"] == "https://vault.example.edu/b3x/q7z/b3xq7z/"


def test_build_inventory_manifest_note_label_joins_path_with_fullwidth_solidus(
    monkeypatch,
):
    monkeypatch.setattr(distillery, "config", make_preservation_mount_config("/mnt"))
    inventory = cascflow.ocfl.build_inventory("ark:99999/b3xq7z")
    inventory = cascflow.ocfl.add_version(
        inventory, {"a.txt": "digest_a"}, created="t1"
    )

    label = distillery.build_inventory_manifest_note_label(inventory)

    assert label == "mnt／ocfl-storage／b3x／q7z／b3xq7z (latest: v0001)"


def test_build_inventory_manifest_note_sorts_lines_by_filename_not_digest(
    monkeypatch,
):
    monkeypatch.setattr(distillery, "config", make_preservation_mount_config("/mnt"))
    inventory = cascflow.ocfl.build_inventory("ark:99999/b3xq7z")
    # digest order and filename order deliberately disagree (digest_1 <
    # digest_2, but zebra.txt > apple.txt) so this actually pins
    # filename-based sorting rather than passing by coincidence.
    inventory = cascflow.ocfl.add_version(
        inventory,
        {"zebra.txt": "digest_1", "apple.txt": "digest_2"},
        created="t1",
    )

    note = distillery.build_inventory_manifest_note(inventory)

    assert note["jsonmodel_type"] == "note_digital_object"
    assert note["type"] == "altformavail"
    assert note["publish"] is False
    assert note["content"][0] == "apple.txt\nzebra.txt"


def test_update_inventory_manifest_note_replaces_prior_ocfl_note_only(monkeypatch):
    monkeypatch.setattr(distillery, "config", make_preservation_mount_config("/mnt"))
    digital_object = {
        "notes": [
            {
                "jsonmodel_type": "note_digital_object",
                "type": "altformavail",
                "label": "stale label from a previous version",
                "content": ["old"],
            },
            {
                "jsonmodel_type": "note_digital_object",
                "type": "odd",
                "label": "Other Note",
                "content": ["keep me"],
            },
        ]
    }
    inventory = cascflow.ocfl.build_inventory("ark:99999/b3xq7z")
    inventory = cascflow.ocfl.add_version(
        inventory, {"a.txt": "digest_a"}, created="t1"
    )

    result = distillery.update_inventory_manifest_note(digital_object, inventory)

    ocfl_notes = [n for n in result["notes"] if n["type"] == "altformavail"]
    other_notes = [n for n in result["notes"] if n["type"] == "odd"]
    assert len(ocfl_notes) == 1
    assert "old" not in ocfl_notes[0]["content"][0]
    assert len(other_notes) == 1


def test_process_archival_object_preservation_files_writes_version_and_updates_as(
    tmp_path, monkeypatch
):
    storage_root = tmp_path / "ocfl_root"
    monkeypatch.setattr(
        distillery,
        "config",
        make_preservation_mount_config(
            storage_root,
            PRESERVATION_VAULT_BASE_URL="https://vault.example.edu",
        ),
    )
    source_dir = tmp_path / "source"
    source_dir.mkdir()
    filepath = source_dir / "photo.tif"
    filepath.write_bytes(b"photo-bytes")
    archival_object = {
        "component_id": "aspace_1",
        "external_ark_url": "https://n2t.net/ark:99999/b3xq7z",
        "instances": [{"digital_object": {"ref": "/digital_objects/1"}}],
    }

    s3_put_calls = []
    monkeypatch.setattr(
        distillery.cascflow,
        "s3_put_object",
        lambda bucket, key, **kwargs: s3_put_calls.append((bucket, key, kwargs)),
    )

    save_calls = []
    monkeypatch.setattr(
        distillery.cascflow,
        "save_digital_object_file_versions",
        lambda ao, fvs: save_calls.append((ao, fvs)),
    )

    digital_object_state = {"uri": "/digital_objects/1", "notes": []}
    post_calls = []

    def fake_archivesspace_get(uri):
        class Resp:
            def json(self):
                return digital_object_state

        return Resp()

    def fake_archivesspace_post(uri, obj):
        post_calls.append((uri, obj))

    monkeypatch.setattr(
        distillery.cascflow, "archivesspace_get", fake_archivesspace_get
    )
    monkeypatch.setattr(
        distillery.cascflow, "archivesspace_post", fake_archivesspace_post
    )

    distillery.process_archival_object_preservation_files(
        archival_object, "/digital_objects/1", {"photo.tif": filepath}
    )

    # preservation writes nothing to S3: the OCFL object lives on the NAS
    # and is described in ArchivesSpace, nowhere else
    assert s3_put_calls == []

    assert len(save_calls) == 1
    file_uris = {file_version["file_uri"] for file_version in save_calls[0][1]}
    assert file_uris == {"https://vault.example.edu/b3x/q7z/b3xq7z/"}
    assert len(post_calls) == 1
    posted_uri, posted_digital_object = post_calls[0]
    assert posted_uri == "/digital_objects/1"
    ocfl_notes = [
        n for n in posted_digital_object["notes"] if n["type"] == "altformavail"
    ]
    assert len(ocfl_notes) == 1


def test_validate_digital_files_for_preservation_raises_when_no_files_found(tmp_path):
    source_path = tmp_path / "source"
    source_path.mkdir()

    with pytest.raises(cascflow.ValidationFailed, match="NO FILES FOUND"):
        distillery.validate_digital_files_for_preservation(
            make_validation_results(source_path)
        )


def test_validate_digital_files_for_preservation_raises_for_ineligible_archival_objects(
    tmp_path,
):
    source_path = tmp_path / "source"
    source_path.mkdir()
    (source_path / "aspace_bad_1.tif").write_bytes(b"abc")
    validation_results = make_validation_results(
        source_path,
        ineligible_archival_objects=[
            {
                "component_id": "aspace_bad_1",
                "detail": "❌ ARCHIVAL OBJECT NOT FOUND: aspace_bad_1",
            }
        ],
    )

    with pytest.raises(RuntimeError, match="INELIGIBLE ARCHIVAL OBJECTS FOUND"):
        distillery.validate_digital_files_for_preservation(validation_results)


def test_validate_digital_files_for_preservation_accepts_nested_directories(
    tmp_path, monkeypatch, caplog
):
    source_path = tmp_path / "source"
    nested = source_path / "aspace_1" / "Folder1" / "deeper"
    nested.mkdir(parents=True)
    (source_path / "aspace_1" / "top.pdf").write_bytes(b"a")
    (nested / "deep.tif").write_bytes(b"b")
    allow_storage_check(monkeypatch, tmp_path)

    with caplog.at_level(logging.INFO, logger="distillery"):
        distillery.validate_digital_files_for_preservation(
            make_validation_results(source_path, nested_directories=["ignored"])
        )

    # counts every file beneath the item, not cascflow's one level
    assert "FILE COUNT: 2" in caplog.text


def test_validate_digital_files_for_preservation_raises_for_reserved_filename(
    tmp_path,
):
    source_path = tmp_path / "source"
    aspace_dir = source_path / "aspace_1"
    aspace_dir.mkdir(parents=True)
    (aspace_dir / "_metadata-aspace_1.json").write_text("{}")

    validation_results = make_validation_results(source_path)

    with pytest.raises(RuntimeError, match="RESERVED FILENAME"):
        distillery.validate_digital_files_for_preservation(validation_results)


def test_validate_digital_files_for_preservation_allows_reserved_filename_in_a_subdirectory(
    tmp_path, monkeypatch
):
    # only the top of content/ holds the metadata snapshot
    source_path = tmp_path / "source"
    subdirectory = source_path / "aspace_1" / "Folder1"
    subdirectory.mkdir(parents=True)
    (subdirectory / "_metadata-aspace_1.json").write_text("{}")
    allow_storage_check(monkeypatch, tmp_path)

    distillery.validate_digital_files_for_preservation(
        make_validation_results(source_path)
    )


def test_validate_digital_files_for_preservation_allows_non_matching_metadata_filename(
    tmp_path, monkeypatch
):
    # A file matching the naming *convention* but not THIS entry's own
    # derived name isn't a real collision -- only an exact match is.
    source_path = tmp_path / "source"
    aspace_dir = source_path / "aspace_1"
    aspace_dir.mkdir(parents=True)
    (aspace_dir / "_metadata-some_other_id.json").write_text("{}")
    allow_storage_check(monkeypatch, tmp_path)

    distillery.validate_digital_files_for_preservation(
        make_validation_results(source_path)
    )


def test_validate_digital_files_for_preservation_raises_when_space_is_insufficient(
    tmp_path, monkeypatch
):
    source_path = tmp_path / "source"
    source_path.mkdir()
    # Create a 10-byte top-level file entry.
    (source_path / "aspace_1").write_bytes(b"0123456789")

    class DummyDiskUsage:
        total = 100
        used = 95
        free = 10

    monkeypatch.setattr(distillery, "config", lambda key, **kwargs: str(tmp_path))
    monkeypatch.setattr(distillery.shutil, "disk_usage", lambda _p: DummyDiskUsage())

    validation_results = make_validation_results(source_path)

    with pytest.raises(RuntimeError, match="INSUFFICIENT LOCAL SPACE"):
        distillery.validate_digital_files_for_preservation(validation_results)


def test_validate_digital_files_for_preservation_raises_for_an_item_without_files(
    tmp_path,
):
    source_path = tmp_path / "source"
    (source_path / "aspace_1.tif").parent.mkdir()
    (source_path / "aspace_1.tif").write_bytes(b"abc")
    (source_path / "aspace_2" / "Folder2" / "empty").mkdir(parents=True)

    with pytest.raises(RuntimeError, match="EMPTY DIRECTORIES FOUND"):
        distillery.validate_digital_files_for_preservation(
            make_validation_results(source_path)
        )


def test_validate_digital_files_for_preservation_accepts_flat_items_without_warnings(
    tmp_path, monkeypatch, caplog
):
    source_path = tmp_path / "source"
    (source_path / "aspace_1").mkdir(parents=True)
    (source_path / "aspace_1" / "aspace_1_0001.tif").write_bytes(b"a")
    (source_path / "aspace_1" / "aspace_1_0002.tif").write_bytes(b"b")
    (source_path / "aspace_2.pdf").write_bytes(b"c")
    allow_storage_check(monkeypatch, tmp_path)

    with caplog.at_level(logging.INFO, logger="distillery"):
        distillery.validate_digital_files_for_preservation(
            make_validation_results(source_path)
        )

    assert "FILE COUNT: 3" in caplog.text
    for warning in (
        "ONLY ONE DIRECTORY",
        "EMPTY DIRECTORIES",
        "MAY NOT COPY CLEANLY",
        "DIFFER ONLY IN LETTER CASE",
    ):
        assert warning not in caplog.text


def test_validate_digital_files_for_preservation_warns_about_empty_subdirectories(
    tmp_path, monkeypatch, caplog
):
    source_path = tmp_path / "source"
    item = source_path / "aspace_1"
    (item / "Folder1" / "notes").mkdir(parents=True)
    (item / "Folder1" / "drafts" / "old").mkdir(parents=True)
    (item / "Folder1" / "image.tif").write_bytes(b"abc")
    # holds a file only two levels down, so neither directory is empty
    (item / "Folder1" / "photos" / "2005").mkdir(parents=True)
    (item / "Folder1" / "photos" / "2005" / "a.tif").write_bytes(b"a")
    allow_storage_check(monkeypatch, tmp_path)

    with caplog.at_level(logging.WARNING, logger="distillery"):
        distillery.validate_digital_files_for_preservation(
            make_validation_results(source_path)
        )

    assert "photos" not in caplog.text
    assert "EMPTY DIRECTORIES WILL NOT BE PRESERVED" in caplog.text
    assert "aspace_1/Folder1/notes/" in caplog.text
    # only the outermost of nested empty directories
    assert "aspace_1/Folder1/drafts/\n" in caplog.text + "\n"
    assert "drafts/old" not in caplog.text


def test_validate_digital_files_for_preservation_warns_about_a_single_directory(
    tmp_path, monkeypatch, caplog
):
    source_path = tmp_path / "source"
    (source_path / "aspace_1" / "Folder1").mkdir(parents=True)
    (source_path / "aspace_1" / "Folder1" / "a.pdf").write_bytes(b"abc")
    (source_path / "aspace_2").mkdir()
    (source_path / "aspace_2" / "b.pdf").write_bytes(b"abc")
    allow_storage_check(monkeypatch, tmp_path)

    with caplog.at_level(logging.WARNING, logger="distillery"):
        distillery.validate_digital_files_for_preservation(
            make_validation_results(source_path)
        )

    assert (
        "ONLY ONE DIRECTORY IN aspace_1; ITS FILES WILL BE PRESERVED UNDER "
        "content/Folder1/" in caplog.text
    )
    assert "ONLY ONE DIRECTORY IN aspace_2" not in caplog.text


def test_validate_digital_files_for_preservation_warns_about_unportable_paths(
    tmp_path, monkeypatch, caplog
):
    source_path = tmp_path / "source"
    item = source_path / "aspace_1"
    item.mkdir(parents=True)
    (item / "plain name & (copy).pdf").write_bytes(b"a")
    (item / "Report.pdf").write_bytes(b"b")
    (item / ("a" * 201)).write_bytes(b"c")
    allow_storage_check(monkeypatch, tmp_path)
    filepaths_by_logical_path = {
        "plain name & (copy).pdf": item / "plain name & (copy).pdf",
        "Report.pdf": item / "Report.pdf",
        "report.pdf": item / "Report.pdf",
        "Cafe\u0301.pdf": item / "Report.pdf",
        "a" * 201: item / ("a" * 201),
        "what?.pdf": item / "Report.pdf",
    }

    with caplog.at_level(logging.WARNING, logger="distillery"):
        distillery.warn_about_unportable_paths({item: filepaths_by_logical_path})

    assert "plain name & (copy).pdf" not in caplog.text
    assert "Cafe\u0301.pdf is not in Unicode NFC form" in caplog.text
    assert "201 characters long, over 200" in caplog.text
    assert "characters Windows can’t store in 'what?.pdf': '?'" in caplog.text
    assert "aspace_1: Report.pdf and report.pdf" in caplog.text


def test_path_portability_problems_flags_trailing_space_or_period():
    assert distillery.path_portability_problems("ok/name.pdf") == []
    assert distillery.path_portability_problems("folder./name.pdf") == [
        "a name ending in a space or period: 'folder.'"
    ]


def test_validate_settings_for_preservation_raises_for_missing_settings():
    settings_validation_results = make_settings_validation_results(
        missing=[
            {
                "key": "RESOLVER_BUCKET",
                "kind": "string",
                "status": "missing",
                "detail": "RESOLVER_BUCKET is not set",
            }
        ]
    )

    with pytest.raises(RuntimeError, match="SETTINGS VALIDATION FAILED"):
        distillery.validate_settings_for_preservation(settings_validation_results)


def test_validate_settings_for_preservation_raises_for_invalid_settings():
    settings_validation_results = make_settings_validation_results(
        invalid=[
            {
                "key": "PRESERVATION_MOUNT_POINT",
                "kind": "directory",
                "status": "invalid",
                "detail": "PRESERVATION_MOUNT_POINT is not a directory",
            }
        ]
    )

    with pytest.raises(RuntimeError, match="SETTINGS VALIDATION FAILED"):
        distillery.validate_settings_for_preservation(settings_validation_results)


def test_validate_settings_for_preservation_happy_path_no_exception():
    settings_validation_results = make_settings_validation_results()

    distillery.validate_settings_for_preservation(settings_validation_results)


def test_ensure_digital_object_creates_when_none_exist(monkeypatch):
    archival_object = {"component_id": "aspace_1", "instances": []}

    def fake_create_digital_object(obj):
        obj["instances"].append({"digital_object": {"ref": "/digital_objects/1"}})
        return "/digital_objects/1", obj

    monkeypatch.setattr(
        distillery.cascflow, "create_digital_object", fake_create_digital_object
    )

    digital_object_uri, returned_archival_object = distillery.ensure_digital_object(
        archival_object
    )

    assert digital_object_uri == "/digital_objects/1"
    assert (
        returned_archival_object["instances"][0]["digital_object"]["ref"]
        == "/digital_objects/1"
    )


def test_ensure_digital_object_returns_existing_when_one_exists():
    archival_object = {
        "component_id": "aspace_1",
        "instances": [{"digital_object": {"ref": "/digital_objects/99"}}],
    }

    digital_object_uri, returned_archival_object = distillery.ensure_digital_object(
        archival_object
    )

    assert digital_object_uri == "/digital_objects/99"
    assert returned_archival_object == archival_object


def test_ensure_digital_object_finds_existing_after_other_instances():
    archival_object = {
        "component_id": "aspace_1",
        "instances": [
            {"instance_type": "mixed_materials", "sub_container": {}},
            {"digital_object": {"ref": "/digital_objects/99"}},
        ],
    }

    digital_object_uri, returned_archival_object = distillery.ensure_digital_object(
        archival_object
    )

    assert digital_object_uri == "/digital_objects/99"
    assert returned_archival_object == archival_object


def test_ensure_digital_object_raises_when_multiple_exist():
    archival_object = {
        "component_id": "aspace_1",
        "instances": [
            {"digital_object": {"ref": "/digital_objects/1"}},
            {"digital_object": {"ref": "/digital_objects/2"}},
        ],
    }

    with pytest.raises(ValueError, match="MULTIPLE DIGITAL OBJECTS FOUND"):
        distillery.ensure_digital_object(archival_object)


def test_mint_ark_for_archival_object_skips_when_nma_or_naan_not_configured(
    monkeypatch,
):
    monkeypatch.setattr(
        distillery, "config", lambda key, **kwargs: kwargs.get("default")
    )

    archival_object = {"component_id": "aspace_1"}

    assert distillery.mint_ark_for_archival_object(archival_object) is None
    assert "external_ark_url" not in archival_object


def test_mint_ark_for_archival_object_skips_when_existing_ark_is_valid(monkeypatch):
    def fake_config(key, **kwargs):
        values = {"OUR_NMA": "resolver.example.org", "OUR_NAAN": "99999"}
        return values.get(key, kwargs.get("default"))

    monkeypatch.setattr(distillery, "config", fake_config)

    archival_object = {
        "component_id": "aspace_1",
        "external_ark_url": "https://resolver.example.org/ark:/99999/abc123x",
    }

    assert distillery.mint_ark_for_archival_object(archival_object) is None
    # Untouched -- an already-valid ARK is left as-is, not re-minted
    assert (
        archival_object["external_ark_url"]
        == "https://resolver.example.org/ark:/99999/abc123x"
    )


def test_mint_ark_for_archival_object_raises_when_s3_connection_fails(monkeypatch):
    def fake_config(key, **kwargs):
        values = {"OUR_NMA": "resolver.example.org", "OUR_NAAN": "99999"}
        return values.get(key, kwargs.get("default"))

    monkeypatch.setattr(distillery, "config", fake_config)
    monkeypatch.setattr(distillery.cascflow, "establish_s3_connection", lambda: None)

    archival_object = {"component_id": "aspace_1"}

    with pytest.raises(RuntimeError, match="Failed to establish S3 connection"):
        distillery.mint_ark_for_archival_object(archival_object)


def test_mint_ark_for_archival_object_mints_and_sets_external_ark_url(monkeypatch):
    def fake_config(key, **kwargs):
        values = {
            "OUR_NMA": "resolver.example.org",
            "OUR_NAAN": "99999",
            "ARCHIVESSPACE_STAFF_URL": "https://archivesspace.example.org",
            "RESOLVER_BUCKET": "resolver-bucket",
        }
        return values.get(key, kwargs.get("default"))

    # distillery's own config() calls, and cascflow's internal config() calls
    # (used inside establish_s3_connection()) are two separate lookups --
    # both need patching for this to run hermetically. See get_our_ark's
    # equivalent test in alchemist for the same reasoning.
    monkeypatch.setattr(distillery, "config", fake_config)
    monkeypatch.setattr(distillery.cascflow.cascflow, "_config", fake_config)

    mint_calls = []

    def fake_mint_ark(**kwargs):
        mint_calls.append(kwargs)
        return "ark:99999/abc123x"

    monkeypatch.setattr(arkminter, "mint_ark", fake_mint_ark)

    archival_object = {
        "component_id": "aspace_1",
        "title": "Test AO",
        "uri": "/repositories/2/archival_objects/1",
    }

    minted = distillery.mint_ark_for_archival_object(archival_object)

    assert minted == "ark:99999/abc123x"
    assert (
        archival_object["external_ark_url"]
        == "https://resolver.example.org/ark:99999/abc123x"
    )
    assert len(mint_calls) == 1
    assert mint_calls[0]["bucket_name"] == "resolver-bucket"
    assert mint_calls[0]["redirect_target"] == (
        "https://archivesspace.example.org"
        "/resolve/readonly?uri=/repositories/2/archival_objects/1"
    )
    assert mint_calls[0]["nma"] == "resolver.example.org"
    assert mint_calls[0]["naan"] == "99999"
    assert mint_calls[0]["title"] == "Test AO"
    assert mint_calls[0]["s3_client"] is not None


# Video transcoding with Athanor (ADR 0007)


def make_video_config(mount_parent, **overrides):
    values = {"FFMPEG_PATH": "/usr/bin/ffmpeg", "FFPROBE_PATH": "/usr/bin/ffprobe"}
    values.update(overrides)
    return make_preservation_mount_config(mount_parent, **values)


def make_item(tmp_path):
    """An item directory like a digitized film reel: a v210 master and an
    H.264 access copy, each with its saved MD5, and the vendor’s XML."""
    item = tmp_path / "source" / "aspace_1"
    item.mkdir(parents=True)
    paths = {
        "master": item / "reel_prsv.mov",
        "master_md5": item / "reel_prsv.mov.md5",
        "access": item / "reel_access.mp4",
        "access_md5": item / "reel_access.mp4.md5",
        "xml": item / "reel_Metadata.xml",
    }
    for name, path in paths.items():
        path.write_bytes(name.encode())
    access_md5 = hashlib.md5(b"access").hexdigest().upper()
    paths["access_md5"].write_text(f"{access_md5}  reel_access.mp4\r\n")
    return paths


def as_filepaths_by_logical_path(paths):
    """{logical path: path} for files directly in one item directory."""
    return {path.name: path for path in sorted(paths)}


def fake_assess(path, ffprobe=None):
    if path.name.endswith("_prsv.mov"):
        return athanor.Assessment(path, transcode=True)
    return athanor.Assessment(path, transcode=False, reason="video is h264")


def fake_transcode(path, output_dir, *, ffmpeg, ffprobe, assessment):
    mkv, log = athanor.output_paths(path, output_dir)
    mkv.write_bytes(b"ffv1")
    log.write_text("# TRANSCODING LOG\n")
    return athanor.Result(
        source=path,
        output=mkv,
        log=log,
        md5="0" * 32,
        source_bytes=10,
        output_bytes=4,
        frame_counts=[1],
        labeled_properties=[],
    )


def test_assess_videos_needs_no_ffprobe_without_video(tmp_path, monkeypatch):
    monkeypatch.setattr(distillery, "config", make_preservation_mount_config(tmp_path))
    paths = make_item(tmp_path)

    assessments = distillery.assess_videos([paths["xml"], paths["master_md5"]])

    assert assessments == {"transcode": [], "needs_review": [], "keep": []}


def test_assess_videos_raises_when_ffprobe_is_not_set(tmp_path, monkeypatch):
    monkeypatch.setattr(distillery, "config", make_preservation_mount_config(tmp_path))
    paths = make_item(tmp_path)

    with pytest.raises(RuntimeError, match="FFPROBE_PATH"):
        distillery.assess_videos([paths["master"]])


def test_assess_videos_sorts_videos_by_what_happens_to_them(tmp_path, monkeypatch):
    monkeypatch.setattr(distillery, "config", make_video_config(tmp_path))
    paths = make_item(tmp_path)
    review = paths["master"].with_name("other_prsv.mov")
    review.write_bytes(b"other")

    def assess(path, ffprobe=None):
        if path == review:
            return athanor.Assessment(
                path, transcode=True, problems=["data stream would be dropped"]
            )
        return fake_assess(path, ffprobe)

    monkeypatch.setattr(athanor, "assess", assess)

    assessments = distillery.assess_videos(list(paths.values()) + [review])

    assert [a.path for a in assessments["transcode"]] == [paths["master"]]
    assert [a.path for a in assessments["keep"]] == [paths["access"]]
    assert [a.path for a in assessments["needs_review"]] == [review]


def test_check_video_assessments_raises_for_review_problems(
    tmp_path, monkeypatch, caplog
):
    monkeypatch.setattr(distillery, "config", make_video_config(tmp_path))
    review = athanor.Assessment(
        tmp_path / "reel_prsv.mov",
        transcode=True,
        problems=["data stream would be dropped"],
    )

    with caplog.at_level(logging.ERROR, logger="distillery"):
        with pytest.raises(RuntimeError, match="NEED REVIEW"):
            distillery.check_video_assessments(
                {"transcode": [], "needs_review": [review], "keep": []}
            )

    assert "reel_prsv.mov: data stream would be dropped" in caplog.text


def test_check_video_assessments_needs_ffmpeg_only_to_transcode(tmp_path, monkeypatch):
    monkeypatch.setattr(
        distillery, "config", make_video_config(tmp_path, FFMPEG_PATH=None)
    )
    master = athanor.Assessment(tmp_path / "reel_prsv.mov", transcode=True)
    access = athanor.Assessment(tmp_path / "reel_access.mp4", transcode=False)

    distillery.check_video_assessments(
        {"transcode": [], "needs_review": [], "keep": [access]}
    )
    with pytest.raises(RuntimeError, match="FFMPEG_PATH"):
        distillery.check_video_assessments(
            {"transcode": [master], "needs_review": [], "keep": []}
        )


def test_validate_videos_for_preservation_logs_the_plan(tmp_path, monkeypatch, caplog):
    monkeypatch.setattr(distillery, "config", make_video_config(tmp_path))
    monkeypatch.setattr(athanor, "assess", fake_assess)
    make_item(tmp_path)

    with caplog.at_level(logging.INFO, logger="distillery"):
        distillery.validate_videos_for_preservation(tmp_path / "source")

    assert "TRANSCODE TO FFV1: aspace_1/reel_prsv.mov" in caplog.text
    assert "PRESERVE AS IS: aspace_1/reel_access.mp4 (video is h264)" in caplog.text


def test_transcoded_videos_replaces_the_master_and_drops_md5_files(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(distillery, "config", make_video_config(tmp_path))
    monkeypatch.setattr(athanor, "assess", fake_assess)
    monkeypatch.setattr(athanor, "transcode", fake_transcode)
    paths = make_item(tmp_path)

    with distillery.transcoded_videos(
        as_filepaths_by_logical_path(paths.values())
    ) as preserved:
        names = list(preserved)
        work_dir = preserved["reel_FFV1.mkv"].parent.parent
        assert all(path.exists() for path in preserved.values())

    assert names == [
        "reel_FFV1.mkv",
        "reel_Metadata.xml",
        "reel_TRANSCODE.md",
        "reel_access.mp4",
    ]
    assert work_dir is not None and work_dir.parent == distillery.ocfl_staging_root()
    assert not work_dir.exists()
    assert paths["master"].exists()


def test_transcoded_videos_passes_files_through_without_uncompressed_video(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(distillery, "config", make_video_config(tmp_path))
    monkeypatch.setattr(athanor, "assess", fake_assess)
    paths = make_item(tmp_path)
    filepaths_by_logical_path = as_filepaths_by_logical_path(
        [paths["access"], paths["access_md5"], paths["xml"]]
    )

    with distillery.transcoded_videos(filepaths_by_logical_path) as preserved:
        assert preserved == as_filepaths_by_logical_path(
            [paths["access"], paths["xml"]]
        )

    assert not distillery.ocfl_staging_root().exists()


def test_transcoded_videos_stops_when_a_kept_video_does_not_match_its_md5(
    tmp_path, monkeypatch, caplog
):
    monkeypatch.setattr(distillery, "config", make_video_config(tmp_path))
    monkeypatch.setattr(athanor, "assess", fake_assess)

    def transcode(*args, **kwargs):
        pytest.fail("a bad checksum should stop the batch before transcoding")

    monkeypatch.setattr(athanor, "transcode", transcode)
    paths = make_item(tmp_path)
    paths["access_md5"].write_text(f"{'0' * 32}  reel_access.mp4\n")

    with caplog.at_level(logging.ERROR, logger="distillery"):
        with pytest.raises(RuntimeError, match="MD5 FILE MISMATCH: reel_access.mp4"):
            with distillery.transcoded_videos(
                as_filepaths_by_logical_path(paths.values())
            ):
                pytest.fail("the batch should stop before preserving anything")

    assert hashlib.md5(b"access").hexdigest() in caplog.text
    assert not distillery.ocfl_staging_root().exists()


def test_transcoded_videos_stops_on_a_failed_transcode(tmp_path, monkeypatch):
    monkeypatch.setattr(distillery, "config", make_video_config(tmp_path))
    monkeypatch.setattr(athanor, "assess", fake_assess)
    paths = make_item(tmp_path)

    def failing_transcode(path, output_dir, **kwargs):
        athanor.output_paths(path, output_dir)[1].write_text("partial log")
        raise athanor.VerificationFailed("frame count mismatch")

    monkeypatch.setattr(athanor, "transcode", failing_transcode)

    with pytest.raises(
        cascflow.ValidationFailed, match="frame count mismatch"
    ) as raised:
        with distillery.transcoded_videos(as_filepaths_by_logical_path(paths.values())):
            pytest.fail("the batch should stop before preserving anything")

    assert isinstance(raised.value.__cause__, athanor.VerificationFailed)
    assert list(distillery.ocfl_staging_root().iterdir()) == []


def test_transcoded_videos_lets_a_tool_failure_through(tmp_path, monkeypatch):
    monkeypatch.setattr(distillery, "config", make_video_config(tmp_path))
    monkeypatch.setattr(athanor, "assess", fake_assess)
    paths = make_item(tmp_path)

    def failing_transcode(path, output_dir, **kwargs):
        raise athanor.AthanorError("ffmpeg failed to transcode reel.mov")

    monkeypatch.setattr(athanor, "transcode", failing_transcode)

    with pytest.raises(athanor.AthanorError) as raised:
        with distillery.transcoded_videos(as_filepaths_by_logical_path(paths.values())):
            pytest.fail("the batch should stop before preserving anything")

    assert not isinstance(raised.value, cascflow.ValidationFailed)
    assert list(distillery.ocfl_staging_root().iterdir()) == []


def test_transcoded_videos_refuses_to_overwrite_a_source_file_name(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(distillery, "config", make_video_config(tmp_path))
    monkeypatch.setattr(athanor, "assess", fake_assess)
    monkeypatch.setattr(athanor, "transcode", fake_transcode)
    paths = make_item(tmp_path)
    existing = paths["master"].with_name("reel_FFV1.mkv")
    existing.write_bytes(b"already here")

    with pytest.raises(RuntimeError, match="reel_FFV1.mkv"):
        with distillery.transcoded_videos(
            as_filepaths_by_logical_path([*paths.values(), existing])
        ):
            pytest.fail("the batch should stop before preserving anything")


FFMPEG = shutil.which("ffmpeg")
FFPROBE = shutil.which("ffprobe")


@pytest.mark.skipif(not (FFMPEG and FFPROBE), reason="needs ffmpeg and ffprobe")
def test_transcoded_master_is_preserved_as_ffv1(tmp_path, monkeypatch):
    """Athanor’s real transcode feeding the real OCFL writer."""
    mount_parent = tmp_path / "mount"
    monkeypatch.setattr(
        distillery,
        "config",
        make_preservation_mount_config(
            mount_parent, FFMPEG_PATH=FFMPEG, FFPROBE_PATH=FFPROBE
        ),
    )
    item = tmp_path / "source" / "aspace_1"
    item.mkdir(parents=True)
    master = item / "reel_prsv.mov"
    access = item / "reel_access.mp4"
    for path, codec in ((master, "v210"), (access, "mpeg4")):
        subprocess.run(
            [
                FFMPEG,
                "-hide_banner",
                "-v",
                "error",
                "-f",
                "lavfi",
                "-i",
                "testsrc=size=720x486:rate=30000/1001:duration=0.2",
                "-c:v",
                codec,
                path.as_posix(),
            ],
            check=True,
        )
    master_md5 = hashlib.md5(master.read_bytes()).hexdigest()
    (item / "reel_prsv.mov.md5").write_text(f"{master_md5.upper()}  reel_prsv.mov\r\n")
    access_md5 = hashlib.md5(access.read_bytes()).hexdigest()
    (item / "reel_access.mp4.md5").write_text(f"{access_md5}  reel_access.mp4\n")
    (item / "reel_Metadata.xml").write_text("<MediaAsset/>")
    archival_object = {
        "component_id": "aspace_1",
        "external_ark_url": "https://n2t.net/ark:99999/b3xq7z",
    }

    with distillery.transcoded_videos(distillery.item_filepaths(item)) as preserved:
        inventory = distillery.write_ocfl_version(archival_object, preserved)

    content = (
        mount_parent / "ocfl-storage" / "b3x" / "q7z" / "b3xq7z" / "v0001" / "content"
    )
    assert sorted(path.name for path in content.iterdir()) == [
        "_metadata-aspace_1.json",
        "reel_FFV1.mkv",
        "reel_Metadata.xml",
        "reel_TRANSCODE.md",
        "reel_access.mp4",
    ]
    mkv_md5 = hashlib.md5((content / "reel_FFV1.mkv").read_bytes()).hexdigest()
    assert inventory["fixity"]["md5"][mkv_md5] == ["v0001/content/reel_FFV1.mkv"]
    assert inventory["fixity"]["md5"][access_md5] == ["v0001/content/reel_access.mp4"]
    assert master_md5 in (content / "reel_TRANSCODE.md").read_text()
    assert list((mount_parent / "ocfl-staging").iterdir()) == []
    assert master.exists()


# Nested directories (ADR 0008)


def test_item_filepaths_keeps_a_top_level_file_name(tmp_path):
    item = tmp_path / "aspace_1.tif"
    item.write_bytes(b"abc")

    assert distillery.item_filepaths(item) == {"aspace_1.tif": item}


def test_item_filepaths_drops_the_item_directory_and_keeps_everything_below(tmp_path):
    item = tmp_path / "aspace_1"
    (item / "Folder1" / "Draft paper").mkdir(parents=True)
    (item / "Folder1" / "a.pdf").write_bytes(b"a")
    (item / "Folder1" / "Draft paper" / "b.pdf").write_bytes(b"b")
    (item / "Folder1" / "empty").mkdir()

    assert distillery.item_filepaths(item) == {
        "Folder1/Draft paper/b.pdf": item / "Folder1" / "Draft paper" / "b.pdf",
        "Folder1/a.pdf": item / "Folder1" / "a.pdf",
    }


def test_write_ocfl_version_keeps_subdirectories_under_content(tmp_path, monkeypatch):
    mount_parent = tmp_path / "mount"
    monkeypatch.setattr(
        distillery, "config", make_preservation_mount_config(mount_parent)
    )
    item = tmp_path / "source" / "aspace_1"
    (item / "Folder1" / "Movies").mkdir(parents=True)
    pdf = item / "Folder1" / "Movies" / "2005 2 8 notes.pdf"
    pdf.write_bytes(b"pdf")
    archival_object = {
        "component_id": "aspace_1",
        "external_ark_url": "https://n2t.net/ark:99999/b3xq7z",
    }

    inventory = distillery.write_ocfl_version(
        archival_object, distillery.item_filepaths(item)
    )

    content = (
        mount_parent / "ocfl-storage" / "b3x" / "q7z" / "b3xq7z" / "v0001" / "content"
    )
    assert (
        content / "Folder1" / "Movies" / "2005 2 8 notes.pdf"
    ).read_bytes() == b"pdf"
    assert (content / "_metadata-aspace_1.json").exists()
    assert distillery.build_inventory_manifest_note(inventory)["content"] == [
        "Folder1/Movies/2005 2 8 notes.pdf\n_metadata-aspace_1.json"
    ]


def make_nested_video_item(tmp_path):
    """Two reels whose masters share a name, each in its own directory."""
    item = tmp_path / "source" / "aspace_1"
    for reel in ("reel1", "reel2"):
        directory = item / reel
        directory.mkdir(parents=True)
        (directory / "film_prsv.mov").write_bytes(reel.encode())
        (directory / "film_prsv.mov.md5").write_text("0" * 32)
        (directory / "film_access.mp4").write_bytes(b"access")
    return item


def test_transcoded_videos_keeps_each_ffv1_copy_in_its_directory(tmp_path, monkeypatch):
    monkeypatch.setattr(distillery, "config", make_video_config(tmp_path))
    monkeypatch.setattr(athanor, "assess", fake_assess)
    monkeypatch.setattr(athanor, "transcode", fake_transcode)
    filepaths_by_logical_path = distillery.item_filepaths(
        make_nested_video_item(tmp_path)
    )

    with distillery.transcoded_videos(filepaths_by_logical_path) as preserved:
        logical_paths = list(preserved)
        sources = {path.parent for path in preserved.values() if path.suffix == ".mkv"}

    assert logical_paths == [
        "reel1/film_FFV1.mkv",
        "reel1/film_TRANSCODE.md",
        "reel1/film_access.mp4",
        "reel2/film_FFV1.mkv",
        "reel2/film_TRANSCODE.md",
        "reel2/film_access.mp4",
    ]
    # each master is transcoded in its own working directory
    assert len(sources) == 2


def test_planned_logical_paths_match_what_transcoding_yields(tmp_path, monkeypatch):
    monkeypatch.setattr(distillery, "config", make_video_config(tmp_path))
    monkeypatch.setattr(athanor, "assess", fake_assess)
    monkeypatch.setattr(athanor, "transcode", fake_transcode)
    filepaths_by_logical_path = distillery.item_filepaths(
        make_nested_video_item(tmp_path)
    )
    assessments = distillery.assess_videos(list(filepaths_by_logical_path.values()))

    planned = distillery.planned_logical_paths(filepaths_by_logical_path, assessments)
    with distillery.transcoded_videos(filepaths_by_logical_path) as preserved:
        assert planned == list(preserved)


def test_transcoded_videos_refuses_an_ffv1_name_beside_its_master(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(distillery, "config", make_video_config(tmp_path))
    monkeypatch.setattr(athanor, "assess", fake_assess)
    item = make_nested_video_item(tmp_path)
    (item / "reel2" / "film_FFV1.mkv").write_bytes(b"already here")

    with pytest.raises(RuntimeError, match="reel2/film_FFV1.mkv"):
        with distillery.transcoded_videos(distillery.item_filepaths(item)):
            pytest.fail("the batch should stop before preserving anything")


def test_render_content_tree_draws_directories_and_shortens_long_ones():
    logical_paths = [
        "_metadata-aspace_7.json",
        "Folder1/Movies/1_first_run/a.mp4",
        "Folder1/Movies/2005 2 8 notes.pdf",
        *[f"Folder1/Images/image{n:02d}.tif" for n in range(12)],
    ]

    lines = distillery.render_content_tree(logical_paths)

    assert lines == [
        "content/",
        "├── Folder1/",
        "│   ├── Images/",
        "│   │   ├── image00.tif",
        "│   │   ├── image01.tif",
        "│   │   ├── image02.tif",
        "│   │   ├── image03.tif",
        "│   │   ├── image04.tif",
        "│   │   ├── image05.tif",
        "│   │   ├── image06.tif",
        "│   │   ├── image07.tif",
        "│   │   ├── image08.tif",
        "│   │   ├── image09.tif",
        "│   │   └── … and 2 more files",
        "│   └── Movies/",
        "│       ├── 1_first_run/",
        "│       │   └── a.mp4",
        "│       └── 2005 2 8 notes.pdf",
        "└── _metadata-aspace_7.json",
    ]


def test_render_content_tree_counts_one_hidden_file_in_the_singular():
    logical_paths = [f"image{n:02d}.tif" for n in range(11)]

    lines = distillery.render_content_tree(logical_paths)

    assert lines[-1] == "└── … and 1 more file"


def test_log_content_previews_shows_each_item_as_it_will_be_preserved(
    tmp_path, monkeypatch, caplog
):
    monkeypatch.setattr(distillery, "config", make_video_config(tmp_path))
    monkeypatch.setattr(athanor, "assess", fake_assess)
    make_item(tmp_path)
    source_path = tmp_path / "source"
    (source_path / "aspace_2.tif").write_bytes(b"tif")
    assessments = distillery.assess_videos(sorted(source_path.rglob("*.m*")))

    with caplog.at_level(logging.INFO, logger="distillery"):
        distillery.log_content_previews(source_path, assessments)

    assert [record.getMessage() for record in caplog.records] == [
        "🌳 aspace_1",
        "```text",
        "content/",
        "├── _metadata-aspace_1.json",
        "├── reel_FFV1.mkv",
        "├── reel_Metadata.xml",
        "├── reel_TRANSCODE.md",
        "└── reel_access.mp4",
        "```",
        "🌳 aspace_2.tif",
        "```text",
        "content/",
        "├── _metadata-aspace_2.json",
        "└── aspace_2.tif",
        "```",
    ]
