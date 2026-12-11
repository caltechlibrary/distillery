# 8. Preserve subdirectories within an item

- Status: accepted
- Date: 2026-12-11

## Context and Problem Statement

Digitized material arrives as flat sets of files: one image, a directory of
images, or a vendor’s video deliverable. Born-digital material arrives
however its creator kept it, often as a tree of directories whose names
carry meaning, such as `Experiments/Second run/`. Flattening a tree
like that loses its arrangement, and splitting each subdirectory into its
own archival object means describing material that was never arranged that
way.

Each top-level entry in the source directory is one archival object, found
by its name. The question is what happens to the paths beneath it.

## Decision Outcome

**An item directory’s name identifies the archival object and is left out of
the logical paths. Every file beneath it keeps its path relative to that
directory, subdirectories included.** A file at the top level keeps its own
name.

An item in the source directory:

```text
_DISTILLERY_PRESERVATION/
└── <component_id>/
    └── Folder1/
        ├── Images/
        │   └── image01.tif
        └── Notes/
            └── notes.pdf
```

is preserved as:

```text
<ark>/v0001/content/
├── Folder1/
│   ├── Images/
│   │   └── image01.tif
│   └── Notes/
│       └── notes.pdf
└── _metadata-<component_id>.json
```

For a flat item, a path relative to the item directory is its filename, so
images and video deliverables are preserved exactly as they would be without
subdirectories.

Keeping a born-digital tree under its own top directory, such as the
folder a ZIP unpacks to, leaves the metadata snapshot beside it rather
than among the creator’s files, so nobody mistakes the snapshot for part of
the original material.

### Validation

`preservation validate` shows, for each item, a `tree`-style preview of what
its version’s `content/` will hold, after videos are replaced as ADR 0007
describes. Each directory lists its first ten files and a count of the rest.

It warns, without stopping, about:

- an item directory that holds one directory and nothing else. It is
  preserved as it is, and the warning asks someone to confirm that the
  directory is wanted, rather than a wrapper left over from unpacking.
- empty directories inside an item. OCFL records files, not directories, so
  they aren’t preserved.
- paths that may not copy cleanly to another system: not in Unicode NFC
  form, longer than 200 characters, a name over 255 bytes, characters
  Windows can’t store, or a name ending in a space or period.
- paths in one item that differ only in letter case or Unicode form, which
  overwrite each other on a filesystem that doesn’t tell them apart.

An item directory with no files anywhere beneath it still stops validation.
A file named like the metadata snapshot collides with it only at the top of
the item.

### Video

An uncompressed video in a subdirectory is transcoded as in ADR 0007, and its
MKV and log take its place in the same subdirectory. Each video is
transcoded in its own working directory, so videos with the same name in
different subdirectories don’t collide. A transcoded file whose name is
already taken beside the video stops the batch.

## Considered Options

- **Keep rejecting subdirectories, and flatten born-digital trees before
  preservation.** Rejected: the arrangement is part of the record, and
  flattening loses it.
- **One archival object per subdirectory.** Rejected: it forces description
  to follow the file system rather than the material.
- **Preserve a born-digital tree as its original ZIP.** Rejected for
  material that will be used: every use needs the ZIP unpacked, and a single
  damaged byte can make the rest unreadable.
- **Strip a lone top directory automatically.** Rejected: it is often
  wanted, as above, and a warning with a preview lets a person decide.

## Consequences

cascflow’s `validate_digital_files()` and `execute()` look only one level
down, and Alchemist depends on that, since it publishes flat sets of images.
Distillery doesn’t change them. It counts files and finds empty item
directories with its own walk of each item, and ignores cascflow’s
`nested_directories` and `empty_directories`.

The manifest note on the digital object lists every logical path, so a large
tree makes a long note.

## More Information

- `distillery.py`: `item_filepaths()`, `planned_logical_paths()`,
  `transcoded_videos()`, `log_content_previews()`,
  `warn_about_single_directory_items()`,
  `warn_about_empty_subdirectories()`, and `warn_about_unportable_paths()`.
