# Distillery Configuration

Distillery reads its configuration from a `settings.ini` file. Copy
[example-settings.ini](example-settings.ini) and fill in the values for your
environment; every setting is described there.

```bash
cp example-settings.ini settings.ini
```

By default `distillery.py` reads `settings.ini` from its own directory. Pass
`--settings /path/to/settings.ini` to use a file elsewhere:

```bash
uv run distillery.py --settings /path/to/settings.ini \
  preservation validate --context <VOLUME>
```

`settings.ini` holds credentials, so keep it out of version control
(`settings*.ini` is ignored).

## Host requirements

The machine that runs Distillery needs:

- the source volumes mounted under `SOURCE_MOUNT_PARENT`; `--context` names
  one of them, and the source files are in its `RELATIVE_SOURCE_DIRECTORY`
- the preservation volume mounted at `PRESERVATION_MOUNT_POINT`, with room
  for the files being preserved; the OCFL storage and staging directories
  must both be on it, so that versions can be moved into place atomically
- network access to the ArchivesSpace API, to the S3 bucket that ARK minting
  writes to, and to github.com for the `arkminter`, `athanor`, and `cascflow`
  dependencies
- for batches that contain video, ffmpeg and ffprobe with the FFV1 and FLAC
  encoders, such as Homebrew’s `ffmpeg-full`, set as `FFMPEG_PATH` and
  `FFPROBE_PATH`; Distillery uses them through
  [Athanor](https://github.com/caltechlibrary/athanor) to replace each
  uncompressed master with a verified FFV1 copy (see
  [ADR 0007](docs/decisions/0007-replace-uncompressed-video-with-verified-ffv1.md)).
  Keep one ffmpeg version for a collection: the stream hashes in each
  `TRANSCODE.md` log are comparable only between the same or compatible
  versions.

`preservation execute` creates the OCFL storage root on first use;
`preservation validate` reports a storage root that exists but does not
conform.

## ArchivesSpace

Each OCFL object’s `file_version` uses the `use_statement` value
`OCFL-Object-Root`. Add it to the ArchivesSpace instance’s `file_version`
use statement enumeration before running `preservation execute`; the
backend rejects records that use a value missing from the enumeration.

## Backups

`distillery.py backup` needs the `RELATIVE_BACKUP_*` directories and
`RELATIVE_BATCH_DIRECTORY` to exist on the volume named by `--context`; it
never creates them, so an unmounted volume fails instead of filling the
runner’s own disk. Its AWS credentials need `s3:ListBucket` on
`BACKUP_BUCKET`, to check that a bag’s name isn’t already used there.

Each backup’s digital object has one `file_version` with the `use_statement`
value `BagIt-Tag-Manifest`. Add it to the `file_version` use statement
enumeration, as for `OCFL-Object-Root`.

## Logging

The `[loggers]`, `[handlers]`, and `[formatters]` sections configure logging.
The example writes `distillery.log` to the current working directory. Each
library Distillery uses logs under its own name (`cascflow`, `arkminter`, and
`athanor`), and needs its own `[logger_*]` section for its messages to reach
`distillery.log`.
