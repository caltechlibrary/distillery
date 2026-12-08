# Distillery

Distillery is the digital preservation system for Caltech Archives. It takes
digital files described in ArchivesSpace and writes them to preservation
storage as [OCFL](https://ocfl.io/) objects, one per digital object and
identified by its ARK. Each OCFL version carries a snapshot of the archival
object’s ArchivesSpace metadata, and Distillery records the object in
ArchivesSpace with a `file_version` link and a manifest note. Much of how it
works is specific to our decisions and infrastructure; it is not standalone
software. It is published for anyone to look at and adapt for other uses.

## Usage

```bash
uv run distillery.py --help
uv run distillery.py preservation --help
uv run distillery.py backup --help
```

Distillery has two workflows, `preservation` and `backup`, each with its own
commands, such as `distillery.py preservation validate`.

`preservation validate` checks the settings, the OCFL storage root, and the
source files on the mounted volume named by `--context`, and reports what
`preservation execute` would preserve, including which videos will be
transcoded. `preservation execute` replaces each uncompressed video master
with a verified FFV1 copy, mints any missing ARKs, writes a new OCFL version
for each archival object, and updates ArchivesSpace.

`backup` keeps a copy of each delivery on an intake volume as it arrived.
`backup validate` checks the deliveries, `backup execute` makes each one a
[BagIt](https://www.rfc-editor.org/rfc/rfc8493) bag and moves it where it is
uploaded to S3, and `backup finalize`, once Assayer has confirmed the upload,
records the bag in ArchivesSpace as a digital object linked to its accession
and moves it to the top of the volume.

The design decisions behind the preservation storage are recorded in
[docs/decisions/](docs/decisions/).

## Caltech Library packages

Distillery depends on three packages of ours, installed from their GitHub
repositories:

- [arkminter](https://github.com/caltechlibrary/arkminter) mints ARKs and
  writes their redirects to the resolver.
- [athanor](https://github.com/caltechlibrary/athanor) transcodes
  uncompressed video masters to FFV1 and verifies each copy.
- [cascflow](https://github.com/caltechlibrary/cascflow) is the ArchivesSpace
  workflow library shared with Alchemist, including the OCFL writer.

## Configuration

See [CONFIGURATION.md](CONFIGURATION.md) for getting started.

## Development

See [DEVELOPMENT.md](DEVELOPMENT.md) for getting started.

## License

Software produced by the Caltech Library is Copyright © 2026 California
Institute of Technology. This software is freely distributed under a modified
BSD 3-clause license. Please see the [LICENSE](LICENSE) file for more
information.
