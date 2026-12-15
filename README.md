# Restic for HomewrightHQ

A [HomewrightHQ](https://github.com/magnusdunker/homewrighthq) custom integration with two parts:

- **A Restic repository as a backup location.** HomewrightHQ's backups go to a
  [Restic](https://restic.net) repository, on a REST server or S3-compatible storage, and show up
  on Settings → Backup next to the local folder and Google Drive: for backups made by hand, the
  schedule and the backups before a change. Restic encrypts them with the repository password.
- **A Restic server on the HomewrightHQ machine.** Other computers back up to HomewrightHQ with
  `restic`, as to Restic's own `rest-server`.

Install it under Settings → Integrations → From GitHub with
`https://github.com/magnusdunker/homewrighthq-restic`, then add the integration *Restic* and pick
what to set up. It needs HomewrightHQ 0.7.12 or newer, which has backup locations in the plugin
protocol.

## Backing up HomewrightHQ to a repository

Write the repository as in Restic:

| Where | Repository |
|---|---|
| A rest-server, or the server in another HomewrightHQ | `rest:https://user:password@host:8000/name` |
| Amazon S3 | `s3:https://s3.amazonaws.com/bucket/path`, region of the bucket |
| Backblaze B2 (S3 API) | `s3:https://s3.eu-central-003.backblazeb2.com/bucket/path`, region `eu-central-003` |
| Cloudflare R2 | `s3:https://<account>.r2.cloudflarestorage.com/bucket/path`, region `auto` |
| MinIO | `s3:http://minio.local:9000/bucket/path` |

For `s3:` fill in the access key fields. With *Create the repository* on, an empty location gets
a new repository; otherwise the password must open the existing one. `sftp:` and `rclone:` do
not work: they start other programs (`ssh`, `rclone`), which HomewrightHQ's sandbox does not
allow. A local folder works only with `plugin_sandbox = false`.

Each HomewrightHQ backup becomes one snapshot holding the backup file as
`/homewright/<backup_id>.tar`, tagged `homewright`, with the backup's description (its manifest)
in the snapshot. So the backups can be got back without HomewrightHQ:

```sh
restic -r <repository> snapshots --tag homewright
restic -r <repository> restore <snapshot> --target .
```

The file can then be restored in a new HomewrightHQ under Settings → Backup → Upload backup.

When HomewrightHQ deletes a backup (by hand or under its retention), the snapshot is forgotten and
the repository pruned. Keep the repository password somewhere outside HomewrightHQ: without it
the backups cannot be read.

HomewrightHQ's backup files are compressed, so Restic deduplicates little between them. What
Restic adds is the encryption, the storage backends, and that the format is open and read by
other tools.

## A Restic server for other computers

Pick a port (8000 by default), a user name and a password. Then, from another computer:

```sh
export RESTIC_REPOSITORY=rest:http://restic:<password>@homewright.local:8000/laptop
restic init
restic backup ~/Documents
```

Every path is its own repository (`/laptop`, `/desktop`, `/anna/phone` ...), created by
`restic init`. The server speaks version 1 and 2 of `rest-server`'s protocol, and checks that
every uploaded file's content matches its name (its SHA-256), as `rest-server` does.

- **Append-only** stops clients from deleting anything but their locks, so a computer that is taken
  over cannot destroy its own backups. `restic forget` and `prune` then fail from the clients.
- The repositories are kept in the integration's `data/no_backup/rest/` and are not part of
  HomewrightHQ's own backups (they would be as large as everything backed up to them). Back
  up the machine's disk, or copy them elsewhere with `restic copy`.
- The connection is plain HTTP with basic auth. The backups themselves are encrypted by
  Restic, but the password is sent in the clear: use the server on your own network, or put a
  TLS proxy in front.

The device *Restic server on port N* has sensors for the space used, the repositories and the
time of the last snapshot received.

## Building

```sh
cargo build --release          # target/release/plugin
cargo test
python3 scripts/e2e.py target/release/plugin   # needs restic on PATH
```

`scripts/e2e.py` plays HomewrightHQ against the binary and uses the real `restic` as a client of
the server, and the server as the repository behind a backup location. A tag `v*` builds the
binaries for Linux (static musl, x64 and arm64), Windows and macOS and publishes a release with
`homewright.json` and the translations.

It is built on [rustic_core](https://github.com/rustic-rs/rustic_core), which reads and writes
Restic's format without the `restic` program.

## License

MIT or Apache-2.0.
