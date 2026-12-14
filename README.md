# Defuse

Object storage is good at storing blobs. A filesystem also needs directories,
permissions, and the ability to change a few bytes in a large file. When a file
is stored as one object, a small edit can mean uploading the whole file again.

Defuse is a filesystem backed by S3-compatible object storage. A broker manages
the namespace, checks permissions, and tells Elastic clients which byte ranges
to read. Elastic transfers encrypted file data directly to and from object
storage.

Defuse stores file data in 32 KiB frames. An edit can reuse unchanged frames
without uploading them again, and files in the same volume can share identical
frames. Changes stay in a private draft until you publish them together.

## Run the broker

Create an S3 bucket and make sure clients can reach its endpoint. Supply these
environment variables through your container host or an environment file.

| Variable | Value |
| --- | --- |
| `DEFUSE_BROKER_LISTEN` | Listener address, such as `0.0.0.0:7200` |
| `DEFUSE_BROKER_URL` | Public WebSocket address, such as `wss://files.example.com` |
| `DEFUSE_S3_URL` | Bucket and volume prefix, such as `s3://my-bucket/defuse` |
| `DEFUSE_ENCRYPTION_PASSWORD` | Stable password for the storage volume |
| `AWS_ENDPOINT_URL` | S3-compatible endpoint URL |
| `AWS_DEFAULT_REGION` | Region expected by the storage provider |
| `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` | S3 credentials for the volume |

The broker image uses [production.toml](config/production.toml). The broker keeps
its metadata database on a persistent volume: mount it at
`/home/nonroot/.local/share/defuse/wal` and make it writable by UID 65532. On first
start with an empty volume, the broker copies an existing metadata database from the
bucket. Start the published image with your environment file and a persistent volume.

```sh
docker run --rm -p 7200:7200 --env-file .env \
  --mount source=defuse-wal,target=/home/nonroot/.local/share/defuse/wal \
  midwesshub/defuse-broker:latest
```

Check `/health` on port 7200 after startup.

## Build

Check out the Defuse engine revision from [engine.ref](engine.ref) in an
`engine/` directory alongside this README. The engine repository requires
access. From the root of this repository, run:

```sh
docker build -t defuse-broker .
```

The Broker image workflow builds and publishes `linux/amd64` on Docker Hub.
It runs when release files change on `main`, or when dispatched manually.
Update `engine.ref` to release a new engine revision. Publishing uses the
Actions secret `DOCKER_HUB_ACCESS_TOKEN`. Set `DOCKER_HUB_USERNAME` as an
Actions secret or variable if the token uses a different account.

The separate [benchmark workflow](bench/railway/README.md) runs four load
generators against a broker you specify.

## Elastic CLI

The [Elastic CLI release workflow](.github/workflows/elastic-cli-release.yml)
builds Linux archives and macOS installer packages for x86-64 and ARM64. Dispatch
it with a full engine commit SHA. Supply a public corresponding-source URL for
that build to upload installers as Actions artifacts. Enable publishing to put
the installers and their checksums on a GitHub Release. For collaborator builds,
create a draft release for the CLI version and dispatch with its `draft_tag`.
The workflow uploads installers directly to that draft.

Download the installer and `SHA256SUMS` from [Releases](https://github.com/Midwess/defuse/releases).
On Linux, extract the matching archive and run its `install.sh`. It installs
under `~/.local` by default and accepts a `PREFIX` override. On macOS, use the
matching unsigned `.pkg`. Linux uses FUSE 3 and macOS uses built-in NFSv3.

[Mounts, stats, and cloud persistence](https://github.com/Midwess/compallm/wiki/Defuse-elastic#native-9p-mounts)
