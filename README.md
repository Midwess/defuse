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

The broker image uses [production.toml](config/production.toml). Mount persistent
storage at `/home/nonroot/.local/share/defuse/wal` and make it writable by UID
65532. Start the published image with your environment file and a persistent volume.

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

CI builds for Linux on amd64 and arm64. See [the Railway benchmark](bench/railway/README.md)
to run a load test with Elastic.

The Broker image workflow builds on pushes to `main`. To build from a new
engine revision, update `engine.ref`. To publish both platforms, dispatch the
workflow with `publish` enabled and a repository `DOCKER_HUB_ACCESS_TOKEN`.
