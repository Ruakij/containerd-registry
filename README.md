# containerd-registry

[![Helm](https://img.shields.io/badge/dynamic/yaml?url=https%3A%2F%2Fruakij.github.io%2Fcontainerd-registry%2Findex.yaml&query=%24.entries%5B%27containerd-registry%27%5D%5B0%5D.version&label=Helm&logo=helm&color=0F1689&prefix=v)](#install)
[![containerd](https://img.shields.io/badge/containerd-CRI-0A7BBB?logo=containerd&logoColor=white)](#requirements)

**A pull-through registry whose storage is the containerd of its node.**

A DaemonSet that serves the OCI distribution API (Docker Registry HTTP API V2)
from the content store and images of the node containerd. An image missing
there is pulled by containerd itself, the way kubelet pulls it, so the only
copy is the one the node keeps anyway. Push, authentication and access control
are planned.

## Contents
- [Why](#why)
- [Features](#features)
- [Requirements](#requirements)
- [Install](#install)
- [Configuration](#configuration)
- [How it works](#how-it-works)
- [Development](#development)

## Why

A registry mirror such as `registry:2` or zot stores every image it serves in
its own storage, so a node running it holds each image twice, and it pulls
past the registry config of the node, Spegel included. Mounting the containerd
socket into CI jobs instead gives them root on the node. Here only the
registry holds the socket, and clients such as dind get registry operations.

## Features

- Pull-through for the upstreams listed in the config; any other answers 404,
  so clients cannot make the node pull from arbitrary registries.
- Manifests and image configs on the node that containerd records as pulled
  only from other registries answer 404 by digest too. Layers, and content
  without that record, such as imported images, are served to a client that
  knows the digest. The record names a registry without its port. The list is
  no access control against someone who can publish on an allowed registry and
  knows the digest.
- Pulls through the CRI image service: mirrors, rewrites, credentials and
  Spegel from the registry config of the node apply, and the images are
  labelled and garbage collected like any image kubelet pulled.
- Concurrent requests for the same image share one pull.
- Serves Docker `--registry-mirror` requests, containerd mirror requests
  (`?ns=<host>`) and plain clients naming the upstream as first path segment
  (`<registry>/ghcr.io/org/app`).
- Blobs support range requests.

## Requirements

- containerd with the CRI plugin, the runtime of kubelet. Tested with
  containerd 2.3 on k3s.
- containerd keeps the layers it unpacks: `discard_unpacked_layers = false`
  in the CRI plugin config, its default. With `true` layers go missing and
  their manifests answer 404. Images pulled before that setting is turned off
  stay incomplete until they are removed from the node and pulled again.
- Pulls fetch the platform of the node. Manifests of other platforms answer
  only once requested by digest, which pulls them; attestation manifests
  answer 404.

## Install

From the Helm repository:

```sh
helm repo add containerd-registry https://ruakij.github.io/containerd-registry
helm repo update
helm install containerd-registry containerd-registry/containerd-registry -n kube-system
```

Or straight from the OCI registry:

```sh
helm install containerd-registry oci://ghcr.io/ruakij/charts/containerd-registry -n kube-system
```

On k3s and RKE2, add `--set containerdSocket=/run/k3s/containerd/containerd.sock`.
The Service has `internalTrafficPolicy: Local`, so a client talks to the
containerd of its own node. For dind:

```sh
dockerd --registry-mirror=http://containerd-registry.kube-system:5000 \
  --insecure-registry=containerd-registry.kube-system:5000
```

To serve HTTPS, name a `kubernetes.io/tls` Secret of the release namespace with
`--set tls.existingSecret=<name>`. The certificate is read at startup, so a
renewed one takes effect with `kubectl rollout restart` of the DaemonSet. Clients
have to trust it and use `https://`.

## Configuration

`config.yml`, JSON or YAML, under `config` in the chart values. `http` follows
the [zot](https://zotregistry.dev/) format, `proxy` the containerd and k3s
registry config:

```yaml
log:
  level: info              # debug, info, warn, error
http:
  address: 0.0.0.0
  port: "5000"
  tls: {cert: ..., key: ...}   # optional
  maxConnections: 64       # connections open at once, see below
proxy:
  default: docker.io       # upstream of requests that name none
  failureTTL: 10s          # how long a failed pull is answered with the same error without asking again; 0 = never
  tagTTL: 60s              # how long a tag is served before pulling it again to follow upstream; 0 = on every request
  registries:              # allowed upstreams
    docker.io: {}
    ghcr.io: {}
storage:
  containerd:
    address: /run/containerd/containerd.sock
```

The chart sets `GOMEMLIMIT` to 70% of `resources.limits.memory`, which the
value `goMemLimit` overrides.

- At most 2 manifests over 256 KiB are sent at once. Blobs and smaller
  manifests are not limited.
- A manifest request over the limit waits up to 5 seconds for a free slot and
  then gets 429, which containerd retries. With 512 requests waiting, further
  ones get 429 at once.
- A client below about 50 KB/s can be cut off. It has 10 seconds to take each
  256 KiB.
- So is one that does not send the body its request announces within 10 seconds.

A manifest or index of more than 4 MiB or 50000 JSON values answers 404,
which bounds the memory needed to read it. An image layer takes about 4 values.

`http.maxConnections` bounds the memory of the connections, 64 by default. 64
fits the 192Mi memory limit of the chart, so raise both together. Further
connections wait to be accepted until one closes, so the probes of the chart
only connect. The kernel answers the TCP liveness probe, which therefore only
detects a process that is gone. A closed connection counts until the client has
taken the response, which it has 30 seconds for. An idle one is closed after 1
second. A containerd pull uses a connection per layer it downloads at once, 3 by
default. The server speaks HTTP/1.1 only and answers request headers over 32 KiB
with 431.

Unknown keys are rejected. Endpoints, mirrors, TLS and credentials of the
upstreams belong in the registry config of the node.

## How it works

1. The upstream of a request is its `?ns=` parameter, else a first path segment
   with a dot, a port or `localhost`, else `proxy.default`. Single-segment
   Docker Hub names get `library/`, as Docker does.
2. A tag is looked up as image `<upstream>/<name>:<tag>` in the `k8s.io`
   namespace, a digest in the content store. Its bytes are served unchanged and
   checked against the digest.
3. A tag is pulled with the CRI `PullImage` before it is looked up, at most
   every `proxy.tagTTL` per tag, so containerd resolves it upstream again with
   the registry config of the node. When that pull fails, or takes over 10
   seconds, the image already on the node is served.
4. A miss is pulled with the CRI `PullImage` too, and looked up again. A ref
   upstream lacked or failed within `proxy.failureTTL`, and the attestation manifests
   listed in served indexes, answer 404 without a pull.
5. Blobs are read from the content store; they arrived with their manifest.

## Development

```sh
git config core.hooksPath .githooks  # gofmt, vet, tests and lint before each commit
make build                           # bin/containerd-registry
CONTAINERD_ADDRESS=/run/containerd/containerd.sock go test -tags containerd ./internal/store  # pulls busybox, on a node
```
