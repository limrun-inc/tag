# Direct reads

Bulk readers can fetch ranged parts from a second, read-only port, the *direct
read listener*. It exists for deployments where the S3 API port is only
reachable over a slow or encrypted private network, such as a WireGuard mesh,
while the nodes can also reach each other on a faster path.

The S3 API port stays the root of trust. A client learns about the direct
listener only from a response on that port, and falls back to it whenever the
direct listener does not work.

## How it works

1. A client sends a ranged `GET` to the S3 API port with the request header
   `X-Tag-Accept-Direct: 1`. The signature may cover the header or leave it
   out. TAG forwards the header upstream only when the signature covers it.
2. On a cache hit, TAG answers as usual and adds a response header that names
   the direct listener of the node holding the object:

   ```
   X-Tag-Direct: 203.0.113.7:8443;sha256=<base64 SHA-256 of the listener's public key>
   ```

3. The client opens TLS 1.3 connections to that address, accepts the server
   only if its public key matches the pin, and sends the remaining ranged
   requests there. The URL, the `Host` header and the signature are the ones it
   would send to the S3 API port.

In a cluster, the node that answers step 2 asks the node that owns the object
for its endpoint over the authenticated cache gRPC port, so the offer always
names the node that holds the bytes. A read through any other node would first
be copied between nodes over the cluster network.

TAG makes no offer when:

- the client did not send `X-Tag-Accept-Direct`,
- the response is not a ranged read of a cached object,
- the object is block-cached, because its blocks are spread over the cluster,
- the owning node has no direct listener or cannot be asked in 500 ms.

## What the listener serves

| Request                                             | Answer                    |
| --------------------------------------------------- | ------------------------- |
| Signed `GET` or `HEAD` of an object                 | Same as the S3 API port   |
| Unsigned or wrongly signed read                     | Same error as the S3 API port |
| `PUT`, `POST`, `DELETE`                             | `405 Method Not Allowed`  |
| Object subresources (`?acl`, `?uploadId=`, `?tagging`, ...) | `400 Bad Request` |
| Bucket and service routes                           | `404 Not Found`           |
| `/health`, `/metrics`, `/debug/pprof/*`             | Never the operational handler: these paths are either `404` or treated as an object read that needs a signature |

Requests on the listener go through the same signature validation,
authorization and `max_inflight_requests` limit as the S3 API port. The
listener speaks HTTP/1.1 over TLS 1.3 only.

## Keys

TAG generates the listener's key pair in memory at start. Nothing is written to
disk, and there is no certificate authority, certificate file or DNS name to
manage. The key changes on every restart; clients pick up the new pin from
their next request on the S3 API port.

The certificate is self-signed and carries no name. A client must not validate
it against a trust store; it must compare the SHA-256 of the certificate's
`SubjectPublicKeyInfo` with the pin from `X-Tag-Direct`.

## Configuration

| Variable                    | Config key                     | Description |
| --------------------------- | ------------------------------ | ----------- |
| `TAG_DIRECT_PORT`           | `server.direct_port`           | Port the listener binds on `server.bind_ip`. `0` or unset disables it. |
| `TAG_DIRECT_ADVERTISE_ADDR` | `server.direct_advertise_addr` | IP address and port clients connect to, for example `203.0.113.7:8443`. It must be an IP literal. It may differ from the bind address and port when a port mapping sits in front of the node. |

Both settings are required. If either is missing or invalid, or the port cannot
be bound, TAG logs an error, sets `tag_direct_listener_up` to 0 and serves
every request on the S3 API port as before. A direct listener problem never
stops TAG from starting.

Restrict who can reach the port with your firewall. The listener validates
every request, but only clients that already reach the S3 API port can learn
the pin, so there is no reason to expose it more widely than to those clients.

## Writing a client

- Send `X-Tag-Accept-Direct: 1` only on the S3 API port.
- Accept `X-Tag-Direct` only when the address is an IP literal with a port and
  the pin decodes to 32 bytes.
- Require TLS 1.3 and compare the pin before sending a request.
- On any failure of the direct listener (connect, handshake, pin, status or a
  cut body), retry on the S3 API port.

## Metrics

See [metrics.md](metrics.md#direct-read-metrics).
