# Protected GetAudio — TASK-002.08

The protobuf wire messages are unchanged. `uploader_user_id` is an assertion,
not user authentication. GetAudio requires TLS 1.3, verified client certificate
and exactly one URI SAN matching the upload-time server-side resource grant.
The caller cannot select a storage key or mint/extend a grant.

Ingest registers `(audio_id, owner, workspace, object_key, allowed callers)`
after verified upload/session creation, before publishing the existing event.
Callers are server configuration, never request/NATS fields. No user credential
is stored or forwarded to NATS. No backfill from historical unverified events.

GetAudio compares the entire request tuple and authenticated service principal
to the durable record, checks current anonymous session ownership/retention or
ordinary workspace policy, and only then calls storage. Missing/revoked record
and dependency errors fail closed. A copied event can request only an already
delegated resource for the matching principal; this is resource authorization,
not event authenticity, job authorization or exactly-once processing.

After authorization and successful source open, the server sends response
header `dictai-audio-source: v1`. Clients preserve trailers-only error status.
Chunks contain the matching audio/workspace IDs and at most 64 KiB of content.
The speech adapter validates these fields, buffers one chunk, and closes its
RPC on EOF, error or Close; Close interrupts blocked Recv.

Authorization is rechecked every second during an active stream (each check
has a two-second context deadline). Revocation/dependency failure cancels the
child context and closes the source reader. Independent review found that this
alone does not interrupt an already blocked transport Send. `NewTransportServer`
now owns cancellable sends: handler return triggers grpc-go transport cancellation,
then its `stats.End` lifecycle joins the sender. Missing lifecycle configuration
fails before storage open. No sender outlives RPC finalization. Existing source
readers must honor context cancellation and concurrent Close. Client cancel,
send failure and completion close the storage reader and join its watcher.

The ordinary workspace policy lookup requires an HTTPS endpoint and verified
certificate chain/hostname; insecure TLS settings and all redirects are rejected.
The workspace service supplies optional certificate/key configuration for that
endpoint. HTTP-only workspace configurations fail closed in the audio chain.
This fixes the two findings from the
[previous review](../../docs/ai/reviews/REVIEW-002.08-secure-source-completion.md).
Bytes queued before revocation cannot be retracted; reader/handler/sender cleanup
is verified before the non-reading client resumes receiving those queued bytes.
TASK-002.08 remains `review`; acceptance belongs to the owner.

Database responses also authorize this chain: ingest grants/sessions, issuer
credentials and workspace membership. Those three connections validate the
actual pgx primary and fallback TLS configurations, require verified hostname
and TLS >= 1.2, and reject plaintext/verification bypass. Auth/workspace build
escaped verify-full URLs; ingest validates its configured DSN. Provision roots
through `PGSSLROOTCERT` or the trusted system store. No database server is
reconfigured or migration applied by this implementation.

Ordinary upload canonicalizes workspace UUID before policy/storage/grant/event,
matching PostgreSQL UUID text. Noncanonical input cannot produce an unreadable
resource tuple after the durable grant is loaded.

The three affected service images use a named BuildKit `audio_contracts` context.
Compose supplies `../contracts/audio`; a manual build from repository root uses
`docker build --build-context audio_contracts=./contracts/audio -f services/SERVICE/Dockerfile services/SERVICE`.
This preserves narrow service contexts. Runtime certificates, CA mounts and
real-data migration remain operator prerequisites; image build configuration
does not deploy or provision them.

An authorization grant has resource lifetime, not a new job TTL: it persists
across queue waits/retries and server restarts while the source remains active.
Processing/ready keep the existing seven-day anonymous expiry; confirmed keeps
the existing non-expiring policy. Source deletion first tombstones its grant.
There is no worker mint/reissue endpoint, grant expiry extension or new API.
New upload is required for old unverified audio. Retention durations do not
change. No bucket versioning or source overwrite API is introduced.

Credentials are operator-provided files for this audio channel. `transport.Load`
requires a CA bundle/certificate/private key; server requires and verifies client
certificates, client validates server DNS SAN/chain and rejects insecure options.
Missing files fail startup, without plaintext fallback. Use separate leaf keys
per service, clientAuth/serverAuth EKUs, exact allowed URI SANs. Rotate files and
restart the affected process/connections; CA rotation requires a temporary dual
trust bundle. No CA automation/platform or deployment is included.
