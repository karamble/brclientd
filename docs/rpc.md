# RPC glossary

brclientd exposes three network surfaces. clientrpc and the status REST
use TLS with the certificate triplet auto-generated at `<datadir>/rpc/`
on first run; the MCP listener is plain HTTP guarded by a bearer token.

| Surface | Default port | Protocol |
| ------- | ------------ | -------- |
| clientrpc | 7676 | JSON-RPC 2.0 over WebSocket at `/ws`, mTLS |
| status REST | 7677 | HTTPS + JSON |
| MCP client | 8891 | streamable HTTP (MCP), bearer token |

This page is a glossary. It names every endpoint and what it does, not the
request and response schemas.

## clientrpc (port 7676)

Bison Relay's stock RPC surface, served by the upstream
[clientrpc](https://github.com/companyzero/bisonrelay/tree/master/clientrpc)
package. Clients must present the client certificate (mTLS); brclientd always
generates the CA, server, and `rpc-client.cert` / `rpc-client.key` pair on
first run.

Registered services:

| Service | Purpose |
| ------- | ------- |
| VersionService | daemon and protocol version information |
| ChatService | private messages, group chat messages, KX, invites, event streams |
| GCService | group chat administration |
| PostsService | posts, comments, subscriptions |
| PaymentsService | Lightning tips |
| ContentService | file sharing and downloads |
| ResourcesService | fetching resources (pages) from peers |

Message and stream definitions live in the upstream repository under
`clientrpc/`.

### Identity bootstrap

Before an identity exists, port 7676 serves a small pre-setup API instead
of clientrpc:

| Endpoint | Purpose |
| -------- | ------- |
| `POST /create-identity` | create the Bison Relay identity (nick, name) |
| `POST /restore-backup` | stage a full-state backup archive to restore instead |

As soon as one of them succeeds, the daemon finishes startup and the
listener swaps to clientrpc.

## Status REST (port 7677)

A companion API for frontends and supervisors. TLS with the same
certificate triplet. Returns JSON; errors use plain HTTP status codes.

### Daemon and node

| Route | Purpose |
| ----- | ------- |
| `/status` | startup stage, gate state, connection state, LN wallet usability |
| `/version` | daemon version |
| `/connection` | server policy and connection state; go online or remain offline |
| `/backup` | download a consistent full-state backup archive |

### Identity and profile

| Route | Purpose |
| ----- | ------- |
| `/public-identity` | the local node's public identity |
| `/avatar` | set the profile avatar |

### Contacts

| Route | Purpose |
| ----- | ------- |
| `/contacts` | address book: identities, aliases, KX timestamps, avatars |
| `/contacts/rename` | set a local alias for a contact |
| `/contacts/block` | block a contact |
| `/contacts/unblock` | unblock a contact |
| `/contacts/blocked` | list blocked contacts |
| `/contacts/ignore` | set or clear the ignored flag on a contact |
| `/contacts/handshake` | start a handshake to verify the ratchet |
| `/contacts/kx-reset` | reset the ratchet with a contact |
| `/contacts/reset-all` | reset the ratchet with all contacts |
| `/contacts/trans-reset` | reset a broken ratchet through a mediator contact |
| `/contacts/suggest-kx` | suggest that one contact key-exchange with another |
| `/contacts/accept-suggestion` | accept a received KX suggestion |
| `/contacts/subscribe-posts` | subscribe to a contact's posts |
| `/contacts/unsubscribe-posts` | unsubscribe from a contact's posts |
| `/contacts/fetch-post` | fetch a specific post from a contact |
| `/contacts/list-content` | ask a contact for their shared file list |
| `/contacts/list-posts` | ask a contact for their post list |
| `/contacts/groups` | list and save local contact groups |
| `/contacts/groups/assign` | assign contacts to a group |
| `/contacts/groups/settings` | per-group settings |

### Key exchange

| Route | Purpose |
| ----- | ------- |
| `/kx/list` | outstanding KX attempts |
| `/kx/mediateids` | list or cancel mediated introduction requests |
| `/kx/searches` | outstanding searches for a post author across the network |

### Invites

| Route | Purpose |
| ----- | ------- |
| `/invites/create` | create an invite to connect with a peer |
| `/invites/accept` | accept an invite blob |
| `/invites/redeem-key` | fetch, decrypt and accept a prepaid invite key |

### Messaging

| Route | Purpose |
| ----- | ------- |
| `/messages/send` | send a private message |
| `/history/pm` | paginated private message history |
| `/history/pm/clear` | clear stored private message history |
| `/unread` | unread peer message counts per contact and group chat |
| `/unread/mark-read` | advance a contact or group chat's last-read timestamp |
| `/msig/history` | replay logged multisig coordination frames for a contact |
| `/files/send` | send a file to a user (multipart upload) |

### Group chats

| Route | Purpose |
| ----- | ------- |
| `/gc`, `/gc/...` | group chat surface: list, create, invite, join, members, messages, admin actions |

### Posts

| Route | Purpose |
| ----- | ------- |
| `/posts/feed` | aggregated feed of subscribed posts |
| `/posts/new` | create a post |
| `/posts/body` | full body of a post |
| `/posts/relay` | relay a post to one user or to all subscribers |
| `/posts/subscribe-all` | subscribe to the posts of all contacts |
| `/posts/heart` | heart or unheart a post |
| `/posts/hearts` | list hearts on a post |
| `/posts/comment` | comment on a post |
| `/posts/comments` | list comments on a post |
| `/posts/receivereceipts` | receive receipts for a post |
| `/posts/comment-receivereceipts` | receive receipts for a comment |
| `/posts/embed-data` | decoded embedded data from a post |

### Content and downloads

| Route | Purpose |
| ----- | ------- |
| `/content/get` | request the download of a peer's shared file |
| `/content/file` | serve the bytes of a downloaded file |
| `/downloads` | list downloads with progress |
| `/downloads/cancel` | cancel a running download |
| `/downloads/delete` | delete a download record |
| `/shared-files` | list files shared by the local node |
| `/shared-files/add` | share a local file |
| `/shared-files/remove` | stop sharing a file |

### Pages

| Route | Purpose |
| ----- | ------- |
| `/pages/fetch` | fetch a page from a peer over the relay |
| `/pages/local` | list locally hosted pages |
| `/pages/local/save` | save a local page |
| `/pages/local/delete` | delete a local page |
| `/pages/local/file` | raw bytes of a local page file |
| `/pages/local/import-embed` | import a received chat image embed into locally hosted pages |

### Docked resource providers

| Route | Purpose |
| ----- | ------- |
| `/resources/requests` | NDJSON stream of inbound resource fetch requests for a docked service |
| `/resources/fulfill` | deliver a docked service's reply to an in-flight resource fetch |

### Store

Endpoints for the optional simplestore (see `[simplestore options]` in the
config file).

| Route | Purpose |
| ----- | ------- |
| `/store/mode` | switch resource hosting between pages and the store |
| `/store/products` | list and save products |
| `/store/products/delete` | delete a product |
| `/store/orders` | list orders |
| `/store/orders/status` | update an order's status |
| `/store/orders/comment` | send a comment on an order to the buyer |
| `/store/templates` | list store templates |
| `/store/templates/save` | save a template |
| `/store/templates/delete` | delete a template |
| `/store/templates/file` | raw bytes of a template file |
| `/store/files/list` | list store media files |
| `/store/files/get` | fetch a store media file |
| `/store/files/upload` | upload a store media file |
| `/store/files/delete` | delete a store media file |

### Payments

| Route | Purpose |
| ----- | ------- |
| `/tip` | send a Lightning tip to a user |
| `/payments/tips` | tip attempt history |
| `/payments/tips/running` | in-flight tip attempts |
| `/payments/invoice` | mint a Lightning invoice for a docked resource service |
| `/payments/invoice/wait` | long-poll until a minted Lightning invoice settles or expires |
| `/payments/invoice/status` | one-shot check whether a Lightning invoice has settled |
| `/rates` | DCR exchange rates (zeros when the exchangeRates setting is off) |

### Stats

| Route | Purpose |
| ----- | ------- |
| `/stats/overview` | node activity summary |
| `/stats/contacts` | per-contact activity |
| `/stats/network` | relay network counters |
| `/stats/posts` | post activity |
| `/stats/payments` | payment totals |
| `/stats/payments/clear` | clear payment statistics |

### Settings

| Route | Purpose |
| ----- | ------- |
| `/settings/behavior` | runtime behavior settings (receipts, compression, auto-handshake, exchange rates; exchange rates apply without a restart) |
| `/filters` | list and save content filters |
| `/filters/delete` | delete a content filter |

### MCP client

| Route | Purpose |
| ----- | ------- |
| `/settings/mcpclient` | MCP client settings: enable, token, mode, caps, allowed bots, allowed IPs, TLS |
| `/mcp/pending` | payments waiting for approval |
| `/mcp/pending/resolve` | approve or deny a pending payment |
| `/mcp/spend` | recorded payments and spend totals |

### Notifications

| Route | Purpose |
| ----- | ------- |
| `/notifications` | list notifications |
| `/notifications/recent` | most recent notifications |
| `/notifications/clear` | clear notifications |
| `/notifications/delete` | delete a notification |

### Realtime sessions

| Route | Purpose |
| ----- | ------- |
| `/rtdt/invites` | list unanswered inbound realtime (RTDT) call invitations |
| `/rtdt/sessions`, `/rtdt/sessions/...` | realtime (RTDT) sessions: list, create, invite, accept, decline, chat, audio |

## MCP client (port 8891)

The BR-MCP client listener is a bridge between AI agents and tool
services offered by Bison Relay bots (see
[brmcp](https://github.com/karamble/brmcp)). The agent-facing side is
standard MCP (Model Context Protocol) over the streamable HTTP
transport, so it is fully compatible with any MCP-capable agent or
client. Connecting takes nothing more than the endpoint URL and the
bearer token; no Bison Relay specifics are required on the agent side.

Each allowed bot gets its own endpoint at `/mcp/<bot-uid>`. The
endpoint mirrors the remote bot's tools as ordinary MCP tools; calls
are relayed over Bison Relay to the bot and the answers come back the
same way. Paid tools settle as Bison Relay tips under the configured
caps, automatically or after explicit approval. The agent never handles
identity, transport, or payments; it just sees tools.

Off by default. Requests must carry the bearer token from the settings,
and `allowed_ips` optionally restricts the source addresses the listener
accepts (single IPs or CIDR ranges; empty means any address) - a request
from anywhere else is answered with the same generic 401 as a bad token.
The settings reply carries `last_denied` (the most recent denied address
and time, cleared by the next successful request) so the dashboard can
offer the observed address for allowing. With `tls` on the listener
serves HTTPS with a self-signed P-521 certificate covering localhost and
the names in `tls_hosts` (`renew_cert` asks for a new one), and the reply
carries `cert`: the public certificate, its SHA-256 fingerprint, expiry
and names, so the dashboard can offer it for download. The listen address comes from
the `[mcp options]` config section (`mcp.mcplisten`, default
`127.0.0.1:8891`) and takes effect on restart; everything else is runtime
configuration via `/settings/mcpclient` on the status REST.
