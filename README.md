# efb-qq-image-fallback-middleware

EFB middleware that recovers QQ images which the go-cqhttp slave failed
to download, by fetching them from a hash-addressed fallback server that
you populate from PC's NTQQ image cache, and optionally by uploading
every QQ image the bridge receives to that server.

## What it does

1. The QQ slave fails to download some image and emits a failure-text
   message. The image MD5 comes from the message filename
   (`<md5>.image`, as the slave names QQ images) or, failing that, from the
   image's URL, which the slave passes along unshown in
   `vendor_specific["qq_image_url"]` (older versions: in the text).
2. The middleware tries a synchronous GET against the fallback server
   (`{server_base}/{hash[:2]}/{hash[2:4]}/{hash}`).
3. **Hit**: the failure message is rewritten in place into a real
   `MsgType.Image` before it reaches the master. The user sees the real
   image arrive on time.
4. **Miss**: the failure text is left as it is and (hash, msg-uid,
   chat) is kept in ETM's database.
5. The image is sent later as a reply quoting the failure text, when
   either happens first:
   - the same image (same MD5) arrives fine in any chat; the middleware
     keeps a copy of it and the worker sends it on its next poll;
   - a background retry finds it on the fallback server (default
     schedule: 5 min, 1 h, 6 h, 1 d, 3 d, 7 d), or your uploader calls
     the optional local refresh API.
   Queue rows from older versions point at a grey placeholder image;
   those are still edited in place (`edit=True, edit_media=True`).
   A shop sticker that failed arrives as a text with its name and, in
   `vendor_specific["qq_image_url"]`, its address on `gxh.vip.qq.com`.
   It is retried on the same schedule from that address, never from the
   fallback server, and edited into its message. If QQ answers 404 for its
   `raw300.gif`, the still `300x300.png` is used.
6. After the last scheduled attempt, the entry is dropped.

If uploads are configured, every QQ image that arrives fine is also
copied and queued for upload in a background thread: HEAD on the public
URL first (skip if present), then a WebDAV PUT, creating the two parent
collections with MKCOL when the server answers 409. Images whose content
MD5 does not match the name are not uploaded. Counts of received,
stored, skipped and failed uploads are logged every 15 minutes.

EFB prints only errors unless started with `-v`; this middleware also
prints its own INFO and WARNING lines to stderr (the service journal):
each delivered fill and the upload counts above.

## Dependencies

- A working EFB installation with the QQ slave (`milkice.qq` + the
  go-cqhttp sub-plugin).
- ETM from the [Ovler-Young fork](https://github.com/Ovler-Young/efb-telegram-master) as
  the master: this middleware's tables are in its database, PostgreSQL
  or SQLite.
- Python 3.10+, `httpx`, `PyYAML`, `python-magic`.

## Install

```bash
pip install .
```

Then add to `~/.ehforwarderbot/profiles/<profile>/config.yaml`:

```yaml
middlewares:
  - qqimg.fallback
```

Create `~/.ehforwarderbot/profiles/<profile>/qqimg.fallback/config.yaml`
(see `config.example.yaml`).

Apply the slave patch:

```bash
cd /path/to/efb-qq-plugin-go-cqhttp
patch -p1 < slave_patch/msgdecorator_include_url.patch
pip install -e .
```

Restart EFB.

The slave must name failed images after their MD5 (`filename =
"<md5>.image"`); otherwise only failures whose QQ URL contains the hash
can be recovered.

## Configuration

See `config.example.yaml`. The minimum required setting is
`server_base_url`. Everything else has sensible defaults.

The retry schedule is a plain list of offsets in seconds from the time
the failure was first enqueued. To disable background retries entirely
(only attempt the synchronous fetch on arrival), set it to `[]`.

### Uploading received images

```yaml
upload_webdav_url: "http://nas.example:5244/dav"
upload_base_path: ""          # path under the WebDAV root, if any
upload_user: "qqimg-upload"
upload_password_file: "~/.config/qqimg-upload.env"
```

Files are written to `{upload_webdav_url}/{upload_base_path}/{h[:2]}/{h[2:4]}/{h}`
and must be served at `{server_base_url}/{h[:2]}/{h[2:4]}/{h}`. The
password is never put in `config.yaml`: `upload_password_file` (mode 600)
holds either the bare password or a line `QQIMG_WEBDAV_PASSWORD=...`;
without it the `QQIMG_WEBDAV_PASSWORD` environment variable is used.
Images wait for their upload as files in the middleware's `uploads` folder,
also through a restart. At most 1000 wait; beyond that, new images are not
uploaded (counted as failed). After a failed upload the next one is tried
5 minutes later; an image whose upload still fails a week after it arrived
is dropped and counted as failed.

### Local refresh API

Set `refresh_api_enabled: true` to listen on
`http://127.0.0.1:8765/refresh` by default. After your uploader finishes
uploading images to the fallback server, call either:

```bash
curl "http://127.0.0.1:8765/refresh"
curl -X POST "http://127.0.0.1:8765/refresh"
curl -X POST "http://127.0.0.1:8765/refresh" \
  -H "Content-Type: application/json" \
  -d '{"ids":["0123456789abcdef0123456789abcdef"]}'
```

The endpoint returns immediately with `accepted` or `already_running`.
The refresh itself runs in the background. `GET /refresh` and
`POST /refresh` with an empty body try the next 100 rows of the
pending queue (the same batch size as a scheduled tick; call it
again for more). `POST /refresh` with a JSON `ids` array only tries
pending rows whose hash matches one of the uploaded IDs. In both cases,
rows are grouped by hash so each hash is fetched at most once in that
refresh pass. Scheduled retries still remain as the fallback path.

If `refresh_api_token` is set, pass it as `?token=...`,
`X-Refresh-Token`, or `Authorization: Bearer ...`.

`POST /identifiers` and `POST /past-fills` (below) put rows in the
queue that can send images into real chats, so they are refused with a
403 unless an import token is configured and sent as
`Authorization: Bearer <token>`; `refresh_api_token` does not apply to
them. The token is never put in `config.yaml`: `import_token_file`
(mode 600) holds either the bare token or a line `QQIMG_IMPORT_TOKEN=...`;
without it the `QQIMG_IMPORT_TOKEN` environment variable is used. It is
read once at startup, so restart EFB after changing it.

```bash
(umask 077; openssl rand -hex 32 > ~/.config/qqimg-import.token)
```

```yaml
import_token_file: "~/.config/qqimg-import.token"
```

### Image identifiers

Every QQ image the middleware sees, whether it arrived fine or as a
failure text, is also recorded in the `image_sighting` table of ETM's
database: `md5`, `appid`, `fileid` (the NT file id, never the
rkey), `fileid_time` (the upload time inside the fileid, unix seconds),
`chat_module_id`, `chat_uid`, `msg_uid` and `seen_at`. Legacy images
have no NT file id, so only `md5` and the message are set. The same
sighting is stored once. A write error is logged and the message goes on
unchanged.

The Telegram `file_id` is not kept here; ETM's `msglog` has it. Look up
the row with `slave_origin_uid = 'milkice.qq <chat_uid>'` and
`slave_message_id = <msg_uid>`; its `file_id` column is the copy
Telegram holds. An image that was filled later has its own row with
`slave_message_id = '<msg_uid>.fill'`.

Rows from other sources enter through the running middleware. With the
refresh API enabled:

```bash
curl -X POST "http://127.0.0.1:8765/identifiers" \
  -H "Authorization: Bearer $(cat ~/.config/qqimg-import.token)" \
  -H "Content-Type: application/json" \
  -d '{"rows":[{"md5":"0123456789abcdef0123456789abcdef","appid":"1407","fileid":"EhS...","chat_module_id":"milkice.qq","chat_uid":"group_1","msg_uid":"group_1_100"}]}'
```

Only `md5` is required. `fileid_time` is read from the fileid when
missing; `seen_at` defaults to now. A fileid that is not plain base64url
(for example one with `&rkey=...` attached) is refused with a 400 that
names the row. At most 10000 rows per request; the answer is
`{"ok": true, "received": n, "inserted": m}`, and sending the same rows
again inserts none. The import token is required (see above).

### Past fills

Failures from before the middleware ran can be filled in too. Rows
enter through the running middleware and become ordinary pending rows,
delivered with the same retry schedule:

```bash
curl -X POST "http://127.0.0.1:8765/past-fills" \
  -H "Authorization: Bearer $(cat ~/.config/qqimg-import.token)" \
  -H "Content-Type: application/json" \
  -d '{"rows":[{"md5":"0123456789abcdef0123456789abcdef","chat_module_id":"milkice.qq","chat_uid":"group_1","msg_uid":"group_1_100","kind":"placeholder","author_uid":"12345"}]}'
```

`md5`, `chat_module_id`, `chat_uid`, `msg_uid` and `kind` are required;
`author_uid` is optional. `kind` is `placeholder` (an image message that
is edited in place) or `text` (a failure text that gets the image as a
reply). A message that already has a pending row is skipped, so sending
the same rows again inserts none. At most 10000 rows per request; the
answer is `{"ok": true, "received": n, "inserted": m}`. The import
token is required, as for `/identifiers`.

For a shop sticker that arrived as its name, use kind `placeholder`, put
the sticker's id in `md5` and add `url`, its address on `gxh.vip.qq.com`
(the one that contains the id; any other is refused with a 400).

A row whose `author_uid` is given (the plain QQ number) can also carry
`author_name`. The fill then shows exactly that name as its sender, for
example `Card (Nick)`, even if the sender has left the group or changed
their name since. Without it the fill shows the sender's current name in
the group, or the QQ number if they have left. Leave it out for private
chats and for your own messages.

For imported and live rows alike, an image that is edited into its
message is sent as soon as it is found. The middleware does not limit how
fast these edits go out, because ETM already keeps to Telegram's limits
for each bot and chat.

An image that is sent as a reply waits until its QQ chat has had no QQ
message for `fill_quiet_seconds` (default 180; 0 turns the wait off). A
reply whose chat is busy is pushed back without counting as a failed
attempt. The copy of a later good arrival is kept until such a chat is
quiet, for at most an hour. The activity is tracked in memory, so after a
restart every chat counts as quiet.

## Runtime data

Images still to be uploaded are in the `uploads` folder next to
`config.yaml`, each named after its MD5 (with `.begun` added once its upload
has begun).

Both tables are in ETM's database, so a backup of that has them too:

- `image_pending`: the pending queue. Emptying it drops the in-flight
  retries.
- `image_sighting`: the image identifiers.

The middleware creates them on startup if they are not there. Older
versions kept them in `queue.sqlite` in the middleware's own folder.
That file is no longer read: the rows in it have to be copied to the new
tables, or its pending images are not sent.

## Inspecting the queue

```sql
SELECT hash, msg_uid, attempts, to_timestamp(next_try_at) FROM image_pending ORDER BY next_try_at;
```

In SQLite, write `datetime(next_try_at, 'unixepoch')`.

## Limitations

- **Recovered images are replies**. A text message cannot be turned into
  an image, so the real image is a new message replying to the failure
  text. The master must support replies to slave messages (ETM does).
- **Hash must be extractable**. The slave's `<md5>.image` filename is
  used first; otherwise the hash is taken from the URL of the failed
  image. gchatpic_new, offpic_new, and bare-hex URLs all work. NT-new URLs
  (`multimedia.nt.qq.com.cn`) don't embed the hash, so they can only be
  matched through the filename.
- **NT images can be fetched from QQ itself**. When a good group image
  arrives, the slave passes its source URL along
  (`vendor_specific["qq_image_url"]`) and the middleware keeps its newest
  rkey. For about 50 minutes after that, each retry of a pending failure
  that came with an NT URL of a group image also downloads that file from
  QQ with the fresh rkey, up to 3 URLs per hash. The appid inside the
  `fileid` tells whether it is one (1407), as the label in the URL can be
  wrong; a fileid without a readable appid goes by the label. The image is
  used only if its MD5 equals the row's hash, and is uploaded like any
  good image.
- **Retries have no jitter**. If your server goes down and many messages
  enqueue with the same `first_seen + delay`, they'll all tick at once.
  Fine at this scale (tens of retries per hour peak), but worth noting.

## Troubleshooting

**"loaded but disabled (server_base_url is empty)"**: you haven't
written the config yet. Check the log for the exact path it's looking
at, and create the file there.

**Failure text never gets the image**: check the worker log.
Common causes: (1) server URL wrong or server down, (2) hash not on the
server yet (nobody has uploaded this image), (3) the slave does not put
the MD5 in the failure message's filename.

**Replies never arrive at master**: the worker log will show
`delivered reply ...` on success. If it's showing that but the master
isn't reflecting it, the master's edit plumbing is the issue, not this
middleware's.
