# tdctl

CLI client for [tdesktop](https://github.com/futpib/tdesktop) Unix socket API.

## Usage

```
tdctl [OPTIONS] <COMMAND>
```

### Global options

- `--socket <SOCKET>` — Path to the tdesktop Unix socket (env: `TDCTL_SOCKET`)
- `-a, --account <ACCOUNT>` — Account index
- `--config <PATH>` — Path to the config file (env: `TDCTL_CONFIG`)

If `--socket` is not specified and `TDCTL_SOCKET` is not set, the default path is `$XDG_RUNTIME_DIR/tdesktop.sock` or `/tmp/tdesktop-<uid>/tdesktop.sock`.

### Chats, messages, and stories

Use the same target formats across commands.

- **Chat** — a signed chat ID such as `-1001234567890`, a username such as
  `@example`, or a chat link such as `https://t.me/example`. Keep the sign
  and the `-100` prefix when copying a channel ID. `tdlib:-1001234567890`
  and the quoted form `'#-1001234567890'` also work.
- **Message** — a chat followed by a message ID, or a single public or
  private message link such as `t.me/example/42` or `t.me/c/1234567890/42`.
  A message link also works in the message ID position, including `--from`
  on history and `--reply-to` on sends. If you specify a chat too, it must
  match the link.
- **Story** — use `download` with a story link such as `t.me/example/s/17`
  or with a chat and `story:17`. For a story shared in a message, use the
  message ID or link as usual.

A message link as the first argument sets the history cursor in `get-history`
and the reply target in `send-message`. Supply the target only once. In a
shell, quote links with query parameters and IDs starting with `#`.
TDLib resolves links using the selected account. Invite links are unsupported.

These commands all fetch the same message.

```
tdctl get-message @example 42
tdctl get-message https://t.me/example '#42'
tdctl get-message https://t.me/example/42
```

### Message IDs

`get-message`, `get-history --from`, `download`, `reaction`, and
`send-message --reply-to` accept the same message ID forms.

- `3482`, `'#3482'`, or `mtp:3482` — the compact ID shown in human output.
- `3651141632` or `tdlib:3651141632` — the raw TDLib ID from JSON.

Bare positive numbers divisible by 2^20, or larger than the signed 32-bit MTP
range, are interpreted as TDLib IDs. Other bare numbers are compact MTP IDs.
Human output includes `mtp:` for ambiguous compact IDs such as `mtp:1048576`
and `tdlib:` for local or temporary IDs. IDs are never retried in a different
ID space. Only `get-history --from` accepts `0` (latest).

JSON from `get-message`, `get-history`, and `listen` keeps the original TDLib
`id` and other fields, and adds `tdlib_id` and `mtp_id`. Message reply metadata
also includes `tdlib_message_id` and `mtp_message_id` alongside its original
`message_id`. Compact ID fields are `null` for local/temporary IDs without a
server ID. The `raw` commands continue to output unmodified API responses.

### Commands

#### `get-message`

Fetch one exact message without scanning history or guessing dates.

```
tdctl get-message [OPTIONS] <CHAT> <MESSAGE_ID>
tdctl get-message [OPTIONS] <MESSAGE_LINK>
tdctl get-message @user 3482 --no-mark-read
tdctl get-message @user 4239 --with-reply --json --no-mark-read
```

- `--with-reply` — Include the message being replied to, including cross-chat
  replies, text, and media metadata. Fetches one level; does not download media.
- `--json` — Output the message object with explicit message ID fields. With
  `--with-reply`, `replied_to_message` contains the referenced message or `null`,
  and `reply_error` contains the TDLib error if that message is unavailable.
  A missing reply does not hide the original message; a missing requested
  message makes the command fail.
- `--mark-read` / `--no-mark-read` — Mark returned messages as read, or not.
  Overrides the config (see [Configuration](#configuration)).

Human output displays the message followed by its reply context. Audio labels
include both performer and title; JSON preserves the full media metadata.

#### `get-history`

Browse chat message history.

```
tdctl get-history [OPTIONS] <CHAT_OR_MESSAGE_LINK>
tdctl get-history t.me/example/42 --limit 10 --no-mark-read
```

- `--from <ID_OR_LINK>` — History cursor, accepting a message ID or link (0 = latest).
  Use `get-message` when you need the exact referenced message.
- `--limit <N>` — Maximum matching messages to return (0 = unlimited)
- `--after <DATE>` / `--since <DATE>` — Show messages after this date
- `--before <DATE>` / `--until <DATE>` — Show messages before this date
- `--json` — Output JSON with explicit message ID fields (one message per line)
- `--mark-read` / `--no-mark-read` — Mark the fetched messages as read on the
  server, or not. Overrides the config (see [Configuration](#configuration)).

Date arguments accept natural language (e.g. `"2025-01-01"`, `"last monday"`).
Bounds are inclusive and use the local time zone: a date-only `--after` starts
at midnight, and a date-only `--before` ends at 23:59:59. Both bounds apply even
with `--from`. Only matching messages are returned and their IDs passed to
mark-read requests.
An empty range returns no messages; reversed bounds are rejected.

#### `listen`

Stream new incoming messages in real time (TDLib `updateNewMessage`). The socket
server already broadcasts every TDLib update to all clients; this consumes that
stream and prints messages matching the filters as they arrive — no polling, no
re-fetching. Ideal for a DM monitor.

```
tdctl listen [OPTIONS]
```

- `--chat <CHAT>` — Filter chats by ID, username, or chat link (repeatable)
- `--from <SENDER>` — Filter users or sending channels by ID, username, or chat link (repeatable)
- `--include-outgoing` — Include your own outgoing messages (default: incoming only)
- `--count <N>` — Exit after this many matching messages (0 = unlimited)
- `--timeout <S>` — Exit after this many seconds (0 = run until killed)
- `--json` — Emit one JSON message object per line instead of a compact human line
- `--mark-read` / `--no-mark-read` — Mark each matched (incoming) message as read
  on the server, or not. Overrides the config (see [Configuration](#configuration)).

```
tdctl listen --from 499210827 --json              # watch one sender, JSON out
tdctl listen --chat -100123 --count 1 --timeout 30 # wait for one msg, then exit
tdctl listen --chat https://t.me/example --from @sender --no-mark-read
```

#### `download`

Download photos, videos, documents, audio, animations, voice/video notes,
stickers, and shared stories. You can also download a story directly by link.

```
tdctl download [OPTIONS] <CHAT> <MESSAGE_ID|story:ID>
tdctl download [OPTIONS] <MESSAGE_LINK|STORY_LINK>
```

For a shared story (`messageStory`), use the chat and message ID where you
received it. For a direct story download, use its link or the poster and
story ID. Both forms fetch the video or the largest photo available to the
selected account.
If Telegram cannot return the story, the command exits without writing a file.
Read flags apply only to the message that shared the story. The command
never calls `openStory`.

- `-o, --output <PATH>` — Where to write the file. If `PATH` is an existing
  directory, the media is saved inside it under its original file name.
  Stories use `story_<poster_chat_id>_<story_id>.mp4` or `.jpg`. Use `-`
  to stream the raw bytes to stdout. If omitted, the file is downloaded into
  TDLib's cache and its path is printed.
- `--mark-read` / `--no-mark-read` — Mark the message as read on the server, or
  not. Overrides the config (see [Configuration](#configuration)).

The command blocks until TDLib reports the download complete. Interrupted
transfers are resumed a bounded number of times, and incomplete files are never
copied to the requested output. The resulting file path is printed to stdout;
progress and status are written to stderr.

```
tdctl download @user 185 -o ./photo.jpg
tdctl download @user 185 -o ~/Downloads/   # keep the original file name
tdctl download @user 185 -o - > image.jpg  # stream bytes to a file
tdctl download @user 185                    # just print the cache path
tdctl download @user 186 --no-mark-read -o ./story.mp4
tdctl download https://t.me/example/42 -o ~/Downloads/
tdctl download https://t.me/example/s/17 -o ~/Downloads/
tdctl download @example story:17 -o ~/Downloads/
```

#### `send-message`

Send a message to a chat.

```
tdctl send-message [OPTIONS] <CHAT_OR_MESSAGE_LINK> [TEXT]
```

- `--photo <PATH>` — Photo file to attach (can be repeated)
- `--video <PATH>` — Video file to attach (can be repeated)
- `--document <PATH>` — Document file to attach (can be repeated)
- `--audio <PATH>` — Audio file to attach (can be repeated)
- `--file <PATH>` — Generic file, sent as document (can be repeated)
- `--reply-to <ID_OR_LINK>` — Reply to a message by ID or link in the destination chat

If no text argument is given and no files are specified, text is read from stdin. Multiple files are sent as an album; text becomes the caption on the first item.

Prints the sent message IDs in reusable CLI form on success.

```
tdctl send-message @user "Hello"
tdctl send-message https://t.me/example/42 "Reply to this message"
echo "Hello" | tdctl send-message @user
tdctl send-message @user "Caption" --photo ./img.jpg
tdctl send-message @user --photo a.jpg --photo b.jpg --video c.mp4
tdctl send-message @user --document ./report.pdf
tdctl send-message @user "Reply" --reply-to 42
```

#### `reaction`

Add or remove a reaction on a message.

```
tdctl reaction add [OPTIONS] <CHAT> <MESSAGE_ID> [EMOJI]
tdctl reaction remove [OPTIONS] <CHAT> <MESSAGE_ID> [EMOJI]
tdctl reaction add [OPTIONS] <MESSAGE_LINK> [EMOJI]
tdctl reaction remove [OPTIONS] <MESSAGE_LINK> [EMOJI]
```

- `--custom-emoji-id <ID>` — Use a custom emoji reaction instead of `[EMOJI]`
- `--big` — Play the big reaction animation when adding a reaction
- `--no-update-recent` — Do not add the reaction to the recent-reactions list
  when adding a reaction

```
tdctl reaction add @user 185 '👍'
tdctl reaction add https://t.me/example/42 '👍'
tdctl reaction add @user 185 --custom-emoji-id 5368324170671202286
tdctl reaction remove @user 185 '👍'
```

#### `search-chats`

Search by name using server-side and public search results. A signed chat ID,
`@username`, or chat link selects one exact chat. Each result starts with its
reusable signed chat ID.

```
tdctl search-chats [OPTIONS] <QUERY>
```

- `--limit <N>` — Maximum results to show (default: 20)

```
tdctl search-chats "linux"
tdctl search-chats "durov" --limit 5
tdctl search-chats t.me/example
tdctl search-chats -1001234567890
```

#### `list-accounts`

List available accounts.

```
tdctl list-accounts
```

#### `export`

Export data from tdesktop.

```
tdctl export [OPTIONS] <PATH>
```

- `--format <FORMAT>` — Export format: `json`, `html`, or `html_and_json` (default: `json`)
- `--type <TYPES>` — Data types to export (comma-separated, defaults to all)
- `--media-type <TYPES>` — Media types to download (comma-separated)
- `--media-size-limit <BYTES>` — Media size limit in bytes
- `--from-date <TIMESTAMP>` — Export messages after this Unix timestamp
- `--till-date <TIMESTAMP>` — Export messages before this Unix timestamp

#### `raw`, `tdlib raw`, `tdesktop raw`, `mtp raw`

Send raw JSON to the socket, optionally wrapped in a TDLib, tdesktop, or MTP envelope. Reads from stdin if no argument is given.

```
tdctl raw '{"@type": "..."}'
tdctl tdlib raw '{"@type": "getMe"}'
tdctl mtp raw '{"@type": "..."}'
```

## Configuration

tdctl reads an optional TOML config file. An explicit `--config <PATH>` (or the
`TDCTL_CONFIG` env var) is used directly; otherwise tdctl follows the XDG Base
Directory Specification, searching `$XDG_CONFIG_HOME/tdctl/config.toml` (default
`~/.config/tdctl/config.toml`) and then each `$XDG_CONFIG_DIRS` entry (default
`/etc/xdg/tdctl/config.toml`), using the first that exists. A missing file is
fine; a malformed one warns and falls back to defaults.

### Marking messages as read

The commands that read message content — `get-message`, `get-history`, `listen`, and
`download` — can mark those messages as read on the server (TDLib
`viewMessages` with `force_read`). Whether they do is resolved by precedence,
highest first:

1. The `--mark-read` / `--no-mark-read` CLI flag
2. The per-command `mark_read` config key
3. The global `mark_read` config key
4. The built-in default, which is **on** (mark read)

```toml
# ~/.config/tdctl/config.toml

# Global default for all read-marking commands (built-in default: true).
mark_read = true

# Optional per-command overrides of the global default.
[get-history]
mark_read = false

[get-message]
mark_read = false

[listen]
mark_read = true

[download]
mark_read = false
```
