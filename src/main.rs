#![feature(async_iterator, gen_blocks)]

mod ids;

use ids::{MtpMessageId, MtpPeerId, TdlibDialogId, TdlibMessageId};
use std::async_iter::AsyncIterator;
use std::collections::HashMap;
use std::io::{IsTerminal, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use chrono::{Local, NaiveTime, TimeZone};
use clap::{Parser, Subcommand};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, BufWriter};
use tokio::net::UnixStream;

static EXTRA_COUNTER: AtomicU64 = AtomicU64::new(1);

#[derive(Parser)]
#[command(about = "CLI client for tdesktop Unix socket API")]
struct Cli {
    /// Path to the tdesktop Unix socket
    #[arg(long, global = true, env = "TDCTL_SOCKET")]
    socket: Option<PathBuf>,

    /// Account index
    #[arg(short, long, global = true)]
    account: Option<u32>,

    /// Path to the config file (default: $XDG_CONFIG_HOME/tdctl/config.toml)
    #[arg(long, global = true, env = "TDCTL_CONFIG")]
    config: Option<PathBuf>,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Send raw JSON to the socket
    Raw {
        /// JSON to send (reads from stdin if omitted)
        json: Option<String>,
    },

    /// TDLib commands
    Tdlib {
        #[command(subcommand)]
        command: TdlibCommand,
    },

    /// Tdesktop commands
    Tdesktop {
        #[command(subcommand)]
        command: TdesktopCommand,
    },

    /// MTP (raw Telegram API) commands
    Mtp {
        #[command(subcommand)]
        command: MtpCommand,
    },

    /// Fetch an exact message, optionally including the message it replies to
    GetMessage {
        /// Chat ID or @username
        #[arg(allow_hyphen_values = true)]
        chat: String,

        /// Compact or raw message ID; use mtp:<id> or tdlib:<id> to be explicit
        message_id: TdlibMessageId,

        /// Include the replied-to message and its media metadata (one level)
        #[arg(long)]
        with_reply: bool,

        /// Output JSON with explicit mtp_id and tdlib_id fields
        #[arg(long)]
        json: bool,

        /// Mark returned messages as read (overrides config)
        #[arg(long = "mark-read", overrides_with = "no_mark_read")]
        mark_read: bool,

        /// Do not mark returned messages as read (overrides config)
        #[arg(long = "no-mark-read", overrides_with = "mark_read")]
        no_mark_read: bool,
    },

    /// Browse chat message history
    GetHistory {
        /// Chat ID or @username
        #[arg(allow_hyphen_values = true)]
        chat: String,

        /// Start from a compact or raw message ID (0 = latest); mtp:/tdlib: accepted
        #[arg(long, default_value = "0", value_parser = parse_history_from)]
        from: TdlibMessageId,

        /// Maximum messages to fetch (0 = unlimited)
        #[arg(long, default_value_t = 0)]
        limit: u64,

        /// Show messages after this date (e.g. "2025-01-01", "last monday")
        #[arg(long, alias = "since")]
        after: Option<String>,

        /// Show messages before this date (e.g. "2025-01-01", "last monday")
        #[arg(long, alias = "until")]
        before: Option<String>,

        /// Output JSON with explicit mtp_id and tdlib_id fields (one message per line)
        #[arg(long)]
        json: bool,

        /// Mark fetched messages as read on the server (overrides config)
        #[arg(long = "mark-read", overrides_with = "no_mark_read")]
        mark_read: bool,

        /// Do not mark fetched messages as read (overrides config)
        #[arg(long = "no-mark-read", overrides_with = "mark_read")]
        no_mark_read: bool,
    },

    /// Send a message to a chat
    SendMessage {
        /// Chat ID or @username
        #[arg(allow_hyphen_values = true)]
        chat: String,

        /// Message text (reads from stdin if omitted and no files given)
        text: Option<String>,

        /// Photo file to attach (can be repeated)
        #[arg(long = "photo", value_name = "PATH")]
        photos: Vec<PathBuf>,

        /// Video file to attach (can be repeated)
        #[arg(long = "video", value_name = "PATH")]
        videos: Vec<PathBuf>,

        /// Document file to attach (can be repeated)
        #[arg(long = "document", value_name = "PATH")]
        documents: Vec<PathBuf>,

        /// Audio file to attach (can be repeated)
        #[arg(long = "audio", value_name = "PATH")]
        audios: Vec<PathBuf>,

        /// Generic file to attach, sent as document (can be repeated)
        #[arg(long = "file", value_name = "PATH")]
        files: Vec<PathBuf>,

        /// Compact or raw message ID to reply to; mtp:/tdlib: accepted
        #[arg(long)]
        reply_to: Option<TdlibMessageId>,

        /// Return as soon as the message is queued, without waiting for the
        /// server to confirm it actually sent. Restores the old fire-and-return
        /// behaviour (a queued send that the server later rejects -- e.g.
        /// "caption too long" -- will not be reported).
        #[arg(long = "no-wait")]
        no_wait: bool,

        /// How long to wait (seconds) for send confirmation before giving up and
        /// reporting the message as still pending (exit 0). Generous by default
        /// so large uploads aren't reported as failed.
        #[arg(long = "send-timeout", value_name = "SECS", default_value_t = 120)]
        send_timeout: u64,
    },

    /// Add or remove a reaction on a message
    Reaction {
        #[command(subcommand)]
        command: ReactionCommand,
    },

    /// Search for chats by name or username
    SearchChats {
        /// Search query
        query: String,

        /// Maximum results to show (default 20)
        #[arg(long, default_value_t = 20)]
        limit: u32,
    },

    /// List available accounts
    ListAccounts,

    /// Export data from tdesktop
    Export {
        /// Output directory for exported data
        path: PathBuf,

        /// Export format: json, html, or html_and_json
        #[arg(long, default_value = "json")]
        format: String,

        /// Data types to export (defaults to all)
        #[arg(long = "type", value_delimiter = ',')]
        types: Vec<String>,

        /// Media types to download
        #[arg(long = "media-type", value_delimiter = ',')]
        media_types: Vec<String>,

        /// Media size limit in bytes
        #[arg(long)]
        media_size_limit: Option<u64>,

        /// Export messages after this Unix timestamp
        #[arg(long)]
        from_date: Option<i64>,

        /// Export messages before this Unix timestamp
        #[arg(long)]
        till_date: Option<i64>,
    },

    /// Download media from a message (including a shared story) or a story link
    Download(DownloadArgs),

    /// Stream new incoming messages in real time (TDLib updateNewMessage).
    /// The socket server already broadcasts every TDLib update to all clients;
    /// this consumes that stream and prints messages matching the filters as
    /// they arrive -- no polling, no re-fetching. Ideal for a DM monitor.
    Listen {
        /// Only show messages in these chat IDs (repeatable; default: all chats)
        #[arg(long = "chat", value_name = "ID", allow_hyphen_values = true)]
        chats: Vec<i64>,

        /// Only show messages from these sender user IDs (repeatable; default: all)
        #[arg(long = "from", value_name = "ID")]
        from: Vec<i64>,

        /// Include your own outgoing messages (default: incoming only)
        #[arg(long)]
        include_outgoing: bool,

        /// Exit after this many matching messages (0 = unlimited)
        #[arg(long, default_value_t = 0)]
        count: u64,

        /// Exit after this many seconds (0 = run until killed)
        #[arg(long, default_value_t = 0)]
        timeout: u64,

        /// Emit one JSON message object per line instead of a compact human line
        #[arg(long)]
        json: bool,

        /// Mark each matched message as read on the server (overrides config)
        #[arg(long = "mark-read", overrides_with = "no_mark_read")]
        mark_read: bool,

        /// Do not mark matched messages as read (overrides config)
        #[arg(long = "no-mark-read", overrides_with = "mark_read")]
        no_mark_read: bool,
    },
}

#[derive(clap::Args)]
#[command(
    override_usage = "tdctl download [OPTIONS] <CHAT> <MESSAGE_ID>\n       tdctl download [OPTIONS] <STORY_LINK>"
)]
struct DownloadArgs {
    /// Chat ID or @username, or a t.me/<username>/s/<id> story link on its own
    #[arg(allow_hyphen_values = true)]
    chat_or_link: String,

    /// Compact or raw message ID (mtp:<id> or tdlib:<id> accepted). Omit for a story link
    message_id: Option<TdlibMessageId>,

    /// Output path: a file, a directory, or "-" for stdout.
    /// Defaults to printing the downloaded file's cache path.
    #[arg(short, long)]
    output: Option<PathBuf>,

    /// Mark the message as read on the server (overrides config)
    #[arg(long = "mark-read", overrides_with = "no_mark_read")]
    mark_read: bool,

    /// Do not mark the message as read (overrides config)
    #[arg(long = "no-mark-read", overrides_with = "mark_read")]
    no_mark_read: bool,
}

#[derive(Subcommand)]
enum TdlibCommand {
    /// Send raw JSON wrapped in a tdlib envelope
    Raw {
        /// JSON to send as payload (reads from stdin if omitted)
        json: Option<String>,
    },
}

#[derive(Subcommand)]
enum TdesktopCommand {
    /// Send raw JSON wrapped in a tdesktop envelope
    Raw {
        /// JSON to send as payload (reads from stdin if omitted)
        json: Option<String>,
    },
}

#[derive(Subcommand)]
enum MtpCommand {
    /// Send raw JSON wrapped in an mtp envelope
    Raw {
        /// JSON to send as payload (reads from stdin if omitted)
        json: Option<String>,
    },
}

#[derive(Subcommand)]
enum ReactionCommand {
    /// Add a reaction to a message
    Add {
        /// Chat ID or @username
        #[arg(allow_hyphen_values = true)]
        chat: String,

        /// Compact or raw message ID; use mtp:<id> or tdlib:<id> to be explicit
        message_id: TdlibMessageId,

        /// Emoji reaction to add
        #[arg(
            value_name = "EMOJI",
            required_unless_present = "custom_emoji_id",
            conflicts_with = "custom_emoji_id"
        )]
        emoji: Option<String>,

        /// Custom emoji identifier to use as the reaction
        #[arg(
            long,
            value_name = "ID",
            value_parser = clap::value_parser!(i64).range(1..)
        )]
        custom_emoji_id: Option<i64>,

        /// Play the big reaction animation
        #[arg(long)]
        big: bool,

        /// Do not add the reaction to the recent-reactions list
        #[arg(long)]
        no_update_recent: bool,
    },

    /// Remove a reaction from a message
    Remove {
        /// Chat ID or @username
        #[arg(allow_hyphen_values = true)]
        chat: String,

        /// Compact or raw message ID; use mtp:<id> or tdlib:<id> to be explicit
        message_id: TdlibMessageId,

        /// Emoji reaction to remove
        #[arg(
            value_name = "EMOJI",
            required_unless_present = "custom_emoji_id",
            conflicts_with = "custom_emoji_id"
        )]
        emoji: Option<String>,

        /// Custom emoji identifier to use as the reaction
        #[arg(
            long,
            value_name = "ID",
            value_parser = clap::value_parser!(i64).range(1..)
        )]
        custom_emoji_id: Option<i64>,
    },
}

fn default_socket_path() -> PathBuf {
    if let Ok(dir) = std::env::var("XDG_RUNTIME_DIR") {
        return PathBuf::from(dir).join("tdesktop.sock");
    }

    let uid = unsafe { libc::getuid() };
    PathBuf::from(format!("/tmp/tdesktop-{uid}/tdesktop.sock"))
}

/// tdctl config, loaded from TOML. Every field is optional; a missing config
/// file (or a missing key) just falls back to the next level of precedence.
#[derive(Debug, Default, serde::Deserialize)]
#[serde(default)]
struct Config {
    /// Global default for marking messages as read when a command reads them.
    mark_read: Option<bool>,
    #[serde(rename = "get-history")]
    get_history: CommandConfig,
    #[serde(rename = "get-message")]
    get_message: CommandConfig,
    listen: CommandConfig,
    download: CommandConfig,
}

#[derive(Debug, Default, serde::Deserialize)]
#[serde(default)]
struct CommandConfig {
    /// Per-command override of the global `mark_read` default.
    mark_read: Option<bool>,
}

/// Load config from the first existing XDG config file. The `xdg` crate does
/// the spec-compliant search of `$XDG_CONFIG_HOME` (default `$HOME/.config`)
/// then `$XDG_CONFIG_DIRS` (default `/etc/xdg`), handling unset/empty/relative
/// env values. An explicit path (`--config` / `TDCTL_CONFIG`) short-circuits
/// the search. A missing file yields defaults; a file that exists but fails to
/// parse warns on stderr and falls back to defaults.
fn load_config(explicit: Option<&std::path::Path>) -> Config {
    let path = match explicit {
        Some(p) => Some(p.to_path_buf()),
        None => xdg::BaseDirectories::with_prefix("tdctl").find_config_file("config.toml"),
    };
    let Some(path) = path else {
        return Config::default();
    };
    let Ok(text) = std::fs::read_to_string(&path) else {
        return Config::default();
    };
    match toml::from_str(&text) {
        Ok(cfg) => cfg,
        Err(e) => {
            eprintln!("Warning: failed to parse {}: {e}", path.display());
            Config::default()
        }
    }
}

/// Resolve whether to mark read, by precedence: CLI flag, then per-command
/// config, then global config, then the built-in default (mark read).
fn resolve_mark_read(cli: Option<bool>, per_cmd: Option<bool>, global: Option<bool>) -> bool {
    cli.or(per_cmd).or(global).unwrap_or(true)
}

/// Turn the `--mark-read` / `--no-mark-read` flag pair (mutually exclusive via
/// clap `overrides_with`) into an `Option<bool>`: `None` = defer to config.
fn flag_tristate(mark_read: bool, no_mark_read: bool) -> Option<bool> {
    if mark_read {
        Some(true)
    } else if no_mark_read {
        Some(false)
    } else {
        None
    }
}

fn parse_json(text: &str) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
    let value: serde_json::Value = serde_json::from_str(text.trim())?;
    Ok(value)
}

fn is_error_payload(payload: &serde_json::Value) -> bool {
    payload.get("@type").and_then(|v| v.as_str()) == Some("error")
}

fn parse_flood_wait(payload: &serde_json::Value) -> Option<u64> {
    if !is_error_payload(payload) {
        return None;
    }
    let message = payload.get("message").and_then(|v| v.as_str())?;
    let seconds = message.strip_prefix("FLOOD_WAIT_")?;
    seconds.parse().ok()
}

async fn send_and_receive(
    reader: &mut BufReader<tokio::net::unix::OwnedReadHalf>,
    writer: &mut BufWriter<tokio::net::unix::OwnedWriteHalf>,
    message: &serde_json::Value,
    envelope: &Envelope,
    expected_extra: Option<&str>,
) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
    let line = serde_json::to_string(message)?;
    writer.write_all(line.as_bytes()).await?;
    writer.write_all(b"\n").await?;
    writer.flush().await?;

    match envelope {
        Envelope::None => {
            let mut response = String::new();
            reader.read_line(&mut response).await?;
            let payload: serde_json::Value = serde_json::from_str(response.trim())?;
            Ok(payload)
        }
        Envelope::Tdesktop | Envelope::Mtp => {
            let expected_type = match envelope {
                Envelope::Tdesktop => "tdesktop",
                Envelope::Mtp => "mtp",
                _ => unreachable!(),
            };
            loop {
                let mut response = String::new();
                let n = reader.read_line(&mut response).await?;
                if n == 0 {
                    return Err("unexpected EOF while waiting for response".into());
                }
                let parsed: serde_json::Value = serde_json::from_str(response.trim())?;
                if parsed.get("type").and_then(|v| v.as_str()) != Some(expected_type) {
                    continue;
                }
                break Ok(parsed["payload"].clone());
            }
        }
        Envelope::Tdlib => loop {
            let mut response = String::new();
            let n = reader.read_line(&mut response).await?;
            if n == 0 {
                return Err("unexpected EOF while waiting for response".into());
            }
            let parsed: serde_json::Value = serde_json::from_str(response.trim())?;
            let mut payload = parsed["payload"].clone();
            if let Some(extra) = expected_extra {
                let matches = payload
                    .get("@extra")
                    .and_then(|v| v.get("tdctl"))
                    .and_then(|v| v.as_str())
                    == Some(extra);
                if matches {
                    strip_extra(&mut payload);
                    break Ok(payload);
                }
            } else {
                strip_extra(&mut payload);
                break Ok(payload);
            }
        },
    }
}

enum Envelope {
    None,
    Tdlib,
    Tdesktop,
    Mtp,
}

fn inject_extra(envelope: &Envelope, payload: &mut serde_json::Value) -> Option<String> {
    if !matches!(envelope, Envelope::Tdlib) {
        return None;
    }
    let tdctl_id = format!("tdctl-{}", EXTRA_COUNTER.fetch_add(1, Ordering::Relaxed));
    let mut extra_obj = serde_json::json!({ "tdctl": tdctl_id });
    if let Some(user_extra) = payload.get("@extra") {
        extra_obj["user"] = user_extra.clone();
    }
    payload["@extra"] = extra_obj;
    Some(tdctl_id)
}

fn strip_extra(payload: &mut serde_json::Value) {
    let Some(extra) = payload.get("@extra") else {
        return;
    };
    if let Some(user_extra) = extra.get("user") {
        payload["@extra"] = user_extra.clone();
    } else {
        payload.as_object_mut().unwrap().remove("@extra");
    }
}

fn wrap(
    envelope: &Envelope,
    account: Option<u32>,
    payload: serde_json::Value,
) -> serde_json::Value {
    match envelope {
        Envelope::None => payload,
        Envelope::Tdlib | Envelope::Tdesktop | Envelope::Mtp => {
            let type_str = match envelope {
                Envelope::Tdlib => "tdlib",
                Envelope::Tdesktop => "tdesktop",
                Envelope::Mtp => "mtp",
                _ => unreachable!(),
            };
            let mut msg = serde_json::json!({ "type": type_str, "payload": payload });
            if let Some(account) = account {
                msg["account"] = serde_json::json!(account);
            }
            msg
        }
    }
}

async fn send_tdlib_request(
    reader: &mut BufReader<tokio::net::unix::OwnedReadHalf>,
    writer: &mut BufWriter<tokio::net::unix::OwnedWriteHalf>,
    account: Option<u32>,
    mut payload: serde_json::Value,
) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
    let extra = inject_extra(&Envelope::Tdlib, &mut payload);
    let expected_extra = extra.as_deref().unwrap();
    let message = wrap(&Envelope::Tdlib, account, payload);

    let line = serde_json::to_string(&message)?;
    writer.write_all(line.as_bytes()).await?;
    writer.write_all(b"\n").await?;
    writer.flush().await?;

    loop {
        let mut response = String::new();
        let n = reader.read_line(&mut response).await?;
        if n == 0 {
            return Err("unexpected EOF while waiting for response".into());
        }
        let parsed: serde_json::Value = serde_json::from_str(response.trim())?;
        let mut payload = parsed["payload"].clone();
        let matches = payload
            .get("@extra")
            .and_then(|v| v.get("tdctl"))
            .and_then(|v| v.as_str())
            == Some(expected_extra);
        if matches {
            strip_extra(&mut payload);
            return Ok(payload);
        }
    }
}

async fn send_tdlib_request_with_retry(
    reader: &mut BufReader<tokio::net::unix::OwnedReadHalf>,
    writer: &mut BufWriter<tokio::net::unix::OwnedWriteHalf>,
    account: Option<u32>,
    payload: serde_json::Value,
) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
    loop {
        let response = send_tdlib_request(reader, writer, account, payload.clone()).await?;
        if let Some(seconds) = parse_flood_wait(&response) {
            eprintln!("Rate limited, waiting {seconds}s...");
            tokio::time::sleep(std::time::Duration::from_secs(seconds)).await;
            continue;
        }
        return Ok(response);
    }
}

/// Write a TDLib request to the socket without awaiting its response. Used by
/// the `listen` stream, where reading a correlated reply would consume (and
/// drop) the very update events the listener is there to deliver. The eventual
/// `ok` reply just flows back as another stream line and is ignored.
async fn send_tdlib_fire_and_forget(
    writer: &mut BufWriter<tokio::net::unix::OwnedWriteHalf>,
    account: Option<u32>,
    payload: serde_json::Value,
) -> Result<(), Box<dyn std::error::Error>> {
    let message = wrap(&Envelope::Tdlib, account, payload);
    let line = serde_json::to_string(&message)?;
    writer.write_all(line.as_bytes()).await?;
    writer.write_all(b"\n").await?;
    writer.flush().await?;
    Ok(())
}

/// The terminal fate of a queued outgoing message.
enum SendOutcome {
    /// The server confirmed the send and assigned a permanent id.
    Succeeded { final_id: MtpMessageId },
    /// The server rejected the send (e.g. "Message caption is too long").
    Failed { error: String },
    /// No confirmation arrived before the timeout -- likely still uploading.
    Pending { temp_id: MtpMessageId },
}

/// After a `sendMessage`/`sendMessageAlbum` request returns its (pending)
/// message(s), watch the broadcast stream for the matching
/// `updateMessageSendSucceeded` / `updateMessageSendFailed` updates so callers
/// learn whether the message *actually* sent. TDLib emits these after the
/// initial response, so they are not swallowed by the request correlator.
/// `temp_ids` are the TDLib ids from the initial response, in order; one
/// outcome is returned per id (unresolved ones come back as `Pending`).
async fn await_send_outcomes(
    reader: &mut BufReader<tokio::net::unix::OwnedReadHalf>,
    account: Option<u32>,
    temp_ids: &[i64],
    timeout: std::time::Duration,
) -> Result<Vec<SendOutcome>, Box<dyn std::error::Error>> {
    let deadline = tokio::time::Instant::now() + timeout;
    let mut resolved: Vec<Option<SendOutcome>> = (0..temp_ids.len()).map(|_| None).collect();
    let mut remaining = temp_ids.len();
    let mut line = String::new();

    while remaining > 0 {
        line.clear();
        let n = match tokio::time::timeout_at(deadline, reader.read_line(&mut line)).await {
            Ok(r) => r?,
            Err(_) => break, // timeout -> leave the rest Pending
        };
        if n == 0 {
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let parsed: serde_json::Value = match serde_json::from_str(trimmed) {
            Ok(v) => v,
            Err(_) => continue,
        };
        if parsed.get("type").and_then(|v| v.as_str()) != Some("tdlib") {
            continue;
        }
        if let Some(want) = account
            && parsed.get("account").and_then(|v| v.as_u64()) != Some(want as u64)
        {
            continue;
        }
        let payload = &parsed["payload"];
        let ptype = payload.get("@type").and_then(|v| v.as_str()).unwrap_or("");
        let old_id = payload
            .get("old_message_id")
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        let Some(idx) = temp_ids.iter().position(|&t| t == old_id) else {
            continue;
        };
        if resolved[idx].is_some() {
            continue;
        }
        match ptype {
            "updateMessageSendSucceeded" => {
                let new_id = payload
                    .get("message")
                    .and_then(|m| m.get("id"))
                    .and_then(|v| v.as_i64())
                    .unwrap_or(old_id);
                resolved[idx] = Some(SendOutcome::Succeeded {
                    final_id: TdlibMessageId(new_id).into(),
                });
                remaining -= 1;
            }
            "updateMessageSendFailed" => {
                let error = payload
                    .get("error")
                    .and_then(|e| e.get("message"))
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| "send failed".to_string());
                resolved[idx] = Some(SendOutcome::Failed { error });
                remaining -= 1;
            }
            _ => {}
        }
    }

    Ok(temp_ids
        .iter()
        .zip(resolved)
        .map(|(&t, outcome)| {
            outcome.unwrap_or(SendOutcome::Pending {
                temp_id: TdlibMessageId(t).into(),
            })
        })
        .collect())
}

/// Build a `viewMessages` payload that marks the given TDLib message ids read.
fn view_messages_payload(chat_id: i64, message_ids: &[i64]) -> serde_json::Value {
    serde_json::json!({
        "@type": "viewMessages",
        "chat_id": chat_id,
        "message_ids": message_ids,
        "source": { "@type": "messageSourceChatHistory" },
        "force_read": true,
    })
}

/// Mark the given TDLib message ids in a chat as read on the server, in
/// batches. Best-effort: failures warn on stderr but are not fatal, since the
/// command's primary output has already been produced.
async fn mark_messages_read(
    reader: &mut BufReader<tokio::net::unix::OwnedReadHalf>,
    writer: &mut BufWriter<tokio::net::unix::OwnedWriteHalf>,
    account: Option<u32>,
    chat_id: i64,
    message_ids: &[i64],
) -> Result<(), Box<dyn std::error::Error>> {
    for chunk in message_ids.chunks(100) {
        let payload = view_messages_payload(chat_id, chunk);
        let response = send_tdlib_request_with_retry(reader, writer, account, payload).await?;
        if is_error_payload(&response) {
            let m = response
                .get("message")
                .and_then(|v| v.as_str())
                .unwrap_or("unknown error");
            eprintln!("Warning: mark-read failed for chat {chat_id}: {m}");
        }
    }
    Ok(())
}

const DOWNLOAD_MAX_ATTEMPTS: usize = 5;

fn download_is_complete(file: &serde_json::Value) -> bool {
    file.get("@type").and_then(|v| v.as_str()) == Some("file")
        && file
            .pointer("/local/is_downloading_completed")
            .and_then(|v| v.as_bool())
            == Some(true)
        && file
            .pointer("/local/path")
            .and_then(|v| v.as_str())
            .is_some_and(|path| !path.is_empty())
}

fn download_can_retry(response: &serde_json::Value) -> bool {
    if is_error_payload(response) {
        let code = response.get("code").and_then(|v| v.as_i64()).unwrap_or(0);
        let message = response
            .get("message")
            .and_then(|v| v.as_str())
            .unwrap_or("");
        return code >= 500
            || message.contains("failed or was canceled")
            || message.contains("RPC_CALL_FAIL");
    }

    if response.get("@type").and_then(|v| v.as_str()) != Some("file") {
        return false;
    }

    let local = response.get("local");
    let active = local
        .and_then(|v| v.get("is_downloading_active"))
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let can_be_downloaded = local
        .and_then(|v| v.get("can_be_downloaded"))
        .and_then(|v| v.as_bool())
        .unwrap_or(true);
    active || can_be_downloaded
}

fn download_state_summary(response: &serde_json::Value) -> String {
    if is_error_payload(response) {
        return response
            .get("message")
            .and_then(|v| v.as_str())
            .unwrap_or("unknown TDLib error")
            .to_string();
    }

    let downloaded = response
        .pointer("/local/downloaded_size")
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    let total = response
        .get("size")
        .and_then(|v| v.as_u64())
        .filter(|&size| size > 0)
        .or_else(|| response.get("expected_size").and_then(|v| v.as_u64()));
    let active = response
        .pointer("/local/is_downloading_active")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let completed = response
        .pointer("/local/is_downloading_completed")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let can_be_downloaded = response
        .pointer("/local/can_be_downloaded")
        .and_then(|v| v.as_bool())
        .unwrap_or(true);
    let progress = total.map_or_else(
        || format!("{} downloaded", format_bytes(downloaded)),
        |total| {
            format!(
                "{} of {} downloaded",
                format_bytes(downloaded),
                format_bytes(total)
            )
        },
    );

    format!(
        "{progress}; active={active}, completed={completed}, can_be_downloaded={can_be_downloaded}"
    )
}

/// Send one synchronous download request and return its correlated response.
/// TDLib may return an incomplete `file` when the transfer fails, is cancelled,
/// or is superseded, so callers must inspect the local download state.
async fn download_file_once(
    reader: &mut BufReader<tokio::net::unix::OwnedReadHalf>,
    writer: &mut BufWriter<tokio::net::unix::OwnedWriteHalf>,
    account: Option<u32>,
    file_id: i64,
    progress: bool,
) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
    let mut payload = serde_json::json!({
        "@type": "downloadFile",
        "file_id": file_id,
        "priority": 32,
        "offset": 0,
        "limit": 0,
        "synchronous": true,
    });
    let extra = inject_extra(&Envelope::Tdlib, &mut payload).unwrap();
    let message = wrap(&Envelope::Tdlib, account, payload);
    let line = serde_json::to_string(&message)?;
    writer.write_all(line.as_bytes()).await?;
    writer.write_all(b"\n").await?;
    writer.flush().await?;

    let mut last_pct: i64 = -1;
    let mut printed_progress = false;
    loop {
        let mut response = String::new();
        let n = reader.read_line(&mut response).await?;
        if n == 0 {
            return Err("unexpected EOF while downloading".into());
        }
        let parsed: serde_json::Value = serde_json::from_str(response.trim())?;
        let mut payload = parsed["payload"].clone();

        let matches = payload
            .get("@extra")
            .and_then(|v| v.get("tdctl"))
            .and_then(|v| v.as_str())
            == Some(extra.as_str());
        if matches {
            strip_extra(&mut payload);
            if printed_progress {
                eprintln!();
            }
            return Ok(payload);
        }

        if progress && payload.get("@type").and_then(|v| v.as_str()) == Some("updateFile") {
            let file = payload.get("file");
            let fid = file.and_then(|f| f.get("id")).and_then(|v| v.as_i64());
            if fid == Some(file_id)
                && let Some(file) = file
                && let Some((pct, text)) = download_progress_line(file)
                && pct != last_pct
            {
                last_pct = pct;
                eprint!("\r{text}");
                let _ = std::io::stderr().flush();
                printed_progress = true;
            }
        }
    }
}

/// Download a file by TDLib file id, retrying resumable interruptions until the
/// transfer is explicitly reported complete.
///
async fn download_file(
    reader: &mut BufReader<tokio::net::unix::OwnedReadHalf>,
    writer: &mut BufWriter<tokio::net::unix::OwnedWriteHalf>,
    account: Option<u32>,
    file_id: i64,
    progress: bool,
) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
    let retry_delays_ms = [250, 500, 1_000, 2_000];
    let mut last_response = serde_json::Value::Null;

    for attempt in 1..=DOWNLOAD_MAX_ATTEMPTS {
        let response = download_file_once(reader, writer, account, file_id, progress).await?;
        if download_is_complete(&response) {
            return Ok(response);
        }

        if !download_can_retry(&response) {
            if is_error_payload(&response) {
                return Ok(response);
            }
            return Err(format!(
                "Download cannot continue ({})",
                download_state_summary(&response)
            )
            .into());
        }

        last_response = response;
        if attempt < DOWNLOAD_MAX_ATTEMPTS {
            eprintln!(
                "Download interrupted before completion; resuming (attempt {}/{DOWNLOAD_MAX_ATTEMPTS})...",
                attempt + 1
            );
            tokio::time::sleep(std::time::Duration::from_millis(
                retry_delays_ms[attempt - 1],
            ))
            .await;
        }
    }

    Err(format!(
        "Download did not complete after {DOWNLOAD_MAX_ATTEMPTS} attempts ({})",
        download_state_summary(&last_response)
    )
    .into())
}

fn parse_history_from(input: &str) -> Result<TdlibMessageId, String> {
    if input == "0" {
        Ok(TdlibMessageId(0))
    } else {
        input.parse()
    }
}

fn reaction_type(
    emoji: Option<String>,
    custom_emoji_id: Option<i64>,
) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
    if let Some(custom_emoji_id) = custom_emoji_id {
        if custom_emoji_id <= 0 {
            return Err("custom emoji ID must be positive".into());
        }
        return Ok(serde_json::json!({
            "@type": "reactionTypeCustomEmoji",
            "custom_emoji_id": custom_emoji_id,
        }));
    }

    let emoji = emoji.ok_or("an emoji or --custom-emoji-id is required")?;
    if emoji.is_empty() {
        return Err("emoji reaction must not be empty".into());
    }
    Ok(serde_json::json!({
        "@type": "reactionTypeEmoji",
        "emoji": emoji,
    }))
}

fn is_not_found(payload: &serde_json::Value) -> bool {
    is_error_payload(payload)
        && (payload.get("code").and_then(|v| v.as_i64()) == Some(404)
            || payload.get("message").and_then(|v| v.as_str()) == Some("Not Found"))
}

async fn get_message(
    reader: &mut BufReader<tokio::net::unix::OwnedReadHalf>,
    writer: &mut BufWriter<tokio::net::unix::OwnedWriteHalf>,
    account: Option<u32>,
    chat_id: i64,
    message_id: TdlibMessageId,
) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
    let request = serde_json::json!({
        "@type": "getMessage",
        "chat_id": chat_id,
        "message_id": message_id.0,
    });
    let response = send_tdlib_request_with_retry(reader, writer, account, request).await?;
    if is_error_payload(&response) {
        let error = response["message"].as_str().unwrap_or("unknown error");
        return Err(format!("Failed to fetch message {message_id}: {error}").into());
    }
    if response["@type"] != "message" || response["id"] != message_id.0 {
        return Err(format!("Unexpected response fetching message {message_id}").into());
    }
    Ok(response)
}

/// Keep TDLib fields intact for existing consumers while naming both ID spaces.
fn message_json(mut message: serde_json::Value) -> serde_json::Value {
    if let Some(id) = message["id"].as_i64() {
        message["tdlib_id"] = id.into();
        message["mtp_id"] = serde_json::json!(TdlibMessageId(id).server_id().map(|id| id.0));
    }
    if message["reply_to"]["@type"] == "messageReplyToMessage"
        && let Some(id) = message["reply_to"]["message_id"].as_i64()
    {
        message["reply_to"]["tdlib_message_id"] = id.into();
        message["reply_to"]["mtp_message_id"] =
            serde_json::json!(TdlibMessageId(id).server_id().map(|id| id.0));
    }
    message
}

async fn resolve_chat(
    reader: &mut BufReader<tokio::net::unix::OwnedReadHalf>,
    writer: &mut BufWriter<tokio::net::unix::OwnedWriteHalf>,
    account: Option<u32>,
    chat: &str,
) -> Result<i64, Box<dyn std::error::Error>> {
    if let Ok(id) = chat.parse::<i64>() {
        return Ok(id);
    }

    let username = chat.strip_prefix('@').unwrap_or(chat);
    let payload = serde_json::json!({
        "@type": "searchPublicChat",
        "username": username,
    });
    let response = send_tdlib_request_with_retry(reader, writer, account, payload).await?;
    if is_error_payload(&response) {
        let message = response
            .get("message")
            .and_then(|v| v.as_str())
            .unwrap_or("unknown error");
        return Err(format!("Failed to resolve chat '{}': {}", chat, message).into());
    }
    response
        .get("id")
        .and_then(|v| v.as_i64())
        .ok_or_else(|| format!("No id in searchPublicChat response for '{}'", chat).into())
}

#[derive(Default)]
struct NameCache {
    users: HashMap<i64, String>,
    chats: HashMap<i64, String>,
}

fn primary_username(response: &serde_json::Value) -> Option<&str> {
    response
        .get("usernames")
        .and_then(|v| v.get("active_usernames"))
        .and_then(|v| v.as_array())
        .and_then(|a| a.first())
        .and_then(|v| v.as_str())
}

fn format_display_name(
    id: impl std::fmt::Display,
    handle: Option<&str>,
    full_name: &str,
) -> String {
    let mut parts = vec![format!("#{id}")];
    if let Some(h) = handle {
        parts.push(format!("@{h}"));
    }
    if !full_name.is_empty() {
        parts.push(format!("({full_name})"));
    }
    parts.join(" ")
}

impl NameCache {
    async fn resolve_user(
        &mut self,
        reader: &mut BufReader<tokio::net::unix::OwnedReadHalf>,
        writer: &mut BufWriter<tokio::net::unix::OwnedWriteHalf>,
        account: Option<u32>,
        user_id: i64,
    ) -> String {
        if let Some(name) = self.users.get(&user_id) {
            return name.clone();
        }
        let payload = serde_json::json!({
            "@type": "getUser",
            "user_id": user_id,
        });
        let name = match send_tdlib_request_with_retry(reader, writer, account, payload).await {
            Ok(response) if !is_error_payload(&response) => {
                let first = response
                    .get("first_name")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                let last = response
                    .get("last_name")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                let full_name = if last.is_empty() {
                    first.to_string()
                } else {
                    format!("{first} {last}")
                };
                let handle = primary_username(&response);
                format_display_name(ids::MtpUserId(user_id), handle, &full_name)
            }
            _ => format!("#{}", ids::MtpUserId(user_id)),
        };
        self.users.insert(user_id, name.clone());
        name
    }

    async fn resolve_chat(
        &mut self,
        reader: &mut BufReader<tokio::net::unix::OwnedReadHalf>,
        writer: &mut BufWriter<tokio::net::unix::OwnedWriteHalf>,
        account: Option<u32>,
        chat_id: i64,
    ) -> String {
        if let Some(name) = self.chats.get(&chat_id) {
            return name.clone();
        }
        let payload = serde_json::json!({
            "@type": "getChat",
            "chat_id": chat_id,
        });
        let mtp_peer: MtpPeerId = TdlibDialogId(chat_id).into();
        let name = match send_tdlib_request_with_retry(reader, writer, account, payload).await {
            Ok(response) if !is_error_payload(&response) => {
                let title = response.get("title").and_then(|v| v.as_str()).unwrap_or("");
                format_display_name(&mtp_peer, None, title)
            }
            _ => format!("#{mtp_peer}"),
        };
        self.chats.insert(chat_id, name.clone());
        name
    }

    async fn resolve_sender(
        &mut self,
        reader: &mut BufReader<tokio::net::unix::OwnedReadHalf>,
        writer: &mut BufWriter<tokio::net::unix::OwnedWriteHalf>,
        account: Option<u32>,
        sender_id: &serde_json::Value,
    ) -> Option<String> {
        let sender_type = sender_id.get("@type").and_then(|v| v.as_str())?;
        match sender_type {
            "messageSenderUser" => {
                let user_id = sender_id.get("user_id").and_then(|v| v.as_i64())?;
                Some(self.resolve_user(reader, writer, account, user_id).await)
            }
            "messageSenderChat" => {
                let chat_id = sender_id.get("chat_id").and_then(|v| v.as_i64())?;
                Some(self.resolve_chat(reader, writer, account, chat_id).await)
            }
            _ => None,
        }
    }

    async fn resolve_origin(
        &mut self,
        reader: &mut BufReader<tokio::net::unix::OwnedReadHalf>,
        writer: &mut BufWriter<tokio::net::unix::OwnedWriteHalf>,
        account: Option<u32>,
        origin: &serde_json::Value,
    ) -> Option<String> {
        let origin_type = origin.get("@type").and_then(|v| v.as_str())?;
        match origin_type {
            "messageOriginUser" => {
                let user_id = origin.get("sender_user_id").and_then(|v| v.as_i64())?;
                Some(self.resolve_user(reader, writer, account, user_id).await)
            }
            "messageOriginHiddenUser" => Some(origin.get("sender_name")?.as_str()?.to_string()),
            "messageOriginChat" => {
                let chat_id = origin.get("sender_chat_id").and_then(|v| v.as_i64())?;
                Some(self.resolve_chat(reader, writer, account, chat_id).await)
            }
            "messageOriginChannel" => {
                let chat_id = origin.get("chat_id").and_then(|v| v.as_i64())?;
                Some(self.resolve_chat(reader, writer, account, chat_id).await)
            }
            _ => None,
        }
    }
}

const ANSI_RESET: &str = "\x1b[0m";
const ANSI_BOLD_CYAN: &str = "\x1b[1;36m";
const ANSI_DIM: &str = "\x1b[2m";
const ANSI_BOLD_YELLOW: &str = "\x1b[1;33m";
const ANSI_BOLD_MAGENTA: &str = "\x1b[1;35m";

fn entity_type_ansi(entity_type: &serde_json::Value) -> Option<&'static str> {
    let type_str = entity_type.get("@type").and_then(|v| v.as_str())?;
    match type_str {
        "textEntityTypeBold" => Some("\x1b[1m"),
        "textEntityTypeItalic" => Some("\x1b[3m"),
        "textEntityTypeUnderline" => Some("\x1b[4m"),
        "textEntityTypeStrikethrough" => Some("\x1b[9m"),
        "textEntityTypeCode" | "textEntityTypePre" | "textEntityTypePreCode" => Some("\x1b[7m"),
        "textEntityTypeUrl" => Some("\x1b[4m"),
        "textEntityTypeSpoiler" => Some("\x1b[8m"),
        "textEntityTypeBlockQuote" | "textEntityTypeExpandableBlockQuote" => Some("\x1b[2m"),
        _ => None,
    }
}

fn entity_type_markdown(entity_type: &serde_json::Value) -> Option<&'static str> {
    let type_str = entity_type.get("@type").and_then(|v| v.as_str())?;
    match type_str {
        "textEntityTypeBold" => Some("**"),
        "textEntityTypeItalic" => Some("_"),
        "textEntityTypeStrikethrough" => Some("~~"),
        "textEntityTypeCode" => Some("`"),
        "textEntityTypePre" | "textEntityTypePreCode" => Some("```"),
        "textEntityTypeSpoiler" => Some("||"),
        _ => None,
    }
}

fn format_formatted_text(formatted_text: &serde_json::Value, color: bool) -> String {
    let text = formatted_text
        .get("text")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let entities = formatted_text.get("entities").and_then(|v| v.as_array());
    let entities = match entities {
        Some(e) if !e.is_empty() => e,
        _ => return text.to_string(),
    };

    // Build UTF-16 offset to byte offset mapping
    let mut utf16_to_byte: Vec<usize> = Vec::new();
    let mut byte_pos = 0;
    for ch in text.chars() {
        let utf16_len = ch.len_utf16();
        for _ in 0..utf16_len {
            utf16_to_byte.push(byte_pos);
        }
        byte_pos += ch.len_utf8();
    }
    utf16_to_byte.push(byte_pos); // sentinel for end-of-string

    struct Event {
        byte_pos: usize,
        is_end: bool,
        entity_idx: usize,
        ansi_code: &'static str,
        md_marker: &'static str,
        text_url: Option<String>,
    }

    let mut events: Vec<Event> = Vec::new();
    for (i, entity) in entities.iter().enumerate() {
        let offset = entity.get("offset").and_then(|v| v.as_u64()).unwrap_or(0) as usize;
        let length = entity.get("length").and_then(|v| v.as_u64()).unwrap_or(0) as usize;
        let etype = entity.get("type").unwrap_or(&serde_json::Value::Null);

        let ansi_code = entity_type_ansi(etype).unwrap_or("");
        let md_marker = entity_type_markdown(etype).unwrap_or("");

        let text_url =
            if etype.get("@type").and_then(|v| v.as_str()) == Some("textEntityTypeTextUrl") {
                etype
                    .get("url")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string())
            } else {
                None
            };

        let start = if offset < utf16_to_byte.len() {
            utf16_to_byte[offset]
        } else {
            byte_pos
        };
        let end_utf16 = offset + length;
        let end = if end_utf16 < utf16_to_byte.len() {
            utf16_to_byte[end_utf16]
        } else {
            byte_pos
        };

        events.push(Event {
            byte_pos: start,
            is_end: false,
            entity_idx: i,
            ansi_code,
            md_marker,
            text_url: text_url.clone(),
        });
        events.push(Event {
            byte_pos: end,
            is_end: true,
            entity_idx: i,
            ansi_code,
            md_marker,
            text_url,
        });
    }

    // Sort: by byte_pos, then ends before starts (so closing happens before opening at same position)
    events.sort_by(|a, b| {
        a.byte_pos
            .cmp(&b.byte_pos)
            .then_with(|| a.is_end.cmp(&b.is_end).reverse())
    });

    let mut result = String::new();
    let mut prev = 0;

    if color {
        let mut active: Vec<(usize, &str)> = Vec::new();
        for event in &events {
            if event.byte_pos > prev {
                result.push_str(&text[prev..event.byte_pos]);
            }
            prev = event.byte_pos;

            if event.is_end {
                if let Some(url) = &event.text_url {
                    result.push_str(&format!(" ({})", url));
                }
                active.retain(|(idx, _)| *idx != event.entity_idx);
                result.push_str(ANSI_RESET);
                for (_, code) in &active {
                    result.push_str(code);
                }
            } else if !event.ansi_code.is_empty() {
                result.push_str(event.ansi_code);
                active.push((event.entity_idx, event.ansi_code));
            }
        }
    } else {
        for event in &events {
            if event.byte_pos > prev {
                result.push_str(&text[prev..event.byte_pos]);
            }
            prev = event.byte_pos;

            if event.is_end {
                if let Some(url) = &event.text_url {
                    result.push_str(&format!("]({})", url));
                } else {
                    result.push_str(event.md_marker);
                }
            } else if event.text_url.is_some() {
                result.push('[');
            } else {
                result.push_str(event.md_marker);
            }
        }
    }

    if prev < text.len() {
        result.push_str(&text[prev..]);
    }

    result
}

fn format_message_human(
    message: &serde_json::Value,
    sender_name: Option<&str>,
    forward_origin_name: Option<&str>,
    color: bool,
) -> String {
    let mut parts = Vec::new();
    let mut plain_parts = Vec::new();

    let tdlib_id = TdlibMessageId(message.get("id").and_then(|v| v.as_i64()).unwrap_or(0));
    let mtp_id: MtpMessageId = tdlib_id.into();
    let id_str = format!("#{mtp_id}");
    plain_parts.push(id_str.clone());
    if color {
        parts.push(format!("{ANSI_BOLD_CYAN}{id_str}{ANSI_RESET}"));
    } else {
        parts.push(id_str);
    }

    if let Some(date) = message.get("date").and_then(|v| v.as_i64()) {
        let dt = Local
            .timestamp_opt(date, 0)
            .single()
            .map(|d| d.format("%Y-%m-%d %H:%M").to_string())
            .unwrap_or_default();
        plain_parts.push(dt.clone());
        if color {
            parts.push(format!("{ANSI_DIM}{dt}{ANSI_RESET}"));
        } else {
            parts.push(dt);
        }
    }

    let author = sender_name
        .or_else(|| {
            message
                .get("author_signature")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
        })
        .unwrap_or("");
    if !author.is_empty() {
        plain_parts.push(author.to_string());
        if color {
            parts.push(format!("{ANSI_BOLD_YELLOW}{author}{ANSI_RESET}"));
        } else {
            parts.push(author.to_string());
        }
    }

    let edited = message
        .get("edit_date")
        .and_then(|v| v.as_i64())
        .unwrap_or(0)
        > 0;
    if edited {
        plain_parts.push("(edited)".to_string());
        if color {
            parts.push(format!("{ANSI_DIM}(edited){ANSI_RESET}"));
        } else {
            parts.push("(edited)".to_string());
        }
    }

    let forwarded = message.get("forward_info").is_some() && !message["forward_info"].is_null();
    if forwarded {
        let fwd_label = match forward_origin_name {
            Some(name) => format!("forwarded from {name}"),
            None => "forwarded".to_string(),
        };
        plain_parts.push(fwd_label.clone());
        if color {
            parts.push(format!("{ANSI_DIM}{fwd_label}{ANSI_RESET}"));
        } else {
            parts.push(fwd_label);
        }
    }

    if let Some(reply_id) = reply_target_mtp(message) {
        let reply_label = format!("reply to #{reply_id}");
        plain_parts.push(reply_label.clone());
        if color {
            parts.push(format!("{ANSI_DIM}{reply_label}{ANSI_RESET}"));
        } else {
            parts.push(reply_label);
        }
    }

    let view_count = message
        .get("interaction_info")
        .and_then(|v| v.get("view_count"))
        .and_then(|v| v.as_i64())
        .unwrap_or(0);

    let mut header = parts.join("  ");
    if view_count > 0 {
        let formatted_views = format_view_count(view_count);
        let visual_len = plain_parts.join("  ").len();
        let padding = if visual_len < 60 {
            " ".repeat(60 - visual_len)
        } else {
            "  ".to_string()
        };
        if color {
            header.push_str(&format!(
                "{}{ANSI_DIM}{} views{ANSI_RESET}",
                padding, formatted_views
            ));
        } else {
            header.push_str(&format!("{}{} views", padding, formatted_views));
        }
    }

    let content = format_message_content(mtp_id, message.get("content"), color);
    if content.is_empty() {
        header
    } else {
        format!("{}\n{}", header, content)
    }
}

struct ResolvedMessage {
    msg: serde_json::Value,
    sender_name: Option<String>,
    forward_origin_name: Option<String>,
}

fn get_media_album_id(msg: &serde_json::Value) -> i64 {
    msg.get("media_album_id")
        .and_then(|v| {
            v.as_i64()
                .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
        })
        .unwrap_or(0)
}

/// If this message is an in-chat reply to another message, return the target's
/// MTP id. Returns None for plain messages and for non-message reply targets
/// (e.g. `messageReplyToStory`). The `message_id` in `reply_to` is in TDLib
/// form (shifted), so convert it to the MTP id used everywhere else in output.
fn reply_target_mtp(msg: &serde_json::Value) -> Option<MtpMessageId> {
    let reply = msg.get("reply_to")?;
    if reply.get("@type").and_then(|v| v.as_str()) != Some("messageReplyToMessage") {
        return None;
    }
    let mid = reply
        .get("message_id")
        .and_then(|v| v.as_i64())
        .filter(|&id| id != 0)?;
    Some(TdlibMessageId(mid).into())
}

/// Build the trailing metadata segments shared by the compact `listen` line:
/// edited / forwarded / reply / views. Returns "" when none apply, otherwise a
/// string with a leading two-space separator ready to splice into a line.
fn message_flag_segments(msg: &serde_json::Value) -> String {
    let mut segs: Vec<String> = Vec::new();
    if msg.get("edit_date").and_then(|v| v.as_i64()).unwrap_or(0) > 0 {
        segs.push("(edited)".to_string());
    }
    if msg
        .get("forward_info")
        .map(|v| !v.is_null())
        .unwrap_or(false)
    {
        segs.push("forwarded".to_string());
    }
    if let Some(reply_id) = reply_target_mtp(msg) {
        segs.push(format!("reply to #{reply_id}"));
    }
    let views = msg
        .get("interaction_info")
        .and_then(|v| v.get("view_count"))
        .and_then(|v| v.as_i64())
        .unwrap_or(0);
    if views > 0 {
        segs.push(format!("{} views", format_view_count(views)));
    }
    if segs.is_empty() {
        String::new()
    } else {
        format!("  {}", segs.join("  "))
    }
}

/// Format a coalesced album for the compact `listen` stream. Mirrors
/// `format_album_human`'s `[Photo #a, Video #b]` tag but keeps `listen`'s
/// single-line `chat .. from #..` shape. `buf` holds (message, chat_id,
/// sender_id) tuples, ordered by arrival.
fn format_listen_album(buf: &[(serde_json::Value, i64, i64)]) -> String {
    let (first, chat_id, sender_id) = &buf[0];
    let mtp: MtpMessageId =
        TdlibMessageId(first.get("id").and_then(|v| v.as_i64()).unwrap_or(0)).into();
    let date = first.get("date").and_then(|v| v.as_i64()).unwrap_or(0);
    let dt = Local
        .timestamp_opt(date, 0)
        .single()
        .map(|d| d.format("%Y-%m-%d %H:%M").to_string())
        .unwrap_or_default();

    let items: Vec<String> = buf
        .iter()
        .map(|(m, _, _)| {
            let id: MtpMessageId =
                TdlibMessageId(m.get("id").and_then(|v| v.as_i64()).unwrap_or(0)).into();
            format!("{} #{id}", content_type_label(m.get("content")))
        })
        .collect();
    let album_tag = format!("[{}]", items.join(", "));

    // Reuse the single-message flags for edited/forwarded/reply off the first
    // message, but override views with the album-wide max (matching
    // `format_album_human`).
    let mut segs: Vec<String> = Vec::new();
    if first.get("edit_date").and_then(|v| v.as_i64()).unwrap_or(0) > 0 {
        segs.push("(edited)".to_string());
    }
    if first
        .get("forward_info")
        .map(|v| !v.is_null())
        .unwrap_or(false)
    {
        segs.push("forwarded".to_string());
    }
    if let Some(reply_id) = reply_target_mtp(first) {
        segs.push(format!("reply to #{reply_id}"));
    }
    let views = buf
        .iter()
        .map(|(m, _, _)| {
            m.get("interaction_info")
                .and_then(|v| v.get("view_count"))
                .and_then(|v| v.as_i64())
                .unwrap_or(0)
        })
        .max()
        .unwrap_or(0);
    if views > 0 {
        segs.push(format!("{} views", format_view_count(views)));
    }
    let flags = if segs.is_empty() {
        String::new()
    } else {
        format!("  {}", segs.join("  "))
    };

    let caption = buf
        .iter()
        .map(|(m, _, _)| get_caption_from_message(m, false))
        .find(|c| !c.is_empty())
        .unwrap_or_default();
    let caption = if caption.is_empty() {
        String::new()
    } else {
        format!("  {}", caption.replace('\n', " "))
    };

    format!("#{mtp}  {dt}  chat {chat_id}  from #{sender_id}{flags}  {album_tag}{caption}")
}

fn content_type_label(content: Option<&serde_json::Value>) -> &'static str {
    let Some(content) = content else {
        return "Unknown";
    };
    match content.get("@type").and_then(|v| v.as_str()).unwrap_or("") {
        "messagePhoto" => "Photo",
        "messageVideo" => "Video",
        "messageDocument" => "Document",
        "messageAudio" => "Audio",
        "messageStory" => "Story",
        _ => "Media",
    }
}

fn format_album_human(messages: &[ResolvedMessage], color: bool) -> String {
    let first = &messages[0];

    let mut parts = Vec::new();
    let mut plain_parts = Vec::new();

    let tdlib_id = TdlibMessageId(first.msg.get("id").and_then(|v| v.as_i64()).unwrap_or(0));
    let mtp_id: MtpMessageId = tdlib_id.into();
    let id_str = format!("#{mtp_id}");
    plain_parts.push(id_str.clone());
    if color {
        parts.push(format!("{ANSI_BOLD_CYAN}{id_str}{ANSI_RESET}"));
    } else {
        parts.push(id_str);
    }

    if let Some(date) = first.msg.get("date").and_then(|v| v.as_i64()) {
        let dt = Local
            .timestamp_opt(date, 0)
            .single()
            .map(|d| d.format("%Y-%m-%d %H:%M").to_string())
            .unwrap_or_default();
        plain_parts.push(dt.clone());
        if color {
            parts.push(format!("{ANSI_DIM}{dt}{ANSI_RESET}"));
        } else {
            parts.push(dt);
        }
    }

    let author = first
        .sender_name
        .as_deref()
        .or_else(|| {
            first
                .msg
                .get("author_signature")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
        })
        .unwrap_or("");
    if !author.is_empty() {
        plain_parts.push(author.to_string());
        if color {
            parts.push(format!("{ANSI_BOLD_YELLOW}{author}{ANSI_RESET}"));
        } else {
            parts.push(author.to_string());
        }
    }

    let forwarded = first.msg.get("forward_info").is_some() && !first.msg["forward_info"].is_null();
    if forwarded {
        let fwd_label = match &first.forward_origin_name {
            Some(name) => format!("forwarded from {name}"),
            None => "forwarded".to_string(),
        };
        plain_parts.push(fwd_label.clone());
        if color {
            parts.push(format!("{ANSI_DIM}{fwd_label}{ANSI_RESET}"));
        } else {
            parts.push(fwd_label);
        }
    }

    if let Some(reply_id) = reply_target_mtp(&first.msg) {
        let reply_label = format!("reply to #{reply_id}");
        plain_parts.push(reply_label.clone());
        if color {
            parts.push(format!("{ANSI_DIM}{reply_label}{ANSI_RESET}"));
        } else {
            parts.push(reply_label);
        }
    }

    let view_count = messages
        .iter()
        .map(|m| {
            m.msg
                .get("interaction_info")
                .and_then(|v| v.get("view_count"))
                .and_then(|v| v.as_i64())
                .unwrap_or(0)
        })
        .max()
        .unwrap_or(0);

    let mut header = parts.join("  ");
    if view_count > 0 {
        let formatted_views = format_view_count(view_count);
        let visual_len = plain_parts.join("  ").len();
        let padding = if visual_len < 60 {
            " ".repeat(60 - visual_len)
        } else {
            "  ".to_string()
        };
        if color {
            header.push_str(&format!(
                "{}{ANSI_DIM}{} views{ANSI_RESET}",
                padding, formatted_views
            ));
        } else {
            header.push_str(&format!("{}{} views", padding, formatted_views));
        }
    }

    let items: Vec<String> = messages
        .iter()
        .map(|m| {
            let tdlib_id = TdlibMessageId(m.msg.get("id").and_then(|v| v.as_i64()).unwrap_or(0));
            let mtp_id: MtpMessageId = tdlib_id.into();
            let label = content_type_label(m.msg.get("content"));
            format!("{label} #{mtp_id}")
        })
        .collect();
    let album_tag = format!("[{}]", items.join(", "));
    let album_tag = if color {
        format!("{ANSI_BOLD_MAGENTA}{album_tag}{ANSI_RESET}")
    } else {
        album_tag
    };

    let caption = messages
        .iter()
        .map(|m| get_caption_from_message(&m.msg, color))
        .find(|c| !c.is_empty())
        .unwrap_or_default();

    if caption.is_empty() {
        format!("{header}\n{album_tag}")
    } else {
        format!("{header}\n{album_tag}\n{caption}")
    }
}

fn get_caption_from_message(msg: &serde_json::Value, color: bool) -> String {
    let ft = msg
        .get("content")
        .and_then(|c| c.get("caption"))
        .unwrap_or(&serde_json::Value::Null);
    format_formatted_text(ft, color)
}

fn format_view_count(count: i64) -> String {
    if count >= 1_000_000 {
        format!("{:.1}M", count as f64 / 1_000_000.0)
    } else if count >= 1_000 {
        format!("{},{:03}", count / 1000, count % 1000)
    } else {
        count.to_string()
    }
}

fn format_message_content(
    message_id: MtpMessageId,
    content: Option<&serde_json::Value>,
    color: bool,
) -> String {
    let Some(content) = content else {
        return String::new();
    };

    let content_type = content.get("@type").and_then(|v| v.as_str()).unwrap_or("");

    let color_tag = |tag: &str| -> String {
        if color {
            format!("{ANSI_BOLD_MAGENTA}{tag}{ANSI_RESET}")
        } else {
            tag.to_string()
        }
    };

    let id = format!("#{message_id}");

    match content_type {
        "messageText" => {
            let ft = content.get("text").unwrap_or(&serde_json::Value::Null);
            format_formatted_text(ft, color)
        }
        "messageStory" => color_tag(&format!("[Story {id}]")),
        "messagePhoto" => {
            let caption = format_caption(content, color);
            let tag = color_tag(&format!("[Photo {id}]"));
            if caption.is_empty() {
                tag
            } else {
                format!("{}\n{}", tag, caption)
            }
        }
        "messageVideo" => {
            let video = content.get("video");
            let filename = video
                .and_then(|v| v.get("file_name"))
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let size = video
                .and_then(|v| v.get("video"))
                .and_then(|v| v.get("expected_size"))
                .and_then(|v| v.as_u64())
                .unwrap_or(0);
            let tag = if !filename.is_empty() && size > 0 {
                color_tag(&format!(
                    "[Video {id}: {}, {}]",
                    filename,
                    format_bytes(size)
                ))
            } else if !filename.is_empty() {
                color_tag(&format!("[Video {id}: {}]", filename))
            } else {
                color_tag(&format!("[Video {id}]"))
            };
            let caption = format_caption(content, color);
            if caption.is_empty() {
                tag
            } else {
                format!("{}\n{}", tag, caption)
            }
        }
        "messageDocument" => {
            let doc = content.get("document");
            let filename = doc
                .and_then(|v| v.get("file_name"))
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let size = doc
                .and_then(|v| v.get("document"))
                .and_then(|v| v.get("expected_size"))
                .and_then(|v| v.as_u64())
                .unwrap_or(0);
            let tag = if !filename.is_empty() && size > 0 {
                color_tag(&format!(
                    "[Document {id}: {}, {}]",
                    filename,
                    format_bytes(size)
                ))
            } else if !filename.is_empty() {
                color_tag(&format!("[Document {id}: {}]", filename))
            } else {
                color_tag(&format!("[Document {id}]"))
            };
            let caption = format_caption(content, color);
            if caption.is_empty() {
                tag
            } else {
                format!("{}\n{}", tag, caption)
            }
        }
        "messageAudio" => {
            let audio = &content["audio"];
            let title = audio["title"].as_str().unwrap_or("");
            let performer = audio["performer"].as_str().unwrap_or("");
            let description = [performer, title]
                .into_iter()
                .filter(|s| !s.is_empty())
                .collect::<Vec<_>>()
                .join(" — ");
            let tag = if !description.is_empty() {
                color_tag(&format!("[Audio {id}: {description}]"))
            } else {
                color_tag(&format!("[Audio {id}]"))
            };
            let caption = format_caption(content, color);
            if caption.is_empty() {
                tag
            } else {
                format!("{}\n{}", tag, caption)
            }
        }
        "messageAnimation" => {
            let caption = format_caption(content, color);
            let tag = color_tag(&format!("[GIF {id}]"));
            if caption.is_empty() {
                tag
            } else {
                format!("{}\n{}", tag, caption)
            }
        }
        "messageVoiceNote" => {
            let caption = format_caption(content, color);
            let tag = color_tag(&format!("[Voice note {id}]"));
            if caption.is_empty() {
                tag
            } else {
                format!("{}\n{}", tag, caption)
            }
        }
        "messageVideoNote" => color_tag(&format!("[Video note {id}]")),
        "messagePoll" => {
            let question = content
                .get("poll")
                .and_then(|v| v.get("question"))
                .and_then(|v| v.get("text"))
                .and_then(|v| v.as_str())
                .unwrap_or("");
            if !question.is_empty() {
                color_tag(&format!("[Poll {id}: {}]", question))
            } else {
                color_tag(&format!("[Poll {id}]"))
            }
        }
        "messageSticker" => {
            let emoji = content
                .get("sticker")
                .and_then(|v| v.get("emoji"))
                .and_then(|v| v.as_str())
                .unwrap_or("");
            if !emoji.is_empty() {
                color_tag(&format!("[Sticker {id}: {}]", emoji))
            } else {
                color_tag(&format!("[Sticker {id}]"))
            }
        }
        other => color_tag(&format!("[{other} {id}]")),
    }
}

fn format_caption(content: &serde_json::Value, color: bool) -> String {
    let ft = content.get("caption").unwrap_or(&serde_json::Value::Null);
    format_formatted_text(ft, color)
}

fn format_bytes(bytes: u64) -> String {
    const KB: u64 = 1024;
    const MB: u64 = 1024 * 1024;
    const GB: u64 = 1024 * 1024 * 1024;
    if bytes >= GB {
        format!("{:.1} GB", bytes as f64 / GB as f64)
    } else if bytes >= MB {
        format!("{:.1} MB", bytes as f64 / MB as f64)
    } else if bytes >= KB {
        format!("{:.0} KB", bytes as f64 / KB as f64)
    } else {
        format!("{bytes} B")
    }
}

/// Photos come in several sizes. Select the largest by pixel area.
fn largest_photo_file(photo: &serde_json::Value) -> Option<&serde_json::Value> {
    photo["sizes"]
        .as_array()?
        .iter()
        .filter(|size| size["photo"]["id"].as_i64().is_some_and(|id| id > 0))
        .max_by_key(|size| {
            size["width"].as_i64().unwrap_or(0) * size["height"].as_i64().unwrap_or(0)
        })?
        .get("photo")
}

/// Locate the downloadable file inside a message's content, returning its TDLib
/// file id and the original file name when the media type carries one.
fn extract_downloadable_file(content: &serde_json::Value) -> Option<(i64, Option<String>)> {
    let named = |obj: &serde_json::Value| -> Option<String> {
        obj.get("file_name")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(|s| s.to_string())
    };

    let (file, name): (&serde_json::Value, Option<String>) =
        match content.get("@type").and_then(|v| v.as_str())? {
            "messagePhoto" => (largest_photo_file(&content["photo"])?, None),
            "messageVideo" => {
                let v = content.get("video")?;
                (v.get("video")?, named(v))
            }
            "messageDocument" => {
                let d = content.get("document")?;
                (d.get("document")?, named(d))
            }
            "messageAudio" => {
                let a = content.get("audio")?;
                (a.get("audio")?, named(a))
            }
            "messageAnimation" => {
                let a = content.get("animation")?;
                (a.get("animation")?, named(a))
            }
            "messageVoiceNote" => (content.get("voice_note")?.get("voice")?, None),
            "messageVideoNote" => (content.get("video_note")?.get("video")?, None),
            "messageSticker" => (content.get("sticker")?.get("sticker")?, None),
            _ => return None,
        };

    let id = file.get("id").and_then(|v| v.as_i64())?;
    Some((id, name))
}

/// Shared stories name the poster by chat ID. Public story links name it by username.
/// Story IDs are scoped to the poster and are never shifted like message IDs.
async fn get_story_file(
    reader: &mut BufReader<tokio::net::unix::OwnedReadHalf>,
    writer: &mut BufWriter<tokio::net::unix::OwnedWriteHalf>,
    account: Option<u32>,
    reference: &serde_json::Value,
) -> Result<(i64, Option<String>), Box<dyn std::error::Error>> {
    let story_id = reference["story_id"]
        .as_i64()
        .filter(|&id| id > 0 && id <= i32::MAX as i64)
        .ok_or("Missing or invalid story ID")?;
    let poster = if reference["@type"] == "internalLinkTypeStory" {
        let username = reference["story_poster_username"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or("Missing story poster username")?;
        resolve_chat(reader, writer, account, username).await?
    } else {
        reference["story_poster_chat_id"]
            .as_i64()
            .filter(|&id| id != 0)
            .ok_or("Missing or invalid story poster chat ID")?
    };
    let request = serde_json::json!({
        "@type": "getStory",
        "story_poster_chat_id": poster,
        "story_id": story_id,
        "only_local": false,
    });
    let story = send_tdlib_request_with_retry(reader, writer, account, request).await?;
    if is_not_found(&story) {
        return Err(
            format!("Story {story_id} from chat {poster} not found (it may have expired)").into(),
        );
    }
    if is_error_payload(&story) {
        let error = story["message"].as_str().unwrap_or("unknown error");
        return Err(format!("Failed to fetch story {story_id} from chat {poster}: {error}").into());
    }
    if story["@type"] != "story" || story["poster_chat_id"] != poster || story["id"] != story_id {
        return Err(
            format!("Unexpected response fetching story {story_id} from chat {poster}").into(),
        );
    }
    let content = &story["content"];
    let kind = content["@type"].as_str().unwrap_or("missing content");
    let (file_id, extension) = match kind {
        "storyContentPhoto" => (
            largest_photo_file(&content["photo"]).and_then(|file| file["id"].as_i64()),
            "jpg",
        ),
        "storyContentVideo" => (
            ["video", "alternative_video"]
                .into_iter()
                .find_map(|key| content[key]["video"]["id"].as_i64().filter(|&id| id > 0)),
            "mp4",
        ),
        _ => {
            return Err(format!(
                "Unsupported content for story {story_id} from chat {poster} ({kind})"
            )
            .into());
        }
    };
    let file_id = file_id.ok_or_else(|| {
        format!("Story {story_id} from chat {poster} has no downloadable media ({kind})")
    })?;
    Ok((
        file_id,
        Some(format!("story_{poster}_{story_id}.{extension}")),
    ))
}

/// Render a download progress line and its integer percent from a TDLib `file`.
fn download_progress_line(file: &serde_json::Value) -> Option<(i64, String)> {
    let total = file
        .get("size")
        .and_then(|v| v.as_u64())
        .filter(|&s| s > 0)
        .or_else(|| {
            file.get("expected_size")
                .and_then(|v| v.as_u64())
                .filter(|&s| s > 0)
        })?;
    let downloaded = file
        .get("local")
        .and_then(|l| l.get("downloaded_size"))
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    let pct = (downloaded.min(total) * 100 / total) as i64;
    let text = format!(
        "Downloading: {} / {} ({}%)",
        format_bytes(downloaded),
        format_bytes(total),
        pct,
    );
    Some((pct, text))
}

fn parse_date_arg(s: &str, end_of_day: bool) -> Result<i64, Box<dyn std::error::Error>> {
    let now = Local::now().naive_local();
    let result = human_date_parser::from_human_time(s, now)?;
    let naive_dt = match result {
        human_date_parser::ParseResult::DateTime(dt) => dt,
        human_date_parser::ParseResult::Date(d) => {
            let time = if end_of_day {
                NaiveTime::from_hms_opt(23, 59, 59).unwrap()
            } else {
                NaiveTime::from_hms_opt(0, 0, 0).unwrap()
            };
            d.and_time(time)
        }
        human_date_parser::ParseResult::Time(t) => now.date().and_time(t),
    };
    let local_dt = Local
        .from_local_datetime(&naive_dt)
        .single()
        .ok_or_else(|| format!("Ambiguous or invalid local time: {}", naive_dt))?;
    Ok(local_dt.timestamp())
}

fn format_export_progress(payload: &serde_json::Value) {
    let state = payload.get("state").and_then(|v| v.as_str()).unwrap_or("");
    match state {
        "processing" => {
            let entity_index = payload
                .get("entity_index")
                .and_then(|v| v.as_u64())
                .unwrap_or(0);
            let entity_count = payload
                .get("entity_count")
                .and_then(|v| v.as_u64())
                .unwrap_or(0);
            let entity_name = payload
                .get("entity_name")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let entity_type = payload
                .get("entity_type")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let item_index = payload
                .get("item_index")
                .and_then(|v| v.as_u64())
                .unwrap_or(0);
            let item_count = payload
                .get("item_count")
                .and_then(|v| v.as_u64())
                .unwrap_or(0);

            let label = if !entity_name.is_empty() {
                format!("{entity_type} \"{entity_name}\"")
            } else {
                entity_type.to_string()
            };

            let mut line =
                format!("[{entity_index}/{entity_count}] {label}: {item_index}/{item_count} items");

            if let Some(bytes_name) = payload.get("bytes_name").and_then(|v| v.as_str()) {
                let bytes_loaded = payload
                    .get("bytes_loaded")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(0);
                let bytes_count = payload
                    .get("bytes_count")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(0);
                line.push_str(&format!(
                    " ({} {}/{})",
                    bytes_name,
                    format_bytes(bytes_loaded),
                    format_bytes(bytes_count),
                ));
            }

            eprintln!("{line}");
        }
        "finished" => {
            let path = payload.get("path").and_then(|v| v.as_str()).unwrap_or("");
            let files_count = payload
                .get("files_count")
                .and_then(|v| v.as_u64())
                .unwrap_or(0);
            let bytes_count = payload
                .get("bytes_count")
                .and_then(|v| v.as_u64())
                .unwrap_or(0);
            eprintln!(
                "Export finished: {} files, {} written to {}",
                files_count,
                format_bytes(bytes_count),
                path,
            );
        }
        "error" => {
            let message = payload
                .get("message")
                .and_then(|v| v.as_str())
                .unwrap_or("unknown error");
            if let Some(path) = payload.get("path").and_then(|v| v.as_str()) {
                eprintln!("Export error: {message} ({path})");
            } else {
                eprintln!("Export error: {message}");
            }
        }
        "cancelled" => {
            eprintln!("Export cancelled");
        }
        _ => {}
    }
}

/// Extract a one-line text/label for a message content in `listen` plain output.
fn listen_message_text(content: Option<&serde_json::Value>) -> String {
    let Some(content) = content else {
        return "[Unknown]".to_string();
    };
    let ty = content.get("@type").and_then(|v| v.as_str()).unwrap_or("");
    if ty == "messageText" {
        return content
            .get("text")
            .and_then(|t| t.get("text"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .replace('\n', " ");
    }
    let label = content_type_label(Some(content));
    let caption = content
        .get("caption")
        .and_then(|c| c.get("text"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .replace('\n', " ");
    if caption.is_empty() {
        format!("[{label}]")
    } else {
        format!("[{label}] {caption}")
    }
}

/// Stream incoming TDLib `updateNewMessage` events from the socket, applying
/// chat/sender/direction filters. Read-only: the socket server already
/// broadcasts every TDLib update to all connected clients.
#[allow(clippy::too_many_arguments)]
async fn cmd_listen(
    reader: &mut BufReader<tokio::net::unix::OwnedReadHalf>,
    writer: &mut BufWriter<tokio::net::unix::OwnedWriteHalf>,
    account: Option<u32>,
    chats: &[i64],
    from: &[i64],
    include_outgoing: bool,
    count: u64,
    timeout: u64,
    json: bool,
    mark_read: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let deadline = if timeout > 0 {
        Some(tokio::time::Instant::now() + std::time::Duration::from_secs(timeout))
    } else {
        None
    };
    let mut matched: u64 = 0;
    let mut out = std::io::stdout();
    let mut line = String::new();

    // Album coalescing for the human stream: media albums arrive as separate
    // `updateNewMessage` events, so buffer consecutive same-album messages and
    // emit them as one line once the album is complete. Completion is detected
    // by a differing message arriving, or by a short grace period elapsing with
    // no continuation (TDLib delivers album members back-to-back). Single
    // (non-album) messages never enter the buffer, so they incur no latency.
    const ALBUM_GRACE_MS: u64 = 300;
    let mut album_buf: Vec<(serde_json::Value, i64, i64)> = Vec::new();
    let mut album_id_cur: i64 = 0;

    loop {
        line.clear();
        let n = if !album_buf.is_empty() {
            // Hold open only briefly while an album is pending, then flush it.
            let grace =
                tokio::time::Instant::now() + std::time::Duration::from_millis(ALBUM_GRACE_MS);
            let eff = match deadline {
                Some(d) => d.min(grace),
                None => grace,
            };
            match tokio::time::timeout_at(eff, reader.read_line(&mut line)).await {
                Ok(r) => r?,
                Err(_) => {
                    writeln!(out, "{}", format_listen_album(&album_buf))?;
                    out.flush()?;
                    album_buf.clear();
                    album_id_cur = 0;
                    if let Some(d) = deadline
                        && tokio::time::Instant::now() >= d
                    {
                        break;
                    }
                    continue;
                }
            }
        } else {
            match deadline {
                Some(d) => match tokio::time::timeout_at(d, reader.read_line(&mut line)).await {
                    Ok(r) => r?,
                    Err(_) => break,
                },
                None => reader.read_line(&mut line).await?,
            }
        };
        if n == 0 {
            if !album_buf.is_empty() {
                writeln!(out, "{}", format_listen_album(&album_buf))?;
                out.flush()?;
                album_buf.clear();
            }
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let parsed: serde_json::Value = match serde_json::from_str(trimmed) {
            Ok(v) => v,
            Err(_) => continue,
        };
        if parsed.get("type").and_then(|v| v.as_str()) != Some("tdlib") {
            continue;
        }
        if let Some(want) = account
            && parsed.get("account").and_then(|v| v.as_u64()) != Some(want as u64)
        {
            continue;
        }
        let payload = &parsed["payload"];
        if payload.get("@type").and_then(|v| v.as_str()) != Some("updateNewMessage") {
            continue;
        }
        let msg = &payload["message"];

        let is_outgoing = msg
            .get("is_outgoing")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        if is_outgoing && !include_outgoing {
            continue;
        }

        let chat_id = msg.get("chat_id").and_then(|v| v.as_i64()).unwrap_or(0);
        if !chats.is_empty() && !chats.contains(&chat_id) {
            continue;
        }

        let sender_id = msg
            .get("sender_id")
            .and_then(|s| s.get("user_id"))
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        if !from.is_empty() && !from.contains(&sender_id) {
            continue;
        }

        let msg_id = msg.get("id").and_then(|v| v.as_i64()).unwrap_or(0);

        // Mark read as a fire-and-forget request: awaiting the reply here would
        // consume the update stream we're listening on. Only incoming messages
        // need it (own outgoing are already read).
        if mark_read && !is_outgoing && msg_id != 0 {
            let payload = view_messages_payload(chat_id, &[msg_id]);
            let _ = send_tdlib_fire_and_forget(writer, account, payload).await;
        }

        if json {
            // Preserve each message and its metadata without album coalescing.
            let s = serde_json::to_string(&message_json(msg.clone()))?;
            writeln!(out, "{s}")?;
            out.flush()?;
            matched += 1;
            if count > 0 && matched >= count {
                break;
            }
            continue;
        }

        let this_album = get_media_album_id(msg);

        // A non-continuing message ends any pending album: flush it first.
        if !album_buf.is_empty() && this_album != album_id_cur {
            writeln!(out, "{}", format_listen_album(&album_buf))?;
            out.flush()?;
            album_buf.clear();
            album_id_cur = 0;
        }

        if this_album != 0 {
            album_id_cur = this_album;
            album_buf.push((msg.clone(), chat_id, sender_id));
            matched += 1;
            if count > 0 && matched >= count {
                writeln!(out, "{}", format_listen_album(&album_buf))?;
                out.flush()?;
                album_buf.clear();
                break;
            }
            continue;
        }

        let mtp_id: MtpMessageId = TdlibMessageId(msg_id).into();
        let date = msg.get("date").and_then(|v| v.as_i64()).unwrap_or(0);
        let dt = Local
            .timestamp_opt(date, 0)
            .single()
            .map(|d| d.format("%Y-%m-%d %H:%M").to_string())
            .unwrap_or_default();
        let text = listen_message_text(msg.get("content"));
        let flags = message_flag_segments(msg);
        writeln!(
            out,
            "#{mtp_id}  {dt}  chat {chat_id}  from #{sender_id}{flags}  {text}"
        )?;
        out.flush()?;

        matched += 1;
        if count > 0 && matched >= count {
            break;
        }
    }

    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    let socket_path = cli.socket.unwrap_or_else(default_socket_path);
    let account = cli.account;
    let config = load_config(cli.config.as_deref());

    let (json_arg, envelope) = match &cli.command {
        Command::Raw { json } => (json.clone(), Envelope::None),
        Command::Tdlib { command } => match command {
            TdlibCommand::Raw { json } => (json.clone(), Envelope::Tdlib),
        },
        Command::Tdesktop { command } => match command {
            TdesktopCommand::Raw { json } => (json.clone(), Envelope::Tdesktop),
        },
        Command::Mtp { command } => match command {
            MtpCommand::Raw { json } => (json.clone(), Envelope::Mtp),
        },
        Command::GetMessage { .. } | Command::GetHistory { .. } => (None, Envelope::Tdlib),
        Command::SendMessage { .. } => (None, Envelope::Tdlib),
        Command::Reaction { .. } => (None, Envelope::Tdlib),
        Command::SearchChats { .. } => (None, Envelope::Tdlib),
        Command::ListAccounts => (None, Envelope::Tdesktop),
        Command::Export { .. } => (None, Envelope::Tdesktop),
        Command::Download(_) => (None, Envelope::Tdlib),
        Command::Listen { .. } => (None, Envelope::Tdlib),
    };

    let stream = UnixStream::connect(&socket_path).await?;
    let (rd, wr) = stream.into_split();
    let mut reader = BufReader::new(rd);
    let mut writer = BufWriter::new(wr);

    if let Command::Listen {
        chats,
        from,
        include_outgoing,
        count,
        timeout,
        json,
        mark_read,
        no_mark_read,
    } = &cli.command
    {
        let mark_read = resolve_mark_read(
            flag_tristate(*mark_read, *no_mark_read),
            config.listen.mark_read,
            config.mark_read,
        );
        return cmd_listen(
            &mut reader,
            &mut writer,
            account,
            chats,
            from,
            *include_outgoing,
            *count,
            *timeout,
            *json,
            mark_read,
        )
        .await;
    }

    if let Command::Export {
        path,
        format,
        types,
        media_types,
        media_size_limit,
        from_date,
        till_date,
    } = cli.command
    {
        let mut settings = serde_json::json!({
            "path": path.to_string_lossy(),
            "format": format,
        });

        if !types.is_empty() {
            settings["types"] = serde_json::json!(types);
        }

        if !media_types.is_empty() || media_size_limit.is_some() {
            let mut media = serde_json::Map::new();
            if !media_types.is_empty() {
                media.insert("types".to_string(), serde_json::json!(media_types));
            }
            if let Some(limit) = media_size_limit {
                media.insert("size_limit".to_string(), serde_json::json!(limit));
            }
            settings["media"] = serde_json::Value::Object(media);
        }

        if let Some(from) = from_date {
            settings["from_date"] = serde_json::json!(from);
        }
        if let Some(till) = till_date {
            settings["till_date"] = serde_json::json!(till);
        }

        let payload = serde_json::json!({"command": "export", "settings": settings});
        let message = wrap(&envelope, account, payload);
        let line = serde_json::to_string(&message)?;
        writer.write_all(line.as_bytes()).await?;
        writer.write_all(b"\n").await?;
        writer.flush().await?;

        // Read first response — expect exportStarted
        let mut response = String::new();
        reader.read_line(&mut response).await?;
        let parsed: serde_json::Value = serde_json::from_str(response.trim())?;
        let first_payload = &parsed["payload"];

        let command = first_payload
            .get("command")
            .and_then(|v| v.as_str())
            .unwrap_or("");
        if command != "exportStarted" {
            let state = first_payload
                .get("state")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            if state == "error" {
                format_export_progress(first_payload);
            } else {
                eprintln!(
                    "Export error: unexpected response: {}",
                    serde_json::to_string(first_payload)?
                );
            }
            std::process::exit(1);
        }

        eprintln!("Export started");

        // Streaming loop
        let mut cancelled = false;
        loop {
            let mut line = String::new();
            tokio::select! {
                result = reader.read_line(&mut line) => {
                    let n = result?;
                    if n == 0 {
                        eprintln!("Connection closed");
                        break;
                    }
                    let parsed: serde_json::Value = serde_json::from_str(line.trim())?;
                    let payload = &parsed["payload"];
                    let state = payload.get("state").and_then(|v| v.as_str()).unwrap_or("");

                    format_export_progress(payload);

                    match state {
                        "finished" | "cancelled" | "error" => break,
                        _ => {}
                    }
                }
                _ = tokio::signal::ctrl_c(), if !cancelled => {
                    cancelled = true;
                    eprintln!("Cancelling export...");
                    let cancel_payload = serde_json::json!({"command": "cancelExport"});
                    let cancel_message = wrap(&Envelope::Tdesktop, account, cancel_payload);
                    let cancel_line = serde_json::to_string(&cancel_message)?;
                    writer.write_all(cancel_line.as_bytes()).await?;
                    writer.write_all(b"\n").await?;
                    writer.flush().await?;
                }
            }
        }

        return Ok(());
    }

    if let Command::SearchChats { query, limit } = cli.command {
        let server_payload = serde_json::json!({
            "@type": "searchChatsOnServer",
            "query": query,
            "limit": limit,
        });
        let server_response =
            send_tdlib_request_with_retry(&mut reader, &mut writer, account, server_payload)
                .await?;

        let public_payload = serde_json::json!({
            "@type": "searchPublicChats",
            "query": query,
        });
        let public_response =
            send_tdlib_request_with_retry(&mut reader, &mut writer, account, public_payload)
                .await?;

        let mut seen = std::collections::HashSet::new();
        let mut chat_ids: Vec<i64> = Vec::new();

        for response in [&server_response, &public_response] {
            if is_error_payload(response) {
                continue;
            }
            if let Some(ids) = response.get("chat_ids").and_then(|v| v.as_array()) {
                for id in ids {
                    if let Some(id) = id.as_i64()
                        && seen.insert(id)
                    {
                        chat_ids.push(id);
                    }
                }
            }
        }

        chat_ids.truncate(limit as usize);

        for chat_id in chat_ids {
            let chat_payload = serde_json::json!({
                "@type": "getChat",
                "chat_id": chat_id,
            });
            let chat_response =
                send_tdlib_request_with_retry(&mut reader, &mut writer, account, chat_payload)
                    .await?;
            if is_error_payload(&chat_response) {
                continue;
            }

            let title = chat_response
                .get("title")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let mtp_peer: MtpPeerId = TdlibDialogId(chat_id).into();

            let (username, member_count, type_label) = match chat_response
                .get("type")
                .and_then(|v| v.get("@type"))
                .and_then(|v| v.as_str())
            {
                Some("chatTypePrivate") => {
                    let user_id = chat_response
                        .get("type")
                        .and_then(|v| v.get("user_id"))
                        .and_then(|v| v.as_i64())
                        .unwrap_or(0);
                    let user_payload = serde_json::json!({
                        "@type": "getUser",
                        "user_id": user_id,
                    });
                    let user_response = send_tdlib_request_with_retry(
                        &mut reader,
                        &mut writer,
                        account,
                        user_payload,
                    )
                    .await?;
                    if !is_error_payload(&user_response) {
                        let label = match user_response
                            .get("type")
                            .and_then(|v| v.get("@type"))
                            .and_then(|v| v.as_str())
                        {
                            Some("userTypeBot") => Some("bot"),
                            _ => None,
                        };
                        (
                            primary_username(&user_response).map(|s| s.to_string()),
                            None,
                            label,
                        )
                    } else {
                        (None, None, None)
                    }
                }
                Some("chatTypeSupergroup") => {
                    let supergroup_id = chat_response
                        .get("type")
                        .and_then(|v| v.get("supergroup_id"))
                        .and_then(|v| v.as_i64())
                        .unwrap_or(0);
                    let sg_payload = serde_json::json!({
                        "@type": "getSupergroup",
                        "supergroup_id": supergroup_id,
                    });
                    let sg_response = send_tdlib_request_with_retry(
                        &mut reader,
                        &mut writer,
                        account,
                        sg_payload,
                    )
                    .await?;
                    if !is_error_payload(&sg_response) {
                        let count = sg_response
                            .get("member_count")
                            .and_then(|v| v.as_i64())
                            .filter(|&c| c > 0);
                        let is_channel = sg_response
                            .get("is_channel")
                            .and_then(|v| v.as_bool())
                            .unwrap_or(false);
                        let is_forum = sg_response
                            .get("is_forum")
                            .and_then(|v| v.as_bool())
                            .unwrap_or(false);
                        let label = if is_forum {
                            "forum"
                        } else if is_channel {
                            "channel"
                        } else {
                            "group"
                        };
                        (
                            primary_username(&sg_response).map(|s| s.to_string()),
                            count,
                            Some(label),
                        )
                    } else {
                        (None, None, None)
                    }
                }
                Some("chatTypeBasicGroup") => {
                    let basic_group_id = chat_response
                        .get("type")
                        .and_then(|v| v.get("basic_group_id"))
                        .and_then(|v| v.as_i64())
                        .unwrap_or(0);
                    let bg_payload = serde_json::json!({
                        "@type": "getBasicGroup",
                        "basic_group_id": basic_group_id,
                    });
                    let bg_response = send_tdlib_request_with_retry(
                        &mut reader,
                        &mut writer,
                        account,
                        bg_payload,
                    )
                    .await?;
                    if !is_error_payload(&bg_response) {
                        let count = bg_response
                            .get("member_count")
                            .and_then(|v| v.as_i64())
                            .filter(|&c| c > 0);
                        (None, count, Some("group"))
                    } else {
                        (None, None, Some("group"))
                    }
                }
                _ => (None, None, None),
            };

            let mut display = format_display_name(&mtp_peer, username.as_deref(), title);
            if let Some(label) = type_label {
                display.push_str(&format!(" [{label}]"));
            }
            if let Some(count) = member_count {
                display.push_str(&format!(" [{count} members]"));
            }
            println!("{display}");
        }

        return Ok(());
    }

    if matches!(cli.command, Command::ListAccounts) {
        let payload = serde_json::json!({"command": "listAccounts"});
        let message = wrap(&envelope, account, payload);
        let line = serde_json::to_string(&message)?;
        writer.write_all(line.as_bytes()).await?;
        writer.write_all(b"\n").await?;
        writer.flush().await?;

        let mut response = String::new();
        reader.read_line(&mut response).await?;
        let parsed: serde_json::Value = serde_json::from_str(response.trim())?;
        let payload = &parsed["payload"];

        if let Some(accounts) = payload.get("accounts").and_then(|v| v.as_array()) {
            for account in accounts {
                let index = account.get("index").and_then(|v| v.as_u64()).unwrap_or(0);
                let mut parts = vec![format!("account {index}")];

                if let Some(name) = account.get("first_name").and_then(|v| v.as_str()) {
                    let full_name = match account.get("last_name").and_then(|v| v.as_str()) {
                        Some(last) => format!("{name} {last}"),
                        None => name.to_string(),
                    };
                    parts.push(full_name);
                }

                if let Some(username) = account.get("username").and_then(|v| v.as_str()) {
                    parts.push(format!("@{username}"));
                }

                if let Some(phone) = account.get("phone").and_then(|v| v.as_str()) {
                    parts.push(format!("+{phone}"));
                }

                println!("{}", parts.join("\t"));
            }
        }

        return Ok(());
    }

    if let Command::Reaction { command } = cli.command {
        let (
            action,
            chat,
            message_id,
            payload_type,
            reaction_type,
            is_big,
            update_recent_reactions,
        ) = match command {
            ReactionCommand::Add {
                chat,
                message_id,
                emoji,
                custom_emoji_id,
                big,
                no_update_recent,
            } => (
                "add",
                chat,
                message_id,
                "addMessageReaction",
                reaction_type(emoji, custom_emoji_id)?,
                Some(big),
                Some(!no_update_recent),
            ),
            ReactionCommand::Remove {
                chat,
                message_id,
                emoji,
                custom_emoji_id,
            } => (
                "remove",
                chat,
                message_id,
                "removeMessageReaction",
                reaction_type(emoji, custom_emoji_id)?,
                None,
                None,
            ),
        };

        let chat_id = resolve_chat(&mut reader, &mut writer, account, &chat).await?;
        let mut payload = serde_json::json!({
            "@type": payload_type,
            "chat_id": chat_id,
            "message_id": message_id.0,
            "reaction_type": reaction_type,
        });
        if let Some(is_big) = is_big {
            payload["is_big"] = serde_json::json!(is_big);
        }
        if let Some(update_recent_reactions) = update_recent_reactions {
            payload["update_recent_reactions"] = serde_json::json!(update_recent_reactions);
        }

        let response =
            send_tdlib_request_with_retry(&mut reader, &mut writer, account, payload).await?;
        if is_error_payload(&response) {
            let message = response
                .get("message")
                .and_then(|v| v.as_str())
                .unwrap_or("unknown error");
            return Err(format!("Failed to {action} reaction: {message}").into());
        }

        return Ok(());
    }

    if let Command::SendMessage {
        chat,
        text,
        photos,
        videos,
        documents,
        audios,
        files,
        reply_to,
        no_wait,
        send_timeout,
    } = cli.command
    {
        let chat_id = resolve_chat(&mut reader, &mut writer, account, &chat).await?;

        #[derive(Clone, Copy)]
        enum MediaType {
            Photo,
            Video,
            Document,
            Audio,
        }

        let mut media: Vec<(MediaType, PathBuf)> = Vec::new();
        for p in photos {
            media.push((MediaType::Photo, p.canonicalize()?));
        }
        for p in videos {
            media.push((MediaType::Video, p.canonicalize()?));
        }
        for p in documents {
            media.push((MediaType::Document, p.canonicalize()?));
        }
        for p in audios {
            media.push((MediaType::Audio, p.canonicalize()?));
        }
        for p in files {
            media.push((MediaType::Document, p.canonicalize()?));
        }

        let text = match text {
            Some(t) => Some(t),
            None if media.is_empty() && !std::io::stdin().is_terminal() => {
                let mut buf = String::new();
                std::io::Read::read_to_string(&mut std::io::stdin().lock(), &mut buf)?;
                if buf.is_empty() {
                    return Err("no message text or files provided".into());
                }
                Some(buf)
            }
            None if media.is_empty() => {
                return Err("no message text or files provided".into());
            }
            None => None,
        };

        let formatted_text = text.map(|t| {
            serde_json::json!({
                "@type": "formattedText",
                "text": t,
            })
        });

        let build_input_message_content = |media_type: MediaType,
                                           path: &PathBuf,
                                           caption: Option<&serde_json::Value>|
         -> serde_json::Value {
            let empty_text = serde_json::json!({"@type": "formattedText", "text": ""});
            let caption = caption.unwrap_or(&empty_text);
            // tdlib schema change: inputMessage{Photo,Video,Document,Audio} no longer take an
            // InputFile directly -- the file is wrapped in input{Photo,Video,Document,Audio}.
            let file = serde_json::json!({
                "@type": "inputFileLocal",
                "path": path.to_string_lossy(),
            });
            match media_type {
                MediaType::Photo => serde_json::json!({
                    "@type": "inputMessagePhoto",
                    "photo": { "@type": "inputPhoto", "photo": file },
                    "caption": caption,
                }),
                MediaType::Video => serde_json::json!({
                    "@type": "inputMessageVideo",
                    "video": { "@type": "inputVideo", "video": file },
                    "caption": caption,
                }),
                MediaType::Document => serde_json::json!({
                    "@type": "inputMessageDocument",
                    "document": { "@type": "inputDocument", "document": file },
                    "caption": caption,
                }),
                MediaType::Audio => serde_json::json!({
                    "@type": "inputMessageAudio",
                    "audio": { "@type": "inputAudio", "audio": file },
                    "caption": caption,
                }),
            }
        };

        let reply_to_value = reply_to.map(|id| {
            serde_json::json!({
                "@type": "inputMessageReplyToMessage",
                "message_id": id.0,
            })
        });

        let payload = if media.is_empty() {
            let mut msg = serde_json::json!({
                "@type": "sendMessage",
                "chat_id": chat_id,
                "input_message_content": {
                    "@type": "inputMessageText",
                    "text": formatted_text,
                },
            });
            if let Some(reply) = &reply_to_value {
                msg["reply_to"] = reply.clone();
            }
            msg
        } else if media.len() == 1 {
            let (mt, path) = &media[0];
            let content = build_input_message_content(*mt, path, formatted_text.as_ref());
            let mut msg = serde_json::json!({
                "@type": "sendMessage",
                "chat_id": chat_id,
                "input_message_content": content,
            });
            if let Some(reply) = &reply_to_value {
                msg["reply_to"] = reply.clone();
            }
            msg
        } else {
            let contents: Vec<serde_json::Value> = media
                .iter()
                .enumerate()
                .map(|(i, (mt, path))| {
                    let caption = if i == 0 {
                        formatted_text.as_ref()
                    } else {
                        None
                    };
                    build_input_message_content(*mt, path, caption)
                })
                .collect();
            let mut msg = serde_json::json!({
                "@type": "sendMessageAlbum",
                "chat_id": chat_id,
                "input_message_contents": contents,
            });
            if let Some(reply) = &reply_to_value {
                msg["reply_to"] = reply.clone();
            }
            msg
        };

        let response =
            send_tdlib_request_with_retry(&mut reader, &mut writer, account, payload).await?;
        if is_error_payload(&response) {
            let message = response
                .get("message")
                .and_then(|v| v.as_str())
                .unwrap_or("unknown error");
            eprintln!("Error: {}", message);
            std::process::exit(1);
        }

        // The initial response carries the message(s) in a *pending* state with
        // temporary ids; the real send may still fail asynchronously. Collect
        // the temp ids so we can wait for the terminal send update.
        let response_type = response.get("@type").and_then(|v| v.as_str()).unwrap_or("");
        let temp_ids: Vec<i64> = match response_type {
            "message" => vec![response.get("id").and_then(|v| v.as_i64()).unwrap_or(0)],
            "messages" => response
                .get("messages")
                .and_then(|v| v.as_array())
                .map(|msgs| {
                    msgs.iter()
                        .map(|m| m.get("id").and_then(|v| v.as_i64()).unwrap_or(0))
                        .collect()
                })
                .unwrap_or_default(),
            _ => {
                // Unexpected shape: fall back to dumping the raw response.
                println!("{}", serde_json::to_string(&response)?);
                return Ok(());
            }
        };

        if no_wait {
            for &t in &temp_ids {
                let mtp_id: MtpMessageId = TdlibMessageId(t).into();
                println!("{mtp_id}");
            }
            return Ok(());
        }

        let outcomes = await_send_outcomes(
            &mut reader,
            account,
            &temp_ids,
            std::time::Duration::from_secs(send_timeout),
        )
        .await?;

        let mut any_failed = false;
        for outcome in &outcomes {
            match outcome {
                SendOutcome::Succeeded { final_id } => println!("{final_id}"),
                SendOutcome::Pending { temp_id } => {
                    println!("{temp_id}");
                    eprintln!(
                        "Warning: send not confirmed within {send_timeout}s (#{temp_id} may still be uploading)"
                    );
                }
                SendOutcome::Failed { error } => {
                    any_failed = true;
                    eprintln!("Error: send failed: {error}");
                }
            }
        }
        if any_failed {
            std::process::exit(1);
        }

        return Ok(());
    }

    if let Command::GetMessage {
        chat,
        message_id,
        with_reply,
        json,
        mark_read,
        no_mark_read,
    } = cli.command
    {
        let mark_read = resolve_mark_read(
            flag_tristate(mark_read, no_mark_read),
            config.get_message.mark_read,
            config.mark_read,
        );
        let chat_id = resolve_chat(&mut reader, &mut writer, account, &chat).await?;
        let message = get_message(&mut reader, &mut writer, account, chat_id, message_id).await?;
        let mut reply = None;
        let mut reply_error = None;
        if with_reply && message["reply_to"]["@type"] == "messageReplyToMessage" {
            // TDLib resolves cross-chat replies and unavailable targets for us.
            let request = serde_json::json!({
                "@type": "getRepliedMessage",
                "chat_id": chat_id,
                "message_id": message_id.0,
            });
            let response =
                send_tdlib_request_with_retry(&mut reader, &mut writer, account, request).await?;
            if is_error_payload(&response) {
                reply_error = Some(response);
            } else if response["@type"] == "message" {
                reply = Some(response);
            } else {
                return Err("Unexpected response fetching replied-to message".into());
            }
        }

        let messages = std::iter::once(&message).chain(reply.iter());
        if json {
            let mut output = message_json(message.clone());
            if with_reply {
                output["replied_to_message"] = reply
                    .as_ref()
                    .map(|m| message_json(m.clone()))
                    .unwrap_or(serde_json::Value::Null);
                output["reply_error"] = reply_error.clone().unwrap_or(serde_json::Value::Null);
            }
            println!("{}", serde_json::to_string(&output)?);
        } else {
            let mut names = NameCache::default();
            for (index, msg) in messages.clone().enumerate() {
                let sender = names
                    .resolve_sender(&mut reader, &mut writer, account, &msg["sender_id"])
                    .await;
                let origin = names
                    .resolve_origin(
                        &mut reader,
                        &mut writer,
                        account,
                        &msg["forward_info"]["origin"],
                    )
                    .await;
                if index != 0 {
                    println!("\nReplied-to message (chat {}):", msg["chat_id"]);
                }
                println!(
                    "{}",
                    format_message_human(
                        msg,
                        sender.as_deref(),
                        origin.as_deref(),
                        std::io::stdout().is_terminal()
                    )
                );
            }
        }
        if let Some(error) = reply_error {
            eprintln!(
                "Warning: replied-to message unavailable: {}",
                error["message"]
            );
        }
        if mark_read {
            for msg in messages {
                if let (Some(chat), Some(id)) = (msg["chat_id"].as_i64(), msg["id"].as_i64()) {
                    mark_messages_read(&mut reader, &mut writer, account, chat, &[id]).await?;
                }
            }
        }
        return Ok(());
    }

    if let Command::GetHistory {
        chat,
        from,
        limit,
        after,
        before,
        json,
        mark_read,
        no_mark_read,
    } = cli.command
    {
        let mark_read = resolve_mark_read(
            flag_tristate(mark_read, no_mark_read),
            config.get_history.mark_read,
            config.mark_read,
        );

        let after_ts = after
            .as_deref()
            .map(|s| parse_date_arg(s, false))
            .transpose()?;
        let before_ts = before
            .as_deref()
            .map(|s| parse_date_arg(s, true))
            .transpose()?;
        if let (Some(after), Some(before)) = (after_ts, before_ts)
            && after > before
        {
            return Err("--after must not be later than --before".into());
        }

        let chat_id = resolve_chat(&mut reader, &mut writer, account, &chat).await?;

        let use_pager = !json && std::io::stdout().is_terminal();
        let mut pager_child = None;
        let mut output: Box<dyn Write> = if use_pager {
            let pager_cmd = std::env::var("PAGER").unwrap_or_else(|_| "less -R".to_string());
            let parts: Vec<&str> = pager_cmd.split_whitespace().collect();
            let child = std::process::Command::new(parts[0])
                .args(&parts[1..])
                .stdin(std::process::Stdio::piped())
                .spawn()?;
            pager_child = Some(child);
            Box::new(pager_child.as_mut().unwrap().stdin.take().unwrap())
        } else {
            Box::new(std::io::stdout().lock())
        };

        let mut date_anchor = None;
        let initial_from = if from.0 == 0 {
            if let Some(ts) = before_ts {
                let payload = serde_json::json!({
                    "@type": "getChatMessageByDate",
                    "chat_id": chat_id,
                    "date": ts,
                });
                let response =
                    send_tdlib_request_with_retry(&mut reader, &mut writer, account, payload)
                        .await?;
                if is_not_found(&response) {
                    return Ok(());
                }
                if is_error_payload(&response) {
                    let message = response
                        .get("message")
                        .and_then(|v| v.as_str())
                        .unwrap_or("unknown error");
                    return Err(format!("Error finding message by date: {}", message).into());
                }
                let id = response["id"]
                    .as_i64()
                    .filter(|id| *id > 0)
                    .ok_or("No message ID in date lookup response")?;
                // Include the anchor even if history starts strictly before it.
                date_anchor = Some(response);
                id
            } else {
                0
            }
        } else {
            from.0
        };

        let messages = async gen {
            let mut from_message_id = initial_from;
            let mut remaining = limit;
            let mut name_cache = NameCache::default();
            let mut last_seen_id = None;

            loop {
                let batch_limit = if remaining > 0 {
                    remaining.min(100)
                } else {
                    100
                };
                let payload = serde_json::json!({
                    "@type": "getChatHistory",
                    "chat_id": chat_id,
                    "from_message_id": from_message_id,
                    "offset": 0,
                    "limit": batch_limit,
                    "only_local": false,
                });
                let is_anchor = date_anchor.is_some();
                let response = if let Some(anchor) = date_anchor.take() {
                    Ok(serde_json::json!({"messages": [anchor]}))
                } else {
                    send_tdlib_request_with_retry(&mut reader, &mut writer, account, payload).await
                };
                let response = match response {
                    Ok(r) => r,
                    Err(e) => {
                        eprintln!("Error fetching history: {}", e);
                        std::process::exit(1);
                    }
                };
                if is_error_payload(&response) {
                    let message = response
                        .get("message")
                        .and_then(|v| v.as_str())
                        .unwrap_or("unknown error");
                    eprintln!("Error fetching history: {}", message);
                    std::process::exit(1);
                }

                let batch = response
                    .get("messages")
                    .and_then(|v| v.as_array())
                    .cloned()
                    .unwrap_or_default();

                if batch.is_empty() {
                    break;
                }

                let next_from = batch
                    .last()
                    .and_then(|m| m.get("id"))
                    .and_then(|v| v.as_i64())
                    .unwrap_or(0);

                for msg in batch {
                    let id = msg["id"].as_i64().unwrap_or(0);
                    if last_seen_id.is_some_and(|last| id >= last) {
                        continue;
                    }
                    last_seen_id = Some(id);
                    let msg_date = msg["date"].as_i64().unwrap_or(0);
                    if after_ts.is_some_and(|after| msg_date < after) {
                        return;
                    }
                    if before_ts.is_some_and(|before| msg_date > before) {
                        continue;
                    }
                    let sender_name = if let Some(sender_id) = msg.get("sender_id") {
                        name_cache
                            .resolve_sender(&mut reader, &mut writer, account, sender_id)
                            .await
                    } else {
                        None
                    };

                    let forward_origin_name = msg
                        .get("forward_info")
                        .filter(|v| !v.is_null())
                        .and_then(|v| v.get("origin"));
                    let forward_origin_name = if let Some(origin) = forward_origin_name {
                        name_cache
                            .resolve_origin(&mut reader, &mut writer, account, origin)
                            .await
                    } else {
                        None
                    };

                    yield (msg, sender_name, forward_origin_name);
                    if remaining > 0 {
                        remaining -= 1;
                        if remaining == 0 {
                            return;
                        }
                    }
                }
                if next_from == 0 || (!is_anchor && next_from == from_message_id) {
                    break;
                }
                from_message_id = next_from;
            }
        };

        // Box::pin (rather than pin!) so the generator — which borrows reader and
        // writer — can be dropped before we issue the mark-read requests below.
        let mut messages = Box::pin(messages);
        let mut first = true;
        let mut album_buf: Vec<ResolvedMessage> = Vec::new();
        let mut album_id: i64 = 0;
        let mut seen_ids: Vec<i64> = Vec::new();

        let flush_album =
            |buf: &mut Vec<ResolvedMessage>, first: &mut bool, output: &mut dyn Write| -> bool {
                if buf.is_empty() {
                    return true;
                }
                let formatted = format_album_human(buf, use_pager);
                let result = if *first {
                    *first = false;
                    write!(output, "{}", formatted)
                } else {
                    write!(output, "\n{}", formatted)
                };
                buf.clear();
                result.is_ok()
            };

        while let Some((msg, sender_name, forward_origin_name)) =
            std::future::poll_fn(|cx| messages.as_mut().poll_next(cx)).await
        {
            if mark_read && let Some(id) = msg.get("id").and_then(|v| v.as_i64()) {
                seen_ids.push(id);
            }
            if json {
                if writeln!(output, "{}", serde_json::to_string(&message_json(msg))?).is_err() {
                    break;
                }
            } else {
                let msg_album_id = get_media_album_id(&msg);
                let resolved = ResolvedMessage {
                    msg,
                    sender_name,
                    forward_origin_name,
                };

                if msg_album_id != 0 && msg_album_id == album_id {
                    album_buf.push(resolved);
                } else {
                    if !flush_album(&mut album_buf, &mut first, output.as_mut()) {
                        break;
                    }
                    if msg_album_id != 0 {
                        album_id = msg_album_id;
                        album_buf.push(resolved);
                    } else {
                        album_id = 0;
                        let formatted = format_message_human(
                            &resolved.msg,
                            resolved.sender_name.as_deref(),
                            resolved.forward_origin_name.as_deref(),
                            use_pager,
                        );
                        let result = if first {
                            first = false;
                            write!(output, "{}", formatted)
                        } else {
                            write!(output, "\n{}", formatted)
                        };
                        if result.is_err() {
                            break;
                        }
                    }
                }
            }
        }

        if !json {
            flush_album(&mut album_buf, &mut first, output.as_mut());
        }

        // Ensure trailing newline for json mode
        if json {
            let _ = output.flush();
        } else {
            let _ = writeln!(output);
        }

        drop(output);
        if let Some(mut child) = pager_child {
            let _ = child.wait();
        }

        // Drop the generator to release its borrow of reader/writer before the
        // mark-read requests reuse them.
        drop(messages);
        if mark_read && !seen_ids.is_empty() {
            mark_messages_read(&mut reader, &mut writer, account, chat_id, &seen_ids).await?;
        }

        return Ok(());
    }

    if let Command::Download(DownloadArgs {
        chat_or_link,
        message_id,
        output,
        mark_read,
        no_mark_read,
    }) = cli.command
    {
        let mark_read = resolve_mark_read(
            flag_tristate(mark_read, no_mark_read),
            config.download.mark_read,
            config.mark_read,
        );

        let mut read_target = None;
        let (file_id, suggested_name) = if let Some(message_id) = message_id {
            let chat_id = resolve_chat(&mut reader, &mut writer, account, &chat_or_link).await?;
            let message =
                get_message(&mut reader, &mut writer, account, chat_id, message_id).await?;
            if mark_read {
                read_target = Some((chat_id, message_id));
            }
            let content = &message["content"];
            if content["@type"] == "messageStory" {
                get_story_file(&mut reader, &mut writer, account, content).await?
            } else {
                extract_downloadable_file(content).ok_or_else(|| {
                    let label = content_type_label(Some(content));
                    format!("Message {message_id} has no downloadable media ({label})")
                })?
            }
        } else {
            let request = serde_json::json!({"@type": "getInternalLinkType", "link": chat_or_link});
            let link =
                send_tdlib_request_with_retry(&mut reader, &mut writer, account, request).await?;
            if link["@type"] != "internalLinkTypeStory" {
                return Err("Expected a chat and message ID or a Telegram story link (t.me/<username>/s/<id>)".into());
            }
            get_story_file(&mut reader, &mut writer, account, &link).await?
        };

        let show_progress = std::io::stderr().is_terminal();
        let file = download_file(&mut reader, &mut writer, account, file_id, show_progress).await?;
        if is_error_payload(&file) {
            let msg = file
                .get("message")
                .and_then(|v| v.as_str())
                .unwrap_or("unknown error");
            return Err(format!("Failed to download file: {msg}").into());
        }

        let local_path = file
            .get("local")
            .and_then(|l| l.get("path"))
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .ok_or("TDLib reported a completed download without a local path")?;
        let size = file
            .get("size")
            .and_then(|v| v.as_u64())
            .filter(|&s| s > 0)
            .or_else(|| file.get("expected_size").and_then(|v| v.as_u64()))
            .unwrap_or(0);
        let actual_size = std::fs::metadata(local_path)?.len();
        if size > 0 && actual_size < size {
            return Err(format!(
                "Downloaded file is incomplete: {} has {} but TDLib expected {}",
                local_path,
                format_bytes(actual_size),
                format_bytes(size)
            )
            .into());
        }

        let to_stdout = output
            .as_ref()
            .map(|p| p.as_os_str() == "-")
            .unwrap_or(false);

        if to_stdout {
            let bytes = std::fs::read(local_path)?;
            std::io::stdout().write_all(&bytes)?;
        } else if let Some(out) = output {
            let target = if out.is_dir() {
                let name = suggested_name.unwrap_or_else(|| {
                    std::path::Path::new(local_path)
                        .file_name()
                        .map(|n| n.to_string_lossy().into_owned())
                        .unwrap_or_else(|| file_id.to_string())
                });
                out.join(name)
            } else {
                out
            };
            std::fs::copy(local_path, &target)?;
            eprintln!("Downloaded {} → {}", format_bytes(size), target.display());
            println!("{}", target.display());
        } else {
            eprintln!("Downloaded {} → {}", format_bytes(size), local_path);
            println!("{local_path}");
        }

        if let Some((chat_id, message_id)) = read_target {
            mark_messages_read(&mut reader, &mut writer, account, chat_id, &[message_id.0]).await?;
        }

        return Ok(());
    }

    let mut had_error = false;
    match json_arg {
        Some(text) => {
            let mut payload = parse_json(&text)?;
            let extra = inject_extra(&envelope, &mut payload);
            let message = wrap(&envelope, account, payload);
            let response = send_and_receive(
                &mut reader,
                &mut writer,
                &message,
                &envelope,
                extra.as_deref(),
            )
            .await?;
            println!("{}", serde_json::to_string(&response)?);
            had_error |= is_error_payload(&response);
        }
        None => {
            use std::io::BufRead;
            let stdin = std::io::stdin().lock();
            for line in stdin.lines() {
                let line = line?;
                if line.trim().is_empty() {
                    continue;
                }
                let mut payload = parse_json(&line)?;
                let extra = inject_extra(&envelope, &mut payload);
                let message = wrap(&envelope, account, payload);
                let response = send_and_receive(
                    &mut reader,
                    &mut writer,
                    &message,
                    &envelope,
                    extra.as_deref(),
                )
                .await?;
                println!("{}", serde_json::to_string(&response)?);
                had_error |= is_error_payload(&response);
            }
        }
    }

    if had_error {
        std::process::exit(1);
    }

    Ok(())
}
