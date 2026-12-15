//! Resolve CLI targets before reading, sending, or marking anything as read.
use std::path::Path;

use serde_json::{Value, json};
use tokio::io::{BufReader, BufWriter};
use tokio::net::UnixStream;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};

use crate::ids::{TdlibDialogId, TdlibMessageId};
use crate::{is_error_payload, send_tdlib_request_with_retry};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

pub struct MessageTarget {
    pub chat_id: i64,
    pub id: TdlibMessageId,
    // getMessageLinkInfo already supplies the full message for linked targets.
    linked: Option<Value>,
}

pub enum Target {
    Chat(i64),
    Message(MessageTarget),
    Story(i64, i32),
}

impl Target {
    pub fn chat(self) -> Result<i64> {
        match self {
            Self::Chat(id) => Ok(id),
            _ => Err("Expected a chat ID, username, or chat link".into()),
        }
    }

    pub fn chat_and_message(self) -> Result<(i64, Option<TdlibMessageId>)> {
        match self {
            Self::Chat(chat) => Ok((chat, None)),
            Self::Message(message) => Ok((message.chat_id, Some(message.id))),
            Self::Story(..) => {
                Err("A story cannot be used as a message. Use tdctl download for stories".into())
            }
        }
    }

    pub fn message(self) -> Result<MessageTarget> {
        match self {
            Self::Message(message) => Ok(message),
            Self::Chat(_) => Err("Expected a chat and message ID or a message link".into()),
            Self::Story(..) => Err("Use tdctl download for stories".into()),
        }
    }
}

pub fn is_link(input: &str) -> bool {
    input.contains("://")
        || input.starts_with("tg:")
        || input.split_once('/').is_some_and(|(host, _)| {
            let host = host.to_ascii_lowercase();
            matches!(host.as_str(), "t.me" | "telegram.me" | "telegram.dog")
                || host.ends_with(".t.me")
        })
}

// TDLib also classifies malformed post paths like /name/0 as public chats.
// Do not turn an intended reply into a new top-level message.
fn plain_chat_link(input: &str, username: &str) -> bool {
    let (path, query) = input.split_once('?').unwrap_or((input, ""));
    if query.split('&').any(|pair| {
        matches!(
            pair.split('=').next(),
            Some("post" | "story" | "comment" | "thread")
        )
    }) {
        return false;
    }
    let path = path
        .split('#')
        .next()
        .unwrap_or_default()
        .trim_end_matches('/');
    let path = path.split_once("://").map_or(path, |(_, path)| path);
    if input.starts_with("tg:") {
        return matches!(path, "resolve" | "tg:resolve");
    }
    match path.split_once('/') {
        Some((_, name)) => name.eq_ignore_ascii_case(username),
        None => path.eq_ignore_ascii_case(&format!("{username}.t.me")),
    }
}

pub fn is_exact_chat(input: &str) -> bool {
    TdlibDialogId::looks_like_id(input) || input.starts_with('@') || is_link(input)
}

pub fn story_id(id: i64) -> Result<i32> {
    i32::try_from(id)
        .ok()
        .filter(|&id| id > 0)
        .ok_or_else(|| "Missing or invalid story ID".into())
}

pub struct Resolver<'a> {
    pub reader: &'a mut BufReader<OwnedReadHalf>,
    pub writer: &'a mut BufWriter<OwnedWriteHalf>,
    pub account: Option<u32>,
}

impl Resolver<'_> {
    async fn request(&mut self, payload: Value) -> Result<Value> {
        let response =
            send_tdlib_request_with_retry(self.reader, self.writer, self.account, payload).await?;
        if is_error_payload(&response) {
            let error = response["message"].as_str().unwrap_or("unknown error");
            return Err(format!("Failed to resolve Telegram target: {error}").into());
        }
        Ok(response)
    }

    async fn username(&mut self, username: &str) -> Result<i64> {
        if username.is_empty()
            || !username
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_')
        {
            return Err("Expected a chat ID, username, or Telegram link".into());
        }
        let chat = self
            .request(json!({"@type": "searchPublicChat", "username": username}))
            .await?;
        chat["id"]
            .as_i64()
            .filter(|&id| id != 0 && chat["@type"] == "chat")
            .ok_or_else(|| "Invalid searchPublicChat response".into())
    }

    async fn link(&mut self, input: &str) -> Result<Target> {
        let link = self
            .request(json!({"@type": "getInternalLinkType", "link": input}))
            .await?;
        match link["@type"].as_str() {
            Some("internalLinkTypePublicChat") => {
                let username = link["chat_username"]
                    .as_str()
                    .ok_or("Missing chat username")?;
                if !plain_chat_link(input, username) {
                    return Err("Invalid message or story link".into());
                }
                Ok(Target::Chat(self.username(username).await?))
            }
            Some("internalLinkTypeStory") => {
                let username = link["story_poster_username"]
                    .as_str()
                    .ok_or("Missing story poster username")?;
                let id = story_id(link["story_id"].as_i64().unwrap_or(0))?;
                Ok(Target::Story(self.username(username).await?, id))
            }
            Some("internalLinkTypeMessage") => {
                // TDLib resolves public and private links, including replies in discussion chats.
                // A missing message can still yield a chat ID. Never fall back to that chat.
                let url = link["url"]
                    .as_str()
                    .filter(|url| !url.is_empty())
                    .ok_or("Missing message link URL")?;
                let mut info = self
                    .request(json!({"@type": "getMessageLinkInfo", "url": url}))
                    .await?;
                let message = &info["message"];
                let chat = info["chat_id"]
                    .as_i64()
                    .filter(|&id| id != 0)
                    .ok_or("Message link chat unavailable")?;
                let id = message["id"]
                    .as_i64()
                    .filter(|&id| id > 0)
                    .ok_or("Linked message unavailable")?;
                if info["@type"] != "messageLinkInfo"
                    || message["@type"] != "message"
                    || message["chat_id"] != chat
                {
                    return Err("Inconsistent message link response".into());
                }
                Ok(Target::Message(MessageTarget {
                    chat_id: chat,
                    id: TdlibMessageId(id),
                    linked: Some(info["message"].take()),
                }))
            }
            _ => Err("Expected a Telegram chat, message, or story link".into()),
        }
    }

    pub async fn fetch_message(&mut self, target: MessageTarget) -> Result<Value> {
        if let Some(message) = target.linked {
            return Ok(message);
        }
        let chat_id = target.chat_id;
        let message_id = target.id;
        let request = json!({
            "@type": "getMessage",
            "chat_id": chat_id,
            "message_id": message_id.0,
        });
        let response =
            send_tdlib_request_with_retry(self.reader, self.writer, self.account, request).await?;
        if is_error_payload(&response) {
            let error = response["message"].as_str().unwrap_or("unknown error");
            return Err(format!("Failed to fetch message {message_id}: {error}").into());
        }
        if response["@type"] != "message"
            || response["id"] != message_id.0
            || response["chat_id"] != chat_id
        {
            return Err(format!("Unexpected response fetching message {message_id}").into());
        }
        Ok(response)
    }

    pub async fn resolve(&mut self, input: &str, item: Option<&str>) -> Result<Target> {
        let target = if is_link(input) {
            self.link(input).await?
        } else if TdlibDialogId::looks_like_id(input) {
            Target::Chat(input.parse::<TdlibDialogId>()?.0)
        } else {
            Target::Chat(
                self.username(input.strip_prefix('@').unwrap_or(input))
                    .await?,
            )
        };
        let Some(item) = item else { return Ok(target) };
        let Target::Chat(chat) = target else {
            return Err(
                "The link already identifies a message or story. Omit the extra ID or link".into(),
            );
        };
        if is_link(item) {
            let linked = self.link(item).await?;
            let linked_chat = match linked {
                Target::Message(ref message) => message.chat_id,
                Target::Story(id, _) => id,
                Target::Chat(_) => return Err("Expected a message or story link".into()),
            };
            if linked_chat != chat {
                return Err("The link belongs to a different chat".into());
            }
            Ok(linked)
        } else if let Some(id) = item.strip_prefix("story:") {
            Ok(Target::Story(
                chat,
                story_id(id.parse().map_err(|_| "Invalid story ID")?)?,
            ))
        } else {
            Ok(Target::Message(MessageTarget {
                chat_id: chat,
                id: item.parse()?,
                linked: None,
            }))
        }
    }
}

/// The main socket already receives new messages. Use a separate connection for
/// name lookups so that waiting for a reply cannot discard a matching update.
pub async fn listen_filters(
    path: &Path,
    account: Option<u32>,
    chats: &[String],
    senders: &[String],
) -> Result<(Vec<i64>, Vec<i64>)> {
    let mut ids = Vec::new();
    let mut lookup = None;
    for input in chats.iter().chain(senders) {
        if TdlibDialogId::looks_like_id(input) {
            ids.push(input.parse::<TdlibDialogId>()?.0);
        } else {
            if lookup.is_none() {
                let (rd, wr) = UnixStream::connect(path).await?.into_split();
                lookup = Some((BufReader::new(rd), BufWriter::new(wr)));
            }
            let (reader, writer) = lookup.as_mut().unwrap();
            let mut resolver = Resolver {
                reader,
                writer,
                account,
            };
            ids.push(resolver.resolve(input, None).await?.chat()?);
        }
    }
    let from = ids.split_off(chats.len());
    Ok((ids, from))
}
