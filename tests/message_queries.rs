use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixListener;

struct Server {
    socket: PathBuf,
    requests: Arc<Mutex<Vec<Value>>>,
    dir: TempDir,
}

impl Server {
    fn run(&self, args: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_tdctl"))
            .arg("--socket")
            .arg(&self.socket)
            .arg("--config")
            .arg(self.dir.path().join("config.toml"))
            .env("TZ", "UTC")
            .args(args)
            .output()
            .unwrap()
    }

    fn requests(&self, kind: &str) -> Vec<Value> {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r["@type"] == kind)
            .cloned()
            .collect()
    }
}

fn missing() -> Value {
    json!({"@type": "error", "code": 404, "message": "Not Found"})
}

fn message(id: i64, date: i64) -> Value {
    json!({
        "@type": "message", "id": id << 20, "chat_id": 777, "date": date,
        "content": {"@type": "messageText", "text": {"text": format!("Message {id}")}}
    })
}

/// Exercise the real CLI/socket boundary with small, exclusive history pages.
async fn server(messages: Vec<Value>, reply: Value) -> Server {
    server_with_responses(messages, json!({"getRepliedMessage": reply})).await
}

async fn server_with_responses(messages: Vec<Value>, responses: Value) -> Server {
    let dir = TempDir::new().unwrap();
    let socket = dir.path().join("tdctl.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let recorded = requests.clone();
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let messages = messages.clone();
            let responses = responses.clone();
            let recorded = recorded.clone();
            tokio::spawn(async move {
                let (rd, mut wr) = stream.into_split();
                let mut reader = BufReader::new(rd);
                let mut line = String::new();
                loop {
                    line.clear();
                    if reader.read_line(&mut line).await.unwrap() == 0 {
                        break;
                    }
                    let envelope: Value = serde_json::from_str(&line).unwrap();
                    let request = &envelope["payload"];
                    recorded.lock().unwrap().push(request.clone());
                    let mut response = match request["@type"].as_str().unwrap() {
                        "getMessage" => messages
                            .iter()
                            .find(|m| m["id"] == request["message_id"])
                            .cloned()
                            .unwrap_or_else(missing),
                        "getChatMessageByDate" => messages
                            .iter()
                            .find(|m| m["date"].as_i64() <= request["date"].as_i64())
                            .cloned()
                            .unwrap_or_else(missing),
                        "getChatHistory" => {
                            let from = request["from_message_id"].as_i64().unwrap();
                            let limit = request["limit"].as_u64().unwrap() as usize;
                            let page: Vec<_> = messages
                                .iter()
                                .filter(|m| from == 0 || m["id"].as_i64().unwrap() < from)
                                .take(limit.min(2))
                                .cloned()
                                .collect();
                            json!({"@type": "messages", "messages": page})
                        }
                        "viewMessages" | "addMessageReaction" | "removeMessageReaction" => {
                            json!({"@type": "ok"})
                        }
                        "sendMessage" => json!({"@type": "message", "id": 100_i64 << 20}),
                        method => responses.get(method).cloned().unwrap_or_else(missing),
                    };
                    response["@extra"] = request["@extra"].clone();
                    let response = json!({"type": "tdlib", "payload": response});
                    wr.write_all(serde_json::to_string(&response).unwrap().as_bytes())
                        .await
                        .unwrap();
                    wr.write_all(b"\n").await.unwrap();
                    wr.flush().await.unwrap();
                }
            });
        }
    });
    Server {
        socket,
        requests,
        dir,
    }
}

fn success(output: &Output) {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn rows(output: &Output) -> Vec<Value> {
    success(output);
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn shared_story() -> Value {
    json!({
        "@type": "message", "id": 42_i64 << 20, "chat_id": 777,
        "content": {
            "@type": "messageStory", "story_poster_chat_id": -1001234567890_i64,
            "story_id": 17, "via_mention": false
        }
    })
}

async fn story_server(content: Value) -> (Server, TempDir) {
    let cache = TempDir::new().unwrap();
    let file = cache.path().join("media");
    std::fs::write(&file, b"media").unwrap();
    let responses = json!({
        "getInternalLinkType": {
            "@type": "internalLinkTypeStory", "story_poster_username": "example", "story_id": 17
        },
        "searchPublicChat": {"@type": "chat", "id": -1001234567890_i64},
        "getStory": {
            "@type": "story", "poster_chat_id": -1001234567890_i64, "id": 17,
            "content": content
        },
        "downloadFile": {
            "@type": "file", "id": 52, "size": 5,
            "local": {"is_downloading_completed": true, "path": file}
        }
    });
    let server = server_with_responses(vec![shared_story()], responses).await;
    (server, cache)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_story_uses_poster_and_unshifted_id_but_reads_only_the_message() {
    let (server, _cache) = story_server(json!({
        "@type": "storyContentVideo",
        "video": {"video": {"id": 52}, "thumbnail": {"file": {"id": 13}}},
        "alternative_video": {"video": {"id": 51}}
    }))
    .await;
    let output = server.run(&["download", "777", "42", "--mark-read", "-o", "-"]);
    success(&output);
    assert_eq!(output.stdout, b"media");
    let requests = server.requests.lock().unwrap();
    assert_eq!(
        requests
            .iter()
            .map(|r| r["@type"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["getMessage", "getStory", "downloadFile", "viewMessages"]
    );
    assert_eq!(requests[1]["story_poster_chat_id"], -1001234567890_i64);
    assert!(requests[1].get("chat_id").is_none());
    assert_eq!(requests[1]["story_id"], 17);
    assert_eq!(requests[1]["only_local"], false);
    assert_eq!(requests[2]["file_id"], 52);
    assert_eq!(requests[3]["chat_id"], 777);
    assert_eq!(requests[3]["message_ids"], json!([42_i64 << 20]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn story_link_downloads_largest_photo_without_opening_or_marking_read() {
    let (server, _cache) = story_server(json!({
        "@type": "storyContentPhoto", "photo": {"sizes": [
            {"width": 720, "height": 1280, "photo": {"id": 52}},
            {"width": 150, "height": 150, "photo": {"id": 11}}
        ]}
    }))
    .await;
    let link = "https://t.me/example/s/17";
    let dir = server.dir.path();
    let output = server.run(&["download", link, "-o", dir.to_str().unwrap()]);
    success(&output);
    let path = dir.join("story_-1001234567890_17.jpg");
    assert_eq!(std::fs::read(&path).unwrap(), b"media");
    assert_eq!(
        String::from_utf8(output.stdout).unwrap().trim(),
        path.to_str().unwrap()
    );
    assert_eq!(server.requests("getInternalLinkType")[0]["link"], link);
    assert_eq!(
        server.requests("searchPublicChat")[0]["username"],
        "example"
    );
    assert_eq!(
        server.requests("getStory")[0]["story_poster_chat_id"],
        -1001234567890_i64
    );
    assert_eq!(server.requests("getStory")[0]["story_id"], 17);
    assert_eq!(server.requests("downloadFile")[0]["file_id"], 52);
    assert_eq!(server.requests.lock().unwrap().len(), 4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_story_falls_back_to_alternative_video_and_respects_no_mark_read() {
    let (server, _cache) = story_server(json!({
        "@type": "storyContentVideo", "alternative_video": {"video": {"id": 52}}
    }))
    .await;
    let output = server.run(&["download", "777", "tdlib:44040192", "--no-mark-read"]);
    success(&output);
    assert_eq!(server.requests("downloadFile")[0]["file_id"], 52);
    assert!(server.requests("viewMessages").is_empty());
    assert!(server.requests("openStory").is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unavailable_or_wrong_stories_never_download_or_mark_read() {
    for (story, reason) in [
        (missing(), "may have expired"),
        (
            json!({"@type": "error", "code": 400, "message": "CHANNEL_PRIVATE"}),
            "CHANNEL_PRIVATE",
        ),
        (
            json!({"@type": "story", "poster_chat_id": 777, "id": 17,
                "content": {"@type": "storyContentVideo", "video": {"video": {"id": 52}}}}),
            "Unexpected response",
        ),
        (
            json!({"@type": "story", "poster_chat_id": -1001234567890_i64, "id": 17,
                "content": {"@type": "storyContentLive"}}),
            "storyContentLive",
        ),
        (
            json!({"@type": "story", "poster_chat_id": -1001234567890_i64, "id": 17,
                "content": {"@type": "storyContentVideo", "video": {"thumbnail": {"file": {"id": 13}}}}}),
            "no downloadable media",
        ),
    ] {
        let server = server_with_responses(vec![shared_story()], json!({"getStory": story})).await;
        let output = server.run(&["download", "777", "42", "--mark-read", "-o", "-"]);
        assert!(!output.status.success());
        assert!(output.stdout.is_empty());
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.contains(reason), "{error}");
        assert_eq!(server.requests.lock().unwrap().len(), 2);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn malformed_story_references_and_non_story_links_stop_before_lookup() {
    let mut message = shared_story();
    message["content"]["story_poster_chat_id"] = Value::Null;
    let server = server_with_responses(
        vec![message],
        json!({"getInternalLinkType": {"@type": "internalLinkTypeMessage"}}),
    )
    .await;
    let output = server.run(&["download", "777", "42"]);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("story poster chat ID"));
    let output = server.run(&["download", "https://t.me/example/17"]);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("story link"));
    assert!(server.requests("getStory").is_empty());
    assert!(server.requests("downloadFile").is_empty());
    assert!(server.requests("viewMessages").is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exact_message_and_cross_chat_reply_include_media_and_both_ids() {
    let mut source = message(42, 1_796_083_200);
    source["reply_to"] = json!({
        "@type": "messageReplyToMessage", "chat_id": 888, "message_id": 7_i64 << 20
    });
    let reply = json!({
        "@type": "message", "chat_id": 888, "id": 7_i64 << 20,
        "date": 1_796_000_000,
        "content": {"@type": "messageAudio", "audio": {
            "title": "Fahkeet", "performer": "Light Club", "duration": 166
        }}
    });
    let server = server(vec![source], reply).await;
    for id in ["42", "44040192", "mtp:42", "tdlib:44040192"] {
        let output = server.run(&[
            "get-message",
            "777",
            id,
            "--with-reply",
            "--json",
            "--no-mark-read",
        ]);
        let result = &rows(&output)[0];
        assert_eq!(result["id"], 42_i64 << 20);
        assert_eq!(result["mtp_id"], 42);
        assert_eq!(result["tdlib_id"], 42_i64 << 20);
        assert_eq!(result["reply_to"]["mtp_message_id"], 7);
        assert_eq!(result["replied_to_message"]["chat_id"], 888);
        assert_eq!(result["replied_to_message"]["mtp_id"], 7);
        assert_eq!(
            result["replied_to_message"]["content"]["audio"]["performer"],
            "Light Club"
        );
        assert!(result["reply_error"].is_null());
    }
    assert!(server.requests("viewMessages").is_empty());
    assert!(
        server
            .requests("getRepliedMessage")
            .iter()
            .all(|r| r["message_id"] == 42_i64 << 20)
    );

    let output = server.run(&["get-message", "777", "42", "--with-reply", "--mark-read"]);
    success(&output);
    assert!(String::from_utf8_lossy(&output.stdout).contains("Light Club — Fahkeet"));
    let viewed = server.requests("viewMessages");
    assert_eq!(viewed[0]["chat_id"], 777);
    assert_eq!(viewed[0]["message_ids"], json!([42_i64 << 20]));
    assert_eq!(viewed[1]["chat_id"], 888);
    assert_eq!(viewed[1]["message_ids"], json!([7_i64 << 20]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unavailable_reply_is_explicit_and_does_not_hide_the_original() {
    let mut source = message(42, 1_796_083_200);
    source["reply_to"] = json!({"@type": "messageReplyToMessage", "message_id": 7_i64 << 20});
    let server = server(vec![source], missing()).await;
    let output = server.run(&[
        "get-message",
        "777",
        "42",
        "--with-reply",
        "--json",
        "--no-mark-read",
    ]);
    let result = &rows(&output)[0];
    assert_eq!(result["mtp_id"], 42);
    assert!(result["replied_to_message"].is_null());
    assert_eq!(result["reply_error"]["code"], 404);
    assert!(String::from_utf8_lossy(&output.stderr).contains("replied-to message unavailable"));

    let missing = server.run(&["get-message", "777", "43", "--json", "--no-mark-read"]);
    assert!(!missing.status.success());
    assert!(missing.stdout.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn plain_message_needs_no_reply_lookup_and_respects_config() {
    let server = server(vec![message(42, 1_796_083_200)], missing()).await;
    std::fs::write(
        server.dir.path().join("config.toml"),
        "[get-message]\nmark_read = false\n",
    )
    .unwrap();
    let output = server.run(&["get-message", "777", "42", "--with-reply", "--json"]);
    let result = &rows(&output)[0];
    assert!(result["replied_to_message"].is_null());
    assert!(result["reply_error"].is_null());
    assert!(server.requests("getRepliedMessage").is_empty());
    assert!(server.requests("viewMessages").is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn message_ids_are_consistent_for_history_sends_and_reactions() {
    let server = server(vec![message(41, 1_796_083_200)], missing()).await;
    for (input, raw) in [
        ("42", 42_i64 << 20),
        ("44040192", 42_i64 << 20),
        ("mtp:1048576", 1_i64 << 40),
        ("tdlib:123", 123),
    ] {
        success(&server.run(&[
            "get-history",
            "777",
            "--from",
            input,
            "--limit",
            "1",
            "--json",
            "--no-mark-read",
        ]));
        assert_eq!(
            server.requests("getChatHistory").last().unwrap()["from_message_id"],
            raw
        );
        success(&server.run(&[
            "send-message",
            "777",
            "hello",
            "--reply-to",
            input,
            "--no-wait",
        ]));
        assert_eq!(
            server.requests("sendMessage").last().unwrap()["reply_to"]["message_id"],
            raw
        );
        success(&server.run(&["reaction", "add", "777", input, "👍"]));
        assert_eq!(
            server.requests("addMessageReaction").last().unwrap()["message_id"],
            raw
        );
    }
}

const DAY: i64 = 1_796_083_200;

fn dated_messages() -> Vec<Value> {
    [
        (6, DAY + 86400),
        (5, DAY + 86399),
        (4, DAY + 3600),
        (3, DAY),
        (2, DAY - 1),
        (1, DAY - 86400),
    ]
    .into_iter()
    .map(|(id, date)| message(id, date))
    .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn date_range_includes_anchor_and_both_boundaries_but_no_outside_rows() {
    let server = server(dated_messages(), missing()).await;
    let output = server.run(&[
        "get-history",
        "777",
        "--after",
        "2026-12-01",
        "--before",
        "2026-12-01",
        "--json",
        "--mark-read",
    ]);
    let messages = rows(&output);
    assert_eq!(
        messages
            .iter()
            .map(|m| m["mtp_id"].as_i64().unwrap())
            .collect::<Vec<_>>(),
        [5, 4, 3]
    );
    assert_eq!(
        server.requests("viewMessages")[0]["message_ids"],
        json!([5_i64 << 20, 4_i64 << 20, 3_i64 << 20])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_cursor_still_filters_upper_bound_and_limit_counts_matching_rows() {
    let server = server(dated_messages(), missing()).await;
    let output = server.run(&[
        "get-history",
        "777",
        "--from",
        "7",
        "--after",
        "2026-12-01",
        "--before",
        "2026-12-01",
        "--limit",
        "2",
        "--json",
        "--no-mark-read",
    ]);
    let messages = rows(&output);
    assert_eq!(
        messages
            .iter()
            .map(|m| m["mtp_id"].as_i64().unwrap())
            .collect::<Vec<_>>(),
        [5, 4]
    );
    assert!(server.requests("getChatMessageByDate").is_empty());
    assert!(server.requests("viewMessages").is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn empty_and_reversed_date_ranges_do_not_leak_history() {
    let server = server(dated_messages(), missing()).await;
    let output = server.run(&[
        "get-history",
        "777",
        "--before",
        "2020-01-01",
        "--json",
        "--mark-read",
    ]);
    assert!(rows(&output).is_empty());
    assert!(server.requests("getChatHistory").is_empty());
    assert!(server.requests("viewMessages").is_empty());
    let output = server.run(&[
        "get-history",
        "777",
        "--after",
        "2026-12-02",
        "--before",
        "2026-12-01",
    ]);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("--after must not be later"));
}
