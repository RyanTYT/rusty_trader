//! Thin wrapper over the Bot API endpoints this bot uses. No dispatcher, no
//! framework: `getUpdates` is a long poll and the rest are one-shot calls.

use std::fmt;
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use reqwest::Client;
use serde::Deserialize;
use serde_json::json;

use crate::tg::rich;

/// Telegram answered `ok:false`. Distinct from transport errors so callers can
/// fall back to a plain message without risking a duplicate send.
#[derive(Debug)]
pub struct Rejected {
    method: String,
    description: String,
}

impl fmt::Display for Rejected {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "telegram {}: {}", self.method, self.description)
    }
}

impl std::error::Error for Rejected {}

fn rejected(error: &anyhow::Error) -> bool {
    error.downcast_ref::<Rejected>().is_some()
}

fn keyboard(rows: &[Vec<(&str, &str)>]) -> serde_json::Value {
    json!({
        "inline_keyboard": rows
            .iter()
            .map(|row| {
                row.iter()
                    .map(|(text, data)| json!({ "text": text, "callback_data": data }))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>(),
    })
}

#[derive(Clone)]
pub struct Tg {
    http: Client,
    token: String,
    /// Bot API root; overridable so a smoke test can point at a mock.
    base: String,
}

#[derive(Debug, Deserialize)]
pub struct Update {
    pub update_id: i64,
    pub message: Option<Message>,
    pub callback_query: Option<CallbackQuery>,
}

#[derive(Debug, Deserialize)]
pub struct CallbackQuery {
    pub id: String,
    pub data: Option<String>,
    /// Present for presses on an inline keyboard; needed to edit in place.
    pub message: Option<Message>,
}

#[derive(Debug, Deserialize)]
pub struct Message {
    #[allow(dead_code)]
    pub message_id: i64,
    pub chat: Chat,
    pub text: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct Chat {
    pub id: i64,
    /// "private", "group", "supergroup" or "channel".
    #[serde(rename = "type", default)]
    pub kind: String,
}

#[derive(Deserialize)]
struct Envelope {
    ok: bool,
    result: Option<serde_json::Value>,
    description: Option<String>,
    parameters: Option<Parameters>,
}

#[derive(Deserialize)]
struct Parameters {
    retry_after: Option<u64>,
}

impl Tg {
    pub fn new(token: String, base: String) -> Self {
        let http = Client::builder()
            .timeout(Duration::from_secs(40))
            .build()
            .expect("reqwest client");
        Self {
            http,
            token,
            base,
        }
    }

    fn endpoint(&self, method: &str) -> String {
        format!("{}/bot{}/{}", self.base, self.token, method)
    }

    /// One POST, with a single retry when Telegram answers 429.
    async fn call(&self, method: &str, body: serde_json::Value) -> Result<serde_json::Value> {
        let mut attempt = 0;
        loop {
            attempt += 1;
            let resp = self
                .http
                .post(self.endpoint(method))
                .json(&body)
                .send()
                .await
                .with_context(|| format!("POST {method}"))?;
            let status = resp.status();
            let env: Envelope = resp
                .json()
                .await
                .with_context(|| format!("decoding {method} response"))?;

            if env.ok {
                return Ok(env.result.unwrap_or(serde_json::Value::Null));
            }

            let description = env.description.unwrap_or_else(|| "unknown error".to_string());
            if status.as_u16() == 429 && attempt == 1 {
                let wait = env
                    .parameters
                    .and_then(|p| p.retry_after)
                    .unwrap_or(3)
                    .min(30);
                tracing::warn!(method, wait, "telegram rate limited, backing off");
                tokio::time::sleep(Duration::from_secs(wait)).await;
                continue;
            }
            return Err(anyhow::Error::new(Rejected {
                method: method.to_string(),
                description,
            }));
        }
    }

    /// Long poll. `offset = last_update_id + 1` acknowledges everything before.
    pub async fn get_updates(&self, offset: i64, timeout_secs: u32) -> Result<Vec<Update>> {
        let body = json!({
            "offset": offset,
            "timeout": timeout_secs,
            "allowed_updates": ["message", "callback_query"],
        });
        let result = self.call("getUpdates", body).await?;
        serde_json::from_value(result).context("decoding getUpdates")
    }

    /// Publish the command menu Telegram shows behind the "/" button.
    pub async fn set_my_commands(&self, commands: &[(&str, &str)]) -> Result<()> {
        let body = json!({
            "commands": commands
                .iter()
                .map(|(command, description)| json!({
                    "command": command,
                    "description": description,
                }))
                .collect::<Vec<_>>(),
        });
        self.call("setMyCommands", body).await?;
        Ok(())
    }

    /// Stop the spinner on an inline-button press.
    pub async fn answer_callback(&self, id: &str) -> Result<()> {
        self.call("answerCallbackQuery", json!({ "callback_query_id": id }))
            .await?;
        Ok(())
    }

    /// Send with an inline keyboard: one outer row per vector.
    pub async fn send_keyboard(
        &self,
        chat_id: i64,
        html: &str,
        rows: &[Vec<(&str, &str)>],
        silent: bool,
    ) -> Result<i64> {
        let body = json!({
            "chat_id": chat_id,
            "text": html,
            "parse_mode": "HTML",
            "disable_web_page_preview": true,
            "disable_notification": silent,
            "reply_markup": keyboard(rows),
        });
        let result = self.call("sendMessage", body).await?;
        result
            .get("message_id")
            .and_then(|v| v.as_i64())
            .ok_or_else(|| anyhow!("sendMessage: response has no message_id"))
    }

    /// Send an HTML-formatted message; returns its message id.
    pub async fn send(&self, chat_id: i64, html: &str, silent: bool) -> Result<i64> {
        let body = json!({
            "chat_id": chat_id,
            "text": html,
            "parse_mode": "HTML",
            "disable_web_page_preview": true,
            "disable_notification": silent,
        });
        let result = self.call("sendMessage", body).await?;
        let id = result
            .get("message_id")
            .and_then(|v| v.as_i64())
            .ok_or_else(|| anyhow!("sendMessage: response has no message_id"))?;
        Ok(id)
    }

    /// Edit in place. "message is not modified" counts as success.
    /// Edit a message and replace its inline keyboard (used by `/account`'s
    /// top-5 / full toggle).
    pub async fn edit_keyboard(
        &self,
        chat_id: i64,
        message_id: i64,
        html: &str,
        rows: &[Vec<(&str, &str)>],
    ) -> Result<()> {
        let body = json!({
            "chat_id": chat_id,
            "message_id": message_id,
            "text": html,
            "parse_mode": "HTML",
            "disable_web_page_preview": true,
            "reply_markup": keyboard(rows),
        });
        match self.call("editMessageText", body).await {
            Ok(_) => Ok(()),
            Err(e) if e.to_string().contains("message is not modified") => Ok(()),
            Err(e) => Err(e),
        }
    }

    pub async fn edit(&self, chat_id: i64, message_id: i64, html: &str) -> Result<()> {
        let body = json!({
            "chat_id": chat_id,
            "message_id": message_id,
            "text": html,
            "parse_mode": "HTML",
            "disable_web_page_preview": true,
        });
        match self.call("editMessageText", body).await {
            Ok(_) => Ok(()),
            Err(e) if e.to_string().contains("message is not modified") => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// Send a rich message (Bot API 10.1). A rejected rich payload falls back to
    /// the same content flattened into `<pre>`; transport errors do not retry,
    /// so a timeout can never produce two messages.
    pub async fn send_rich(
        &self,
        chat_id: i64,
        html: &str,
        rows: &[Vec<(&str, &str)>],
        silent: bool,
    ) -> Result<i64> {
        let mut body = json!({
            "chat_id": chat_id,
            "rich_message": { "html": html },
            "disable_notification": silent,
        });
        if !rows.is_empty() {
            body["reply_markup"] = keyboard(rows);
        }
        match self.call("sendRichMessage", body).await {
            Ok(result) => result
                .get("message_id")
                .and_then(|v| v.as_i64())
                .ok_or_else(|| anyhow!("sendRichMessage: response has no message_id")),
            Err(e) if rejected(&e) => {
                tracing::warn!("sendRichMessage rejected ({e}); sending plain text");
                let plain = rich::plain_block(html);
                self.send_keyboard(chat_id, &plain, rows, silent).await
            }
            Err(e) => Err(e),
        }
    }

    /// Edit a rich message in place, with the same rejection-only fallback.
    pub async fn edit_rich(
        &self,
        chat_id: i64,
        message_id: i64,
        html: &str,
        rows: &[Vec<(&str, &str)>],
    ) -> Result<()> {
        let mut body = json!({
            "chat_id": chat_id,
            "message_id": message_id,
            "rich_message": { "html": html },
        });
        if !rows.is_empty() {
            body["reply_markup"] = keyboard(rows);
        }
        match self.call("editMessageText", body).await {
            Ok(_) => Ok(()),
            Err(e) if e.to_string().contains("message is not modified") => Ok(()),
            Err(e) if rejected(&e) => {
                tracing::warn!("rich edit rejected ({e}); editing as plain text");
                let plain = rich::plain_block(html);
                self.edit_keyboard(chat_id, message_id, &plain, rows).await
            }
            Err(e) => Err(e),
        }
    }

    /// Delete a message; missing or too old is fine.
    #[allow(dead_code)]
    pub async fn delete(&self, chat_id: i64, message_id: i64) -> Result<()> {
        let body = json!({ "chat_id": chat_id, "message_id": message_id });
        match self.call("deleteMessage", body).await {
            Ok(_) => Ok(()),
            Err(e) => {
                tracing::debug!(message_id, "deleteMessage failed: {e:#}");
                Ok(())
            }
        }
    }

    /// Pin the incident message so it stays above metric chatter.
    pub async fn pin(&self, chat_id: i64, message_id: i64) -> Result<()> {
        let body = json!({
            "chat_id": chat_id,
            "message_id": message_id,
            "disable_notification": true,
        });
        if let Err(e) = self.call("pinChatMessage", body).await {
            tracing::debug!(message_id, "pinChatMessage failed: {e:#}");
        }
        Ok(())
    }

    #[allow(dead_code)]
    pub async fn unpin(&self, chat_id: i64, message_id: i64) -> Result<()> {
        let body = json!({ "chat_id": chat_id, "message_id": message_id });
        if let Err(e) = self.call("unpinChatMessage", body).await {
            tracing::debug!(message_id, "unpinChatMessage failed: {e:#}");
        }
        Ok(())
    }

    /// Bot identity, used by `/health` as a transport check.
    pub async fn me(&self) -> Result<String> {
        let result = self.call("getMe", json!({})).await?;
        Ok(result
            .get("username")
            .and_then(|v| v.as_str())
            .unwrap_or("unknown")
            .to_string())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use axum::extract::{OriginalUri, State};
    use axum::{Json, Router};
    use serde_json::json;

    use super::Tg;

    struct Mock {
        seen: Mutex<Vec<serde_json::Value>>,
        reject_rich: bool,
    }

    async fn handler(
        OriginalUri(uri): OriginalUri,
        State(mock): State<std::sync::Arc<Mock>>,
        Json(body): Json<serde_json::Value>,
    ) -> Json<serde_json::Value> {
        let method = uri
            .path()
            .rsplit('/')
            .next()
            .unwrap_or_default()
            .to_string();
        let reject = mock.reject_rich && body.get("rich_message").is_some();
        mock.seen
            .lock()
            .unwrap()
            .push(json!({ "method": method, "body": body }));
        if reject {
            Json(json!({ "ok": false, "description": "BUTTON_DATA_INVALID" }))
        } else {
            Json(json!({ "ok": true, "result": { "message_id": 42 } }))
        }
    }

    async fn mock(reject_rich: bool) -> (String, std::sync::Arc<Mock>) {
        let mock = std::sync::Arc::new(Mock {
            seen: Mutex::new(Vec::new()),
            reject_rich,
        });
        let app = Router::new()
            .fallback(handler)
            .with_state(mock.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        (format!("http://{addr}"), mock)
    }

    fn sample() -> String {
        crate::tg::rich::table(
            &["Symbol", "SGD"],
            &[vec!["AAPL".into(), "10.00".into()]],
            &[crate::tg::rich::Align::Left, crate::tg::rich::Align::Right],
            Some("positions"),
            true,
        )
    }

    #[tokio::test]
    async fn send_rich_posts_the_html_table() {
        let (base, mock) = mock(false).await;
        let tg = Tg::new("T".into(), base);
        let id = tg.send_rich(7, &sample(), &[], false).await.unwrap();
        assert_eq!(id, 42);

        let seen = mock.seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0]["method"], "sendRichMessage");
        let html = seen[0]["body"]["rich_message"]["html"].as_str().unwrap();
        assert!(html.contains("<table bordered striped compact>"), "{html}");
        assert!(html.contains("<caption>positions</caption>"));
    }

    #[tokio::test]
    async fn rejected_rich_send_falls_back_to_plain_text_once() {
        let (base, mock) = mock(true).await;
        let tg = Tg::new("T".into(), base);
        let id = tg.send_rich(7, &sample(), &[], false).await.unwrap();
        assert_eq!(id, 42);

        let seen = mock.seen.lock().unwrap();
        assert_eq!(seen.len(), 2, "{seen:#?}");
        assert_eq!(seen[0]["method"], "sendRichMessage");
        assert_eq!(seen[1]["method"], "sendMessage");
        let text = seen[1]["body"]["text"].as_str().unwrap();
        assert!(text.starts_with("<pre>"), "{text}");
        assert!(text.contains("AAPL"), "{text}");
        assert!(!text.contains("<table"), "{text}");
    }

    #[tokio::test]
    async fn edit_rich_falls_back_to_plain_edit() {
        let (base, mock) = mock(true).await;
        let tg = Tg::new("T".into(), base);
        tg.edit_rich(7, 3, &sample(), &[]).await.unwrap();

        let seen = mock.seen.lock().unwrap();
        assert_eq!(seen.len(), 2, "{seen:#?}");
        assert_eq!(seen[0]["method"], "editMessageText");
        assert!(seen[0]["body"]["rich_message"]["html"].is_string());
        assert_eq!(seen[1]["method"], "editMessageText");
        assert!(seen[1]["body"]["text"].as_str().unwrap().starts_with("<pre>"));
        assert_eq!(seen[1]["body"]["message_id"], 3);
    }
}
