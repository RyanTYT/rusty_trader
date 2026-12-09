//! Telegram Bot API transport. It moves text and knows nothing about alerts;
//! formatting decisions live in [`render`](crate::tg::render) and callers.

pub mod api;
pub mod render;
pub mod rich;

pub use api::Tg;
