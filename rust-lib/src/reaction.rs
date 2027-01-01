//! A reaction to a message: typed content that names the message in the
//! envelope's `in_reply_to`. Logos defines none, so the content type and its
//! payload are this module's.

use serde::{Deserialize, Serialize};

use crate::content::{self, Typed};

pub(crate) const CONTENT_TYPE: &str = "text/x-reaction";

/// Room for any emoji sequence, which a flag of a region can take 28 bytes for.
const MAX_EMOJI: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Reaction {
    /// The message it is on.
    pub message_id: String,
    pub payload: Payload,
}

/// What travels, as JSON.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Payload {
    pub emoji: String,
    /// Whether it is set, or taken back.
    pub on: bool,
    /// When its sender did, in milliseconds since the Unix epoch. The last one
    /// counts, in whatever order they arrive.
    pub at: u64,
}

/// Fails for what isn't one emoji: nothing keeps a word out, which shows as one.
pub(crate) fn validate(emoji: &str) -> Result<(), String> {
    if emoji.is_empty() || emoji.len() > MAX_EMOJI {
        return Err(format!("an emoji has 1 to {MAX_EMOJI} bytes"));
    }
    if emoji.chars().any(|c| c.is_control() || c.is_whitespace()) {
        return Err("an emoji holds no space or control character".into());
    }
    Ok(())
}

impl Reaction {
    /// The reaction `typed` is. `None` for other content, and for a reaction that
    /// can't be read.
    pub(crate) fn read(typed: &Typed) -> Option<Self> {
        if typed.content_type != CONTENT_TYPE {
            return None;
        }
        let payload: Payload = serde_json::from_slice(&typed.payload).ok()?;
        validate(&payload.emoji).ok()?;
        Some(Self {
            message_id: typed.in_reply_to.clone()?,
            payload,
        })
    }

    /// The body to send. An app that knows the envelope and not the content type
    /// shows the fallback: a line for each reaction, as an empty one would be a
    /// blank message.
    pub(crate) fn encode(&self) -> Result<Vec<u8>, String> {
        let Payload { emoji, on, .. } = &self.payload;
        let fallback = match on {
            true => format!("Reacted with {emoji}"),
            false => format!("Took back the reaction {emoji}"),
        };
        let typed = Typed {
            content_type: CONTENT_TYPE.to_owned(),
            payload: serde_json::to_vec(&self.payload).map_err(|e| e.to_string())?,
            fallback: Some(fallback),
            in_reply_to: Some(self.message_id.clone()),
        };
        content::encode(&typed, None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::content::Body;

    fn thumbs_up() -> Reaction {
        Reaction {
            message_id: "a1b2".into(),
            payload: Payload {
                emoji: "\u{1F44D}".into(),
                on: true,
                at: 42,
            },
        }
    }

    fn typed(reaction: &Reaction) -> Typed {
        match content::read(&reaction.encode().unwrap()) {
            Body::Typed(typed) => typed,
            text => panic!("a reaction read as {text:?}"),
        }
    }

    #[test]
    fn a_reaction_reads_back_as_sent() {
        let typed = typed(&thumbs_up());
        assert_eq!(Reaction::read(&typed), Some(thumbs_up()));
        assert_eq!(typed.fallback.as_deref(), Some("Reacted with \u{1F44D}"));
        let payload = r#"{"emoji":"👍","on":true,"at":42}"#;
        assert_eq!(typed.payload, payload.as_bytes());
    }

    #[test]
    fn what_is_no_reaction_is_not_read_as_one() {
        for broken in [
            Typed {
                content_type: "image/webp".into(),
                ..typed(&thumbs_up())
            },
            Typed {
                in_reply_to: None,
                ..typed(&thumbs_up())
            },
            Typed {
                payload: br#"{"emoji":"a b","on":true,"at":1}"#.to_vec(),
                ..typed(&thumbs_up())
            },
            Typed {
                payload: br#"{"on":true}"#.to_vec(),
                ..typed(&thumbs_up())
            },
        ] {
            assert_eq!(Reaction::read(&broken), None, "{broken:?}");
        }
    }

    #[test]
    fn an_emoji_is_short_and_visible() {
        for emoji in ["\u{1F44D}", "\u{2764}\u{FE0F}", "+1"] {
            assert!(validate(emoji).is_ok(), "{emoji}");
        }
        for emoji in ["", " ", "a\nb", &"x".repeat(MAX_EMOJI + 1)] {
            assert!(validate(emoji).is_err(), "{emoji}");
        }
    }
}
