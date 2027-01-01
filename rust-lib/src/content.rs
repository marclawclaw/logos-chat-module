//! What a message body holds: text, or content of another type in libchat's
//! `message-types` envelope. Text goes out without an envelope, as Logos'
//! chat_module sends and expects it.

use message_types::{ContentId, Message, MessageContent};

/// The largest body [`encode`] makes. delivery_module drops a message over
/// 150 KiB after it was accepted, and encryption adds to this.
const MAX_BODY: usize = 100_000;

/// A body as this module handles it.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Body {
    /// For `get_messages`.
    Text(Text),
    /// For `get_typed_messages`.
    Typed(Typed),
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Text {
    pub text: String,
    pub in_reply_to: Option<String>,
}

/// The envelope's fields.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Typed {
    pub content_type: String,
    pub payload: Vec<u8>,
    pub fallback: Option<String>,
    pub in_reply_to: Option<String>,
}

/// Reads any body.
pub(crate) fn read(bytes: &[u8]) -> Body {
    let Message {
        content,
        in_reply_to,
    } = message_types::decode(bytes);
    let in_reply_to = in_reply_to.map(|id| id.as_str().to_owned());
    match content {
        MessageContent::Unsupported {
            content_type,
            content,
            fallback,
        } => Body::Typed(Typed {
            content_type,
            payload: content,
            fallback,
            in_reply_to,
        }),
        content => Body::Text(Text {
            text: line(bytes, content),
            in_reply_to,
        }),
    }
}

/// Reads a body kept as text.
pub(crate) fn read_text(bytes: &[u8]) -> Text {
    match read(bytes) {
        Body::Text(text) => text,
        Body::Typed(Typed { in_reply_to, .. }) => Text {
            text: line(bytes, message_types::decode(bytes).content),
            in_reply_to,
        },
    }
}

/// A body as one line of chat. One in a newer envelope, or a broken one, is the
/// text that says so.
fn line(bytes: &[u8], content: MessageContent) -> String {
    match content {
        // Not in an envelope, so shown as Logos' chat_module shows it.
        MessageContent::Unrecognized => String::from_utf8_lossy(bytes).into_owned(),
        content => content.to_string(),
    }
}

/// The body to send for a text that answers the message `in_reply_to`.
pub(crate) fn encode_reply(text: &str, in_reply_to: &str) -> Result<Vec<u8>, String> {
    if in_reply_to.is_empty() {
        return Err("a reply names the message it answers".into());
    }
    let body = message_types::encode_reply(&ContentId::new(in_reply_to), text)
        .map_err(|e| e.to_string())?;
    check_len(body)
}

/// The body to send for `typed`.
///
/// # Errors
/// When `typed` names no content type, or text, which goes out without an
/// envelope, or is too large.
pub(crate) fn encode(typed: &Typed) -> Result<Vec<u8>, String> {
    match typed.content_type.as_str() {
        "" => return Err("the content type is empty".into()),
        message_types::TEXT => return Err("send text with send_message".into()),
        _ => {}
    }
    let body = message_types::encode_content(
        &typed.content_type,
        &typed.payload,
        typed.in_reply_to.as_deref().map(ContentId::new).as_ref(),
        typed.fallback.as_deref(),
    )
    .map_err(|e| e.to_string())?;
    check_len(body)
}

fn check_len(body: Vec<u8>) -> Result<Vec<u8>, String> {
    if body.len() > MAX_BODY {
        return Err(format!(
            "{} bytes is over the limit of {MAX_BODY}",
            body.len()
        ));
    }
    Ok(body)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn image() -> Typed {
        Typed {
            content_type: "image/webp".into(),
            payload: vec![0x00, 0xFF, 0xC7],
            fallback: Some("sent an image".into()),
            in_reply_to: Some("a1b2".into()),
        }
    }

    #[test]
    fn typed_content_reads_back_as_sent() {
        assert_eq!(read(&encode(&image()).unwrap()), Body::Typed(image()));
    }

    #[test]
    fn text_reads_the_same_with_and_without_an_envelope() {
        let text = Body::Text(Text {
            text: "hi raya".into(),
            in_reply_to: None,
        });
        assert_eq!(read(b"hi raya"), text);
        assert_eq!(read(&message_types::encode_text("hi raya").unwrap()), text);
    }

    #[test]
    fn a_reply_names_what_it_answers() {
        let text = Text {
            text: "hi raya".into(),
            in_reply_to: Some("a1b2".into()),
        };
        let body = encode_reply("hi raya", "a1b2").unwrap();
        assert_eq!(read(&body), Body::Text(text));
        assert!(encode_reply("hi raya", "").is_err());
    }

    #[test]
    fn what_cannot_be_read_is_text_that_says_so() {
        for (bytes, shown) in [
            (&[0xC7, 0x7E, 1, 0xFF][..], "[unreadable content]"),
            (
                &[0xC7, 0x7E, 2],
                "[message needs a newer build: content format v2]",
            ),
            (b"caf\xE9", "caf\u{FFFD}"),
        ] {
            assert_eq!(read_text(bytes).text, shown);
        }
    }

    #[test]
    fn what_delivery_would_drop_is_refused() {
        let sized = |len| Typed {
            payload: vec![0; len],
            ..image()
        };
        assert!(encode(&sized(MAX_BODY - 200)).is_ok());
        assert!(encode(&sized(MAX_BODY)).is_err());
    }

    #[test]
    fn text_and_nameless_content_are_not_typed() {
        for content_type in ["", "text/plain"] {
            let typed = Typed {
                content_type: content_type.into(),
                ..image()
            };
            assert!(encode(&typed).is_err());
        }
    }
}
