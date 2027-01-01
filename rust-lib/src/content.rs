//! What a message body holds: text, or content of another type in libchat's
//! `message-types` envelope. Text goes out without an envelope, as Logos'
//! chat_module sends and expects it.

use message_types::{ContentId, Message, MessageContent, Timer};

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
#[derive(Debug, Clone, PartialEq, Eq)]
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
        ..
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

/// The timer that goes with a message that is to disappear.
pub(crate) fn timer(bytes: &[u8]) -> Option<Timer> {
    message_types::decode(bytes)
        .timer
        .filter(|timer| timer.seconds > 0)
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

/// The body to send for a text, which needs an envelope only for what goes with it:
/// the message it answers, and a timer.
///
/// # Errors
/// When `in_reply_to` is there and empty, or what has an envelope is too large.
pub(crate) fn encode_text(
    text: &str,
    in_reply_to: Option<&str>,
    timer: Option<Timer>,
) -> Result<Vec<u8>, String> {
    if in_reply_to == Some("") {
        return Err("a reply names the message it answers".into());
    }
    let in_reply_to = in_reply_to.map(ContentId::new);
    let body = match (timer, &in_reply_to) {
        (None, None) => return Ok(text.as_bytes().to_vec()),
        (None, Some(id)) => message_types::encode_reply(id, text),
        (Some(timer), id) => message_types::encode_timed(
            message_types::TEXT,
            text.as_bytes(),
            id.as_ref(),
            None,
            timer,
        ),
    };
    check_len(body.map_err(|e| e.to_string())?)
}

/// The body to send for `typed`, which disappears where there is a `timer`.
///
/// # Errors
/// When `typed` names no content type, or text, which goes out without an
/// envelope, or is too large.
pub(crate) fn encode(typed: &Typed, timer: Option<Timer>) -> Result<Vec<u8>, String> {
    match typed.content_type.as_str() {
        "" => return Err("the content type is empty".into()),
        message_types::TEXT => return Err("send text with send_message".into()),
        _ => {}
    }
    let (content_type, payload) = (&typed.content_type, &typed.payload);
    let in_reply_to = typed.in_reply_to.as_deref().map(ContentId::new);
    let (in_reply_to, fallback) = (in_reply_to.as_ref(), typed.fallback.as_deref());
    let body = match timer {
        None => message_types::encode_content(content_type, payload, in_reply_to, fallback),
        Some(timer) => {
            message_types::encode_timed(content_type, payload, in_reply_to, fallback, timer)
        }
    };
    check_len(body.map_err(|e| e.to_string())?)
}

/// The text `old` in other words: what it answers, and its timer, stay.
pub(crate) fn reworded(old: &[u8], text: &str) -> Vec<u8> {
    let in_reply_to = read_text(old).in_reply_to;
    let in_reply_to = in_reply_to.as_deref().filter(|id| !id.is_empty());
    encode_text(text, in_reply_to, timer(old)).unwrap_or_else(|_| text.as_bytes().to_vec())
}

/// What is left of a body once its author deleted it: what type it had, and its
/// timer.
pub(crate) fn emptied(old: &[u8]) -> Vec<u8> {
    let left = match read(old) {
        Body::Text(_) => encode_text("", None, timer(old)),
        Body::Typed(Typed { content_type, .. }) => encode(
            &Typed {
                content_type,
                payload: Vec::new(),
                fallback: None,
                in_reply_to: None,
            },
            timer(old),
        ),
    };
    left.unwrap_or_default()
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
        assert_eq!(read(&encode(&image(), None).unwrap()), Body::Typed(image()));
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
        let body = encode_text("hi raya", Some("a1b2"), None).unwrap();
        assert_eq!(read(&body), Body::Text(text));
        assert!(encode_text("hi raya", Some(""), None).is_err());
    }

    #[test]
    fn a_timer_goes_with_text_and_typed_content() {
        let hour = Timer {
            seconds: 3600,
            set_at: 42,
        };
        let text = encode_text("hi raya", None, Some(hour)).unwrap();
        assert_eq!(read_text(&text).text, "hi raya");
        let typed = encode(&image(), Some(hour)).unwrap();
        assert_eq!(read(&typed), Body::Typed(image()));
        assert_eq!([timer(&text), timer(&typed)], [Some(hour), Some(hour)]);

        assert_eq!(encode_text("hi raya", None, None).unwrap(), b"hi raya");
        let never = Timer { seconds: 0, ..hour };
        for body in [b"hi raya".to_vec(), encode(&image(), Some(never)).unwrap()] {
            assert_eq!(timer(&body), None);
        }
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
        assert!(encode(&sized(MAX_BODY - 200), None).is_ok());
        assert!(encode(&sized(MAX_BODY), None).is_err());
    }

    #[test]
    fn text_and_nameless_content_are_not_typed() {
        for content_type in ["", "text/plain"] {
            let typed = Typed {
                content_type: content_type.into(),
                ..image()
            };
            assert!(encode(&typed, None).is_err());
        }
    }
}
