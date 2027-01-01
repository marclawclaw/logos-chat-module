//! Payloads in parts, for the mix network.
//!
//! One mix packet carries about 3 KB, and what opens a conversation is larger:
//! the invite and the commit of a direct conversation are 5.5 KB each, and both
//! grow by about 2.5 KB with every member of a group. So a payload that does
//! not fit is published as several messages on its own topic, and put together
//! again on arrival. Each message is
//!
//! ```text
//! MARK        5 bytes   00 'm' 'i' 'x' 01
//! payload id  16 bytes  the start of the payload's SHA-256
//! index       1 byte    from 0
//! count       1 byte    how many parts there are
//! chunk       the rest
//! ```
//!
//! This deviates from the chat protocol, and only a client that knows it can
//! read such a payload. No protobuf message starts with a zero byte, so any
//! other client drops the parts as malformed. A payload that fits is published
//! as the protocol has it.

use std::collections::VecDeque;

use logos_generic_chat::{DeliveryInfo, DeliveryMsgId, InboundPayload};
use sha2::{Digest, Sha256};

const MARK: [u8; 5] = *b"\0mix\x01";
const ID_LEN: usize = 16;
const HEADER_LEN: usize = MARK.len() + ID_LEN + 2;

/// The largest payload published as one mix message. logos-delivery refuses a
/// lightpush request over 3,205 bytes, which besides the payload holds 90 bytes
/// for the topics and the timestamp and, on a network with RLN, a proof of some
/// 300 bytes.
pub(crate) const MAX_MESSAGE: usize = 2_600;
const MAX_CHUNK: usize = MAX_MESSAGE - HEADER_LEN;

/// The most parts of one payload. logos-delivery refuses a send while 50 are
/// under way.
const MAX_PARTS: usize = 40;

/// The largest message text that is sent through the mix network only.
pub(crate) const MAX_TEXT: usize = 16 * 1024;

/// How many payloads may wait for their missing parts.
const MAX_INCOMPLETE: usize = 64;

/// The bytes of one delivery id (a message hash).
pub(crate) const DELIVERY_ID_LEN: usize = 32;

/// `data` as the messages that carry it: itself when it fits in one.
///
/// # Errors
/// When it does not fit in [`MAX_PARTS`].
pub(crate) fn split(data: Vec<u8>) -> Result<Vec<Vec<u8>>, String> {
    if data.len() <= MAX_MESSAGE {
        return Ok(vec![data]);
    }
    let count = data.len().div_ceil(MAX_CHUNK);
    if count > MAX_PARTS {
        return Err(format!(
            "too large for the mix network: {} bytes, the limit is {}",
            data.len(),
            MAX_PARTS * MAX_CHUNK
        ));
    }
    let id = payload_id(&data);
    Ok(data
        .chunks(MAX_CHUNK)
        .enumerate()
        .map(|(index, chunk)| {
            let mut message = Vec::with_capacity(HEADER_LEN + chunk.len());
            message.extend_from_slice(&MARK);
            message.extend_from_slice(&id);
            message.extend_from_slice(&[index as u8, count as u8]);
            message.extend_from_slice(chunk);
            message
        })
        .collect())
}

fn payload_id(data: &[u8]) -> [u8; ID_LEN] {
    let mut id = [0; ID_LEN];
    id.copy_from_slice(&Sha256::digest(data)[..ID_LEN]);
    id
}

/// The delivery id of a payload published in parts: those of its parts, in
/// order. libchat keeps an id as opaque bytes and asks Store for it, so a
/// member that missed the payload can fetch every part.
pub(crate) fn join_ids(
    ids: impl IntoIterator<Item = Option<DeliveryInfo>>,
) -> Option<DeliveryInfo> {
    let ids: Option<Vec<DeliveryInfo>> = ids.into_iter().collect();
    let bytes: Vec<u8> = ids?
        .iter()
        .flat_map(|info| info.delivery_msg_id.as_bytes())
        .copied()
        .collect();
    Some(DeliveryInfo {
        delivery_msg_id: DeliveryMsgId::from(bytes),
    })
}

#[derive(Debug)]
struct Part {
    id: [u8; ID_LEN],
    index: usize,
    count: usize,
    payload: InboundPayload,
}

impl Part {
    /// Reads a message [`split`] made, or gives back one that is a payload of
    /// its own. `Err(None)` for a malformed part.
    fn read(payload: InboundPayload) -> Result<Self, Option<InboundPayload>> {
        if !payload.data.starts_with(&MARK) {
            return Err(Some(payload));
        }
        let header = payload.data.get(MARK.len()..HEADER_LEN).ok_or(None)?;
        let (id, place) = header.split_at(ID_LEN);
        let (index, count) = (usize::from(place[0]), usize::from(place[1]));
        if index >= count || count > MAX_PARTS || payload.data.len() > MAX_MESSAGE {
            return Err(None);
        }
        Ok(Self {
            id: id.try_into().map_err(|_| None)?,
            index,
            count,
            payload,
        })
    }

    fn chunk(&self) -> &[u8] {
        &self.payload.data[HEADER_LEN..]
    }
}

/// Puts payloads that arrive in parts together, whatever order the parts come
/// in.
#[derive(Debug, Default)]
pub(crate) struct Joiner {
    /// The parts held of each incomplete payload, oldest payload first.
    incomplete: VecDeque<Vec<Part>>,
}

impl Joiner {
    /// Takes a message from the network. Returns the payload it is or
    /// completes.
    pub(crate) fn take(&mut self, message: InboundPayload) -> Option<InboundPayload> {
        let part = match Part::read(message) {
            Ok(part) => part,
            Err(Some(whole)) => return Some(whole),
            Err(None) => {
                tracing::warn!("inbound: dropped a malformed part of a payload");
                return None;
            }
        };
        let (id, count) = (part.id, part.count);
        let at = match self
            .incomplete
            .iter()
            .position(|held| held[0].id == id && held[0].count == count)
        {
            Some(at) => at,
            None => {
                if self.incomplete.len() == MAX_INCOMPLETE {
                    self.incomplete.pop_front();
                    tracing::warn!("inbound: gave up on a payload whose parts never all came");
                }
                self.incomplete.push_back(Vec::with_capacity(count));
                self.incomplete.len() - 1
            }
        };
        let held = &mut self.incomplete[at];
        if held.iter().all(|other| other.index != part.index) {
            held.push(part);
        }
        if held.len() < count {
            return None;
        }

        let mut parts = self.incomplete.remove(at)?;
        parts.sort_by_key(|part| part.index);
        let data: Vec<u8> = parts.iter().flat_map(Part::chunk).copied().collect();
        if payload_id(&data) != id {
            tracing::warn!("inbound: dropped a payload whose parts do not belong together");
            return None;
        }
        Some(InboundPayload {
            data,
            delivery_info: join_ids(parts.into_iter().map(|part| part.payload.delivery_info)),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn arriving(message: Vec<u8>, id: u8) -> InboundPayload {
        InboundPayload {
            data: message,
            delivery_info: Some(DeliveryInfo {
                delivery_msg_id: DeliveryMsgId::from(vec![id; DELIVERY_ID_LEN]),
            }),
        }
    }

    fn payload(len: usize) -> Vec<u8> {
        (0..len).map(|i| (i * 7 % 251) as u8 + 1).collect()
    }

    #[test]
    fn a_payload_that_fits_is_published_as_it_is() {
        let data = payload(MAX_MESSAGE);
        assert_eq!(split(data.clone()).unwrap(), vec![data.clone()]);

        let whole = Joiner::default().take(arriving(data.clone(), 1)).unwrap();
        assert_eq!(whole.data, data);
    }

    #[test]
    fn a_larger_payload_arrives_whole_whatever_the_order_of_its_parts() {
        let data = payload(3 * MAX_CHUNK - 1);
        let messages = split(data.clone()).unwrap();
        assert_eq!(messages.len(), 3);
        assert!(messages.iter().all(|m| m.len() <= MAX_MESSAGE));

        for order in [[0, 1, 2], [2, 0, 1], [1, 2, 0]] {
            let mut joiner = Joiner::default();
            let mut got = Vec::new();
            for index in order {
                // A part that comes twice counts once.
                for _ in 0..2 {
                    got.extend(joiner.take(arriving(messages[index].clone(), index as u8)));
                }
            }
            assert_eq!(got.len(), 1);
            assert_eq!(got[0].data, data);
            let ids: Vec<u8> = (0..3).flat_map(|id| [id; DELIVERY_ID_LEN]).collect();
            let info = got[0].delivery_info.as_ref().unwrap();
            assert_eq!(info.delivery_msg_id.as_bytes(), ids);
        }
    }

    #[test]
    fn parts_of_two_payloads_do_not_mix() {
        let (a, b) = (payload(MAX_MESSAGE + 1), payload(MAX_MESSAGE + 2));
        let (parts_a, parts_b) = (split(a.clone()).unwrap(), split(b.clone()).unwrap());
        let mut joiner = Joiner::default();

        assert!(joiner.take(arriving(parts_a[0].clone(), 1)).is_none());
        assert!(joiner.take(arriving(parts_b[1].clone(), 2)).is_none());
        assert_eq!(
            joiner.take(arriving(parts_b[0].clone(), 3)).unwrap().data,
            b
        );
        assert_eq!(
            joiner.take(arriving(parts_a[1].clone(), 4)).unwrap().data,
            a
        );
    }

    #[test]
    fn a_forged_part_yields_nothing() {
        let messages = split(payload(MAX_MESSAGE + 1)).unwrap();
        let mut forged = messages[1].clone();
        *forged.last_mut().unwrap() ^= 1;
        let mut joiner = Joiner::default();
        assert!(joiner.take(arriving(messages[0].clone(), 1)).is_none());
        assert!(joiner.take(arriving(forged, 2)).is_none());

        let header = |index, count| [&MARK[..], &[0; ID_LEN], &[index, count]].concat();
        for malformed in [
            MARK.to_vec(),
            header(0, 0),
            header(2, 2),
            header(0, MAX_PARTS as u8 + 1),
            [header(0, 1), vec![0; MAX_MESSAGE]].concat(),
        ] {
            assert!(joiner.take(arriving(malformed, 3)).is_none());
        }
    }

    #[test]
    fn incomplete_payloads_are_bounded() {
        let mut joiner = Joiner::default();
        let sets: Vec<_> = (0..=MAX_INCOMPLETE)
            .map(|i| split(payload(MAX_MESSAGE + 1 + i)).unwrap())
            .collect();
        for set in &sets {
            assert!(joiner.take(arriving(set[0].clone(), 1)).is_none());
        }
        assert_eq!(joiner.incomplete.len(), MAX_INCOMPLETE);
        assert!(joiner.take(arriving(sets[1][1].clone(), 1)).is_some());
    }

    #[test]
    fn a_payload_over_the_limit_is_refused_with_the_limit() {
        let limit = MAX_PARTS * MAX_CHUNK;
        assert_eq!(split(payload(limit)).unwrap().len(), MAX_PARTS);
        let reason = split(payload(limit + 1)).unwrap_err();
        assert!(reason.contains(&limit.to_string()), "{reason}");
    }
}
