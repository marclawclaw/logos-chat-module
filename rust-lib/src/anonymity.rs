//! Whether what this module publishes may leave the delivery node openly.
//!
//! Logos Delivery fixes a node's anonymity level when it creates the node, and
//! tells nobody the level of a node that exists. So this keeps what the caller
//! asked for beside what the node is known to do, and [`check`] refuses every
//! send unless the two agree. One delivery node serves the process, so there is
//! one of these.
//!
//! The node can be replaced while this module runs: delivery_module may restart,
//! and another module have it create a node that sends openly. So at
//! [`Anonymity::Required`] each send first asks which node there is
//! ([`check_node`]).

use std::sync::{Mutex, MutexGuard};

use serde_json::Value;

/// A delivery node's anonymity level, as logos-delivery defines them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Anonymity {
    /// Never through the mix network.
    Off,
    /// Through the mix network when it can carry the message, openly otherwise.
    Preferred,
    /// Through the mix network, or not at all.
    Required,
}

impl Anonymity {
    /// The value of `ChatConfig.anonymity`; `None` leaves the level to the
    /// network's default.
    pub(crate) fn from_config(value: Option<&str>) -> Result<Option<Self>, String> {
        match value.unwrap_or_default() {
            "" => Ok(None),
            "off" => Ok(Some(Self::Off)),
            "preferred" => Ok(Some(Self::Preferred)),
            "required" => Ok(Some(Self::Required)),
            other => Err(format!(
                "anonymity must be \"off\", \"preferred\" or \"required\", not {other:?}"
            )),
        }
    }

    /// The level a node on `preset` runs at when its config names none. Known
    /// for the networks whose preset runs mix; `None` for any other.
    pub(crate) fn preset_default(preset: &str) -> Option<Self> {
        matches!(preset, "logos.dev" | "logos.test").then_some(Self::Preferred)
    }

    /// The level's name in a `createNode` config.
    pub(crate) fn delivery_name(self) -> &'static str {
        match self {
            Self::Off => "None",
            Self::Preferred => "Preferred",
            Self::Required => "Required",
        }
    }

    /// The level `config`, an object for `createNode`, states. `None` when it
    /// states none, or several that differ. delivery_module reads the key in
    /// `messagingOverrides`, or at the top level of the flat form, and refuses a
    /// config that has it anywhere else.
    pub(crate) fn stated_in(config: &Value) -> Option<Self> {
        let fields = config.as_object()?;
        let overrides = fields
            .iter()
            .filter(|(key, _)| key.eq_ignore_ascii_case("messagingOverrides"))
            .filter_map(|(_, value)| value.as_object())
            .flatten();
        let mut levels = fields
            .iter()
            .chain(overrides)
            .filter(|(key, _)| {
                key.eq_ignore_ascii_case("anonymityLevel")
                    || key.eq_ignore_ascii_case("anonymity-level")
            })
            .map(|(_, value)| Self::from_delivery_name(value.as_str()?));
        let first = levels.next()?;
        levels.all(|level| level == first).then_some(first)?
    }

    fn from_delivery_name(name: &str) -> Option<Self> {
        [Self::Off, Self::Preferred, Self::Required]
            .into_iter()
            .find(|level| name.eq_ignore_ascii_case(level.delivery_name()))
    }
}

/// The `Status.anonymity` value: what the delivery node does, `"unknown"` while
/// there is none and for one whose level this module can't tell.
pub(crate) fn status_str(level: Option<Anonymity>) -> &'static str {
    match level {
        Some(Anonymity::Off) => "off",
        Some(Anonymity::Preferred) => "preferred",
        Some(Anonymity::Required) => "required",
        None => "unknown",
    }
}

#[derive(Debug)]
struct Setting {
    /// The caller asked for [`Anonymity::Required`].
    required: bool,
    /// What the delivery node is known to do.
    node: Option<Anonymity>,
    /// That node's peer id.
    peer_id: Option<String>,
}

impl Setting {
    fn check(&self) -> Result<(), String> {
        if !self.required || self.node == Some(Anonymity::Required) {
            return Ok(());
        }
        Err(format!(
            "anonymity is required, but the delivery node's anonymity is {}, so nothing is sent",
            status_str(self.node)
        ))
    }

    /// Fails when the node that `peer_id` names is not the one whose level is
    /// known, and forgets that level.
    fn check_node(&mut self, peer_id: &str) -> Result<(), String> {
        if self.peer_id.as_deref() != Some(peer_id) {
            (self.node, self.peer_id) = (None, None);
        }
        self.check()
    }
}

static SETTING: Mutex<Setting> = Mutex::new(Setting {
    required: false,
    node: None,
    peer_id: None,
});

fn setting() -> MutexGuard<'static, Setting> {
    SETTING.lock().unwrap_or_else(|e| e.into_inner())
}

/// Takes what the caller asked for, before anything can be published under it.
/// The node's level is unknown from here until [`node_runs_at`].
pub(crate) fn ask(asked: Option<Anonymity>) {
    *setting() = Setting {
        required: asked == Some(Anonymity::Required),
        node: None,
        peer_id: None,
    };
}

/// Records the level of the delivery node this module uses, `None` when it
/// can't tell, and the peer id that node has. Fails when that is not the level
/// the caller requires.
pub(crate) fn node_runs_at(
    level: Option<Anonymity>,
    peer_id: Option<String>,
) -> Result<(), String> {
    let mut setting = setting();
    setting.node = level;
    setting.peer_id = peer_id;
    setting.check()
}

/// Whether a send must [`check_node`] first.
pub(crate) fn is_required() -> bool {
    setting().required
}

/// Fails while the delivery node, which has `peer_id`, may send openly although
/// the caller requires the mix network.
pub(crate) fn check_node(peer_id: &str) -> Result<(), String> {
    setting().check_node(peer_id)
}

/// Forgets the delivery node, keeping what the caller asked for.
pub(crate) fn forget_node() {
    setting().node = None;
}

/// What the delivery node does, for `Status`.
pub(crate) fn node() -> Option<Anonymity> {
    setting().node
}

/// Whether sends go through the mix network only: the caller asked for it, or
/// the node does it anyway.
pub(crate) fn mix_only() -> bool {
    let setting = setting();
    setting.required || setting.node == Some(Anonymity::Required)
}

/// Fails while a send could leave openly although the caller requires the mix
/// network.
pub(crate) fn check() -> Result<(), String> {
    setting().check()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_config_value_that_is_not_a_level_is_refused() {
        assert_eq!(Anonymity::from_config(None), Ok(None));
        assert_eq!(Anonymity::from_config(Some("")), Ok(None));
        assert_eq!(
            Anonymity::from_config(Some("required")),
            Ok(Some(Anonymity::Required))
        );
        for value in ["Required", "on", "true", " required"] {
            assert!(Anonymity::from_config(Some(value)).is_err(), "{value}");
        }
    }

    #[test]
    fn a_config_states_its_level_where_delivery_reads_it() {
        for config in [
            json!({"messagingOverrides": {"anonymityLevel": "Required"}}),
            json!({"MessagingOverrides": {"anonymity-level": "required"}}),
            json!({"clusterId": 198, "anonymityLevel": "REQUIRED"}),
            json!({"messagingOverrides": {
                "anonymityLevel": "Required", "anonymity-level": "required"}}),
        ] {
            assert_eq!(
                Anonymity::stated_in(&config),
                Some(Anonymity::Required),
                "{config}"
            );
        }
    }

    #[test]
    fn a_config_that_does_not_clearly_require_mix_is_not_read_as_requiring_it() {
        for config in [
            json!({}),
            json!({"preset": "logos.dev", "messagingOverrides": {"mix": true}}),
            json!({"messagingOverrides": {"anonymityLevel": "None"}}),
            json!({"messagingOverrides": {"anonymityLevel": "Requird"}}),
            json!({"messagingOverrides": {"anonymityLevel": true}}),
            json!({"kernelConf": {"anonymityLevel": "Required"}}),
            json!({"messagingOverrides": {
                "anonymityLevel": "Required", "anonymity-level": "None"}}),
            json!({"messagingOverrides": {
                "anonymityLevel": "Required", "anonymity-level": 1}}),
        ] {
            assert_ne!(
                Anonymity::stated_in(&config),
                Some(Anonymity::Required),
                "{config}"
            );
        }
    }

    #[test]
    fn required_allows_a_send_only_on_a_node_known_to_require_mix() {
        for node in [None, Some(Anonymity::Off), Some(Anonymity::Preferred)] {
            let required = Setting {
                required: true,
                node,
                peer_id: None,
            };
            let reason = required.check().unwrap_err();
            assert!(reason.contains(status_str(node)), "{reason}");

            let open = Setting {
                required: false,
                node,
                peer_id: None,
            };
            assert_eq!(open.check(), Ok(()));
        }
        let required = Setting {
            required: true,
            node: Some(Anonymity::Required),
            peer_id: None,
        };
        assert_eq!(required.check(), Ok(()));
    }

    #[test]
    fn a_node_that_was_replaced_is_not_known_to_require_mix() {
        let mut setting = Setting {
            required: true,
            node: Some(Anonymity::Required),
            peer_id: Some("16Uiu2a".into()),
        };
        assert_eq!(setting.check_node("16Uiu2a"), Ok(()));
        assert!(setting.check_node("16Uiu2b").is_err());
        assert!(setting.check().is_err(), "from then on");
    }
}
