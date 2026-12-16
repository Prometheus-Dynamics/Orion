//! Text frames: JSON arrays of control messages `{"method": ..., "params": ...}`.

use serde::{Deserialize, Serialize};

use crate::error::Result;

/// A topic's properties, as a JSON object (`persistent`, `retained`, ... and any extra keys).
pub type Properties = serde_json::Map<String, serde_json::Value>;

/// A control message in either direction. Client-to-server methods are `publish`, `unpublish`,
/// `setproperties`, `subscribe` and `unsubscribe`; server-to-client methods are `announce`,
/// `unannounce` and `properties`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "method", content = "params", rename_all = "lowercase")]
pub enum Control {
    /// Client: start publishing `name` with `pubuid`.
    Publish(PublishParams),
    /// Client: stop publishing `pubuid`.
    Unpublish(UnpublishParams),
    /// Client: merge `update` into a topic's properties (a `null` value removes the key).
    Setproperties(SetPropertiesParams),
    /// Client: subscribe `subuid` to topics (names, or prefixes when `options.prefix`).
    Subscribe(SubscribeParams),
    /// Client: drop subscription `subuid`.
    Unsubscribe(UnsubscribeParams),
    /// Server: a topic exists (or came back), with its id, type and properties.
    Announce(AnnounceParams),
    /// Server: a topic is gone for this client.
    Unannounce(UnannounceParams),
    /// Server: a topic's properties changed.
    Properties(PropertiesParams),
}

/// Parameters of `publish`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PublishParams {
    /// Topic name, for example `/SmartDashboard/Speed`.
    pub name: String,
    /// NT4 type string, serialized as `type`.
    #[serde(rename = "type")]
    pub type_name: String,
    /// Publisher uid chosen by the client; binary frames use it as their topic id.
    pub pubuid: u32,
    /// Initial properties.
    #[serde(default, skip_serializing_if = "Properties::is_empty")]
    pub properties: Properties,
}

/// Parameters of `unpublish`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct UnpublishParams {
    /// The publisher uid from `publish`.
    pub pubuid: u32,
}

/// Parameters of `setproperties`, and of the server's `properties`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SetPropertiesParams {
    /// Topic name.
    pub name: String,
    /// Keys to set; `null` removes a key.
    #[serde(default)]
    pub update: Properties,
}

/// Parameters of the server's `properties`.
pub type PropertiesParams = SetPropertiesParams;

/// Options of `subscribe`. Missing fields take the NT4 defaults.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct SubscribeOptions {
    /// Seconds between value updates the client wants (a hint; the server may send faster).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub periodic: Option<f64>,
    /// Also send the client's own publications back to it.
    #[serde(default)]
    pub all: bool,
    /// Announce topics but send no values.
    #[serde(default, rename = "topicsonly")]
    pub topics_only: bool,
    /// Treat each subscribed name as a prefix.
    #[serde(default)]
    pub prefix: bool,
}

/// Parameters of `subscribe`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SubscribeParams {
    /// Topic names or prefixes.
    pub topics: Vec<String>,
    /// Subscriber uid chosen by the client: any 32-bit integer, kept as its bits (WPILib's
    /// ntcore gives its subscribers to many topics negative ones).
    #[serde(with = "uid")]
    pub subuid: u32,
    /// Options.
    #[serde(default)]
    pub options: SubscribeOptions,
}

/// Parameters of `unsubscribe`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct UnsubscribeParams {
    /// The subscriber uid from `subscribe`.
    #[serde(with = "uid")]
    pub subuid: u32,
}

/// A uid a client chose: NT4 says only that it is an integer. Taken signed or unsigned within
/// 32 bits and kept as the bits; said back signed, so a negative one goes back as it came.
mod uid {
    use serde::{Deserialize as _, Deserializer, Serializer, de::Error as _};

    pub(super) fn serialize<S: Serializer>(uid: &u32, to: S) -> Result<S::Ok, S::Error> {
        to.serialize_i32(*uid as i32)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(from: D) -> Result<u32, D::Error> {
        let uid = i64::deserialize(from)?;
        if let Ok(uid) = u32::try_from(uid) {
            return Ok(uid);
        }
        i32::try_from(uid)
            .map(|uid| uid as u32)
            .map_err(|_| D::Error::custom(format!("uid {uid} is not a 32-bit integer")))
    }
}

/// Parameters of `announce`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AnnounceParams {
    /// Topic name.
    pub name: String,
    /// Server-assigned topic id, used by binary frames.
    pub id: i32,
    /// NT4 type string, serialized as `type`.
    #[serde(rename = "type")]
    pub type_name: String,
    /// Set on the announce that goes back to the client which publishes the topic.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pubuid: Option<u32>,
    /// The topic's properties.
    #[serde(default)]
    pub properties: Properties,
}

/// Parameters of `unannounce`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct UnannounceParams {
    /// Topic name.
    pub name: String,
    /// The topic id the client knew it by.
    pub id: i32,
}

/// Whether `name` is selected by a subscription's topic list: an exact name, or a prefix when
/// `prefix` is set.
pub(crate) fn name_matches(topics: &[String], prefix: bool, name: &str) -> bool {
    topics.iter().any(|t| {
        if prefix {
            name.starts_with(t.as_str())
        } else {
            name == t
        }
    })
}

/// Parses a text frame into control messages. Elements with an unknown method are skipped and
/// returned as `Err` strings, so one unfamiliar message does not drop the rest of the frame.
pub fn parse_text(text: &str) -> Result<Vec<std::result::Result<Control, String>>> {
    let items: Vec<serde_json::Value> = serde_json::from_str(text)?;
    Ok(items
        .into_iter()
        .map(|item| {
            let method = item
                .get("method")
                .and_then(|m| m.as_str())
                .unwrap_or("")
                .to_owned();
            serde_json::from_value::<Control>(item).map_err(|e| format!("{method}: {e}"))
        })
        .collect())
}

/// Serializes control messages as one text frame (a JSON array).
// Only the client sends control messages; the server builds its frames with `serde_json` directly.
#[cfg_attr(not(feature = "client"), allow(dead_code))]
pub fn encode_text(messages: &[Control]) -> Result<String> {
    Ok(serde_json::to_string(messages)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subscribe_uses_spec_field_names() {
        let msg = Control::Subscribe(SubscribeParams {
            topics: vec!["/a/".into()],
            subuid: 3,
            options: SubscribeOptions {
                prefix: true,
                topics_only: true,
                ..Default::default()
            },
        });
        let json = encode_text(&[msg]).unwrap();
        assert_eq!(
            json,
            r#"[{"method":"subscribe","params":{"topics":["/a/"],"subuid":3,"options":{"all":false,"topicsonly":true,"prefix":true}}}]"#
        );
    }

    #[test]
    fn announce_parses_and_unknown_methods_are_skipped() {
        let text = r#"[
            {"method":"announce","params":{"name":"/t","id":4,"type":"double","pubuid":9,"properties":{"retained":true}}},
            {"method":"mystery","params":{}},
            {"method":"unannounce","params":{"name":"/t","id":4}}
        ]"#;
        let parsed = parse_text(text).unwrap();
        assert_eq!(parsed.len(), 3);
        match &parsed[0] {
            Ok(Control::Announce(a)) => {
                assert_eq!(a.id, 4);
                assert_eq!(a.type_name, "double");
                assert_eq!(a.pubuid, Some(9));
                assert_eq!(
                    a.properties.get("retained").and_then(|v| v.as_bool()),
                    Some(true)
                );
            }
            other => panic!("unexpected {other:?}"),
        }
        assert!(parsed[1].is_err());
        std::assert_matches!(parsed[2], Ok(Control::Unannounce(_)));
    }

    #[test]
    fn subscribe_defaults_when_options_are_missing() {
        let parsed =
            parse_text(r#"[{"method":"subscribe","params":{"topics":["/x"],"subuid":1}}]"#)
                .unwrap();
        match &parsed[0] {
            Ok(Control::Subscribe(s)) => {
                assert!(!s.options.prefix && !s.options.all && !s.options.topics_only);
                assert_eq!(s.options.periodic, None);
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn a_subscriber_uid_may_be_negative_as_ntcore_gives_it() {
        let text = r#"[{"method":"subscribe","params":{"options":{"all":true,"prefix":true,"periodic":0.005},"topics":["/Cam/"],"subuid":-1}},{"method":"unsubscribe","params":{"subuid":-1}}]"#;
        let parsed: Vec<_> = parse_text(text).expect("parse").into_iter().collect();
        let Some(Ok(Control::Subscribe(subscribe))) = parsed.first() else {
            panic!("{parsed:?}");
        };
        assert_eq!(subscribe.subuid, u32::MAX);
        assert!(subscribe.options.prefix);
        assert!(matches!(
            parsed.get(1),
            Some(Ok(Control::Unsubscribe(UnsubscribeParams {
                subuid: u32::MAX
            })))
        ));
        // Said back as it came, and an ordinary one as ever.
        let json = serde_json::to_string(&Control::Subscribe(subscribe.clone())).expect("json");
        assert!(json.contains(r#""subuid":-1"#), "{json}");
        for (uid, said) in [(3_u32, "3"), (0x8000_0000, "-2147483648")] {
            let json = serde_json::to_string(&UnsubscribeParams { subuid: uid }).expect("json");
            assert_eq!(json, format!(r#"{{"subuid":{said}}}"#));
        }
        assert!(
            parse_text(r#"[{"method":"unsubscribe","params":{"subuid":4294967296}}]"#)
                .expect("parse")
                .into_iter()
                .all(|item| item.is_err())
        );
    }
}
