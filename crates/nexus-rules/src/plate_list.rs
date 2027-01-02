//! SPEC-255: what a plate list says about a vehicle track, and how a tracked
//! object carries it to the rules.

use std::fmt;

use nexus_types::TrackedObject;
use serde_json::Value as JsonValue;
use uuid::Uuid;

/// The attributes of a vehicle track, and the same keys in an event's context.
pub const PLATE_LIST_KEY: &str = "plate_list";
pub const PLATE_LIST_ID_KEY: &str = "plate_list_id";
pub const PLATE_LIST_POSSIBLE_KEY: &str = "plate_list_possible";

/// Context of the audit event for an alert an allow list stopped.
pub const PLATE_LIST_SUPPRESSED_KEY: &str = "plate_list_suppressed";
/// Context of the alert that replaces such an event, and that event's id.
pub const PLATE_LIST_LATE_KEY: &str = "plate_list_late";
pub const PLATE_LIST_SUPERSEDES_KEY: &str = "plate_list_supersedes";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlateListValue {
    /// No read yet; a rule that reads `plate_list` waits.
    Pending,
    Allow,
    Watch,
    Unlisted,
    Unreadable,
}

impl PlateListValue {
    /// Every value a rule is decided on.
    pub(crate) const DECIDED: [Self; 4] =
        [Self::Allow, Self::Watch, Self::Unlisted, Self::Unreadable];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Allow => "allow",
            Self::Watch => "watch",
            Self::Unlisted => "unlisted",
            Self::Unreadable => "unreadable",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        [Self::Pending]
            .into_iter()
            .chain(Self::DECIDED)
            .find(|v| v.as_str() == s)
    }
}

/// A consensus read of a track's plate and what the lists say about it.
#[derive(Clone)]
pub struct PlateRead {
    pub value: PlateListValue,
    /// A folded watch match.
    pub possible: bool,
    /// The matching list, with `Allow` and `Watch`.
    pub list_id: Option<Uuid>,
    pub sighting_id: Uuid,
    pub is_final: bool,
    /// The exact plate token. Never logged and never in an event.
    pub token_hex: String,
    pub key_version: u32,
}

impl fmt::Debug for PlateRead {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // `token_hex` is left out: a plate token is never logged.
        f.debug_struct("PlateRead")
            .field("value", &self.value)
            .field("possible", &self.possible)
            .field("list_id", &self.list_id)
            .field("sighting_id", &self.sighting_id)
            .field("is_final", &self.is_final)
            .field("key_version", &self.key_version)
            .finish_non_exhaustive()
    }
}

/// The last word on a vehicle track that left.
#[derive(Debug, Clone)]
pub struct TrackFinal {
    pub track_id: u64,
    pub read: Option<PlateRead>,
}

impl TrackFinal {
    /// The read's value. A track that is gone cannot wait for one, so without
    /// it the plate is unreadable.
    pub fn value(&self) -> PlateListValue {
        self.read
            .as_ref()
            .map(|r| r.value)
            .filter(|v| *v != PlateListValue::Pending)
            .unwrap_or(PlateListValue::Unreadable)
    }

    pub fn possible(&self) -> bool {
        self.read.as_ref().is_some_and(|r| r.possible)
    }

    pub fn list_id(&self) -> Option<Uuid> {
        self.read.as_ref().and_then(|r| r.list_id)
    }
}

/// Put a plate state on a vehicle track, in place of the one it carries. The
/// list's id goes only with `Allow` and `Watch`.
pub fn stamp_plate_list(
    o: &mut TrackedObject,
    value: PlateListValue,
    list_id: Option<Uuid>,
    possible: bool,
) {
    let listed = matches!(value, PlateListValue::Allow | PlateListValue::Watch);
    for (key, v) in [
        (PLATE_LIST_KEY, Some(value.as_str().into())),
        (
            PLATE_LIST_ID_KEY,
            list_id.filter(|_| listed).map(|id| id.to_string().into()),
        ),
        (PLATE_LIST_POSSIBLE_KEY, possible.then(|| true.into())),
    ] {
        match v {
            Some(v) => o.attributes.insert(key.into(), v),
            None => o.attributes.remove(key),
        };
    }
}

/// Value, list and "possible match", the arguments of [`stamp_plate_list`].
pub(crate) type PlateState = (PlateListValue, Option<Uuid>, bool);

/// What [`stamp_plate_list`] put on `o`; `None` for anything else.
pub(crate) fn plate_list_of(o: &TrackedObject) -> Option<PlateState> {
    let text = |key| o.attributes.get(key).and_then(JsonValue::as_str);
    Some((
        text(PLATE_LIST_KEY).and_then(PlateListValue::parse)?,
        text(PLATE_LIST_ID_KEY).and_then(|id| id.parse().ok()),
        o.attributes.get(PLATE_LIST_POSSIBLE_KEY) == Some(&JsonValue::Bool(true)),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use nexus_types::BBox;

    fn read(value: PlateListValue) -> PlateRead {
        PlateRead {
            value,
            possible: true,
            list_id: Some(Uuid::from_u128(7)),
            sighting_id: Uuid::from_u128(8),
            is_final: true,
            token_hex: "c0ffee00".repeat(8),
            key_version: 3,
        }
    }

    #[test]
    fn each_value_has_its_wire_text_and_parses_back() {
        for (value, text) in [
            (PlateListValue::Pending, "pending"),
            (PlateListValue::Allow, "allow"),
            (PlateListValue::Watch, "watch"),
            (PlateListValue::Unlisted, "unlisted"),
            (PlateListValue::Unreadable, "unreadable"),
        ] {
            assert_eq!(value.as_str(), text);
            assert_eq!(PlateListValue::parse(text), Some(value));
        }
        assert_eq!(PlateListValue::parse("Allow"), None);
    }

    #[test]
    fn a_read_prints_without_its_token() {
        let text = format!(
            "{:?}",
            TrackFinal {
                track_id: 1,
                read: Some(read(PlateListValue::Watch)),
            }
        );
        assert!(!text.contains("c0ffee"), "{text}");
        assert!(text.contains("Watch") && text.contains("key_version: 3"));
    }

    #[test]
    fn a_track_without_a_read_ends_unreadable() {
        let end = |read| TrackFinal { track_id: 1, read };
        let none = end(None);
        assert_eq!(none.value(), PlateListValue::Unreadable);
        assert_eq!((none.possible(), none.list_id()), (false, None));
        let watch = end(Some(read(PlateListValue::Watch)));
        assert_eq!(watch.value(), PlateListValue::Watch);
        assert_eq!(
            (watch.possible(), watch.list_id()),
            (true, Some(Uuid::from_u128(7)))
        );
        // A track that is gone cannot wait for a read.
        let pending = end(Some(read(PlateListValue::Pending)));
        assert_eq!(pending.value(), PlateListValue::Unreadable);
    }

    #[test]
    fn a_stamp_replaces_every_attribute_of_the_one_before() {
        let bbox = BBox {
            x1: 0.0,
            y1: 0.0,
            x2: 1.0,
            y2: 1.0,
        };
        let mut o = TrackedObject {
            track_id: 1,
            label: "vehicle.car".into(),
            confidence: 0.9,
            bbox,
            detection_bbox: Some(bbox),
            age_frames: 1,
            age_ms: 1,
            attributes: Default::default(),
        };
        let id = Some(Uuid::from_u128(7));
        let mut stamped = |value, id, possible| {
            stamp_plate_list(&mut o, value, id, possible);
            serde_json::to_string(&o.attributes).unwrap()
        };
        let list = "00000000-0000-0000-0000-000000000007";
        assert_eq!(
            stamped(PlateListValue::Watch, id, true),
            format!(
                r#"{{"plate_list":"watch","plate_list_id":"{list}","plate_list_possible":true}}"#
            )
        );
        assert_eq!(
            stamped(PlateListValue::Allow, id, false),
            format!(r#"{{"plate_list":"allow","plate_list_id":"{list}"}}"#)
        );
        assert_eq!(
            stamped(PlateListValue::Unlisted, id, false),
            r#"{"plate_list":"unlisted"}"#
        );
    }
}
