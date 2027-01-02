//! The plate list file (SPEC-255): the allow and watch lists one core holds,
//! and the match of a plate's tokens against them. Pure logic: no I/O, no
//! clock, and no token in a `Debug` or an error.

use std::collections::HashMap;
use std::fmt;
use std::marker::PhantomData;

use serde::de::value::MapAccessDeserializer;
use serde::de::{MapAccess, Visitor};
use serde::{Deserialize, Deserializer};
use uuid::Uuid;

use crate::AlprError;

/// Largest list file that is read.
pub const MAX_FILE_BYTES: u64 = 2_097_152;
/// Most entries one list file may hold.
pub const MAX_ENTRIES: usize = 10_000;

/// What the lists say about one plate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ListMatch {
    Allow {
        list_id: Uuid,
    },
    /// `possible` when only the folded token matched.
    Watch {
        list_id: Uuid,
        possible: bool,
    },
    Unlisted,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawFile {
    format: u64,
    list_version: u64,
    key_version: u64,
    lists: Vec<Object<RawList>>,
    entries: Vec<Object<RawEntry>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawList {
    id: String,
    kind: Kind,
}

#[derive(Clone, Copy, PartialEq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Kind {
    Allow,
    Watch,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawEntry {
    l: usize,
    t: String,
    #[serde(default, deserialize_with = "not_null")]
    f: Option<String>,
    #[serde(default, deserialize_with = "not_null")]
    x: Option<i64>,
}

/// A `T` written as an object: serde also reads one from an array of its
/// fields.
struct Object<T>(T);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Object<T> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Keys<T>(PhantomData<T>);
        impl<'de, T: Deserialize<'de>> Visitor<'de> for Keys<T> {
            type Value = T;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an object")
            }
            fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<T, A::Error> {
                T::deserialize(MapAccessDeserializer::new(map))
            }
        }
        d.deserialize_map(Keys(PhantomData)).map(Self)
    }
}

/// A key that may be absent but not `null`, which serde reads as absent.
fn not_null<'de, D: Deserializer<'de>, T: Deserialize<'de>>(d: D) -> Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

/// One plate on one list.
struct Entry {
    list_id: Uuid,
    kind: Kind,
    expires: Option<i64>,
}

/// Every entry of a token, in file order: the first unexpired one decides.
type Entries = HashMap<[u8; 16], Vec<Entry>>;

/// One accepted list file. Its `Debug` prints no token.
pub struct PlateLists {
    list_version: u64,
    key_version: u64,
    len: usize,
    exact: Entries,
    /// Watch entries only, so a folded match can never be an allow.
    folded: Entries,
}

impl std::fmt::Debug for PlateLists {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "PlateLists(list version {}, key version {}, {} entries)",
            self.list_version, self.key_version, self.len
        )
    }
}

impl PlateLists {
    /// Reads a whole list file, or refuses it whole.
    pub fn parse(bytes: &[u8]) -> Result<Self, AlprError> {
        let refuse = |why: String| Err(AlprError::PlateList(why));
        if bytes.len() as u64 > MAX_FILE_BYTES {
            return refuse(format!("more than {MAX_FILE_BYTES} bytes"));
        }
        let Object(raw): Object<RawFile> = serde_json::from_slice(bytes).map_err(|e| {
            // serde_json's own text quotes the value it stopped at.
            let what = if e.is_data() {
                "a key that is missing, repeated, unknown or of the wrong type"
            } else {
                "not valid JSON, or data after it,"
            };
            AlprError::PlateList(format!("{what} at line {} column {}", e.line(), e.column()))
        })?;
        if raw.format != 1 {
            return refuse("format is not 1".into());
        }
        if raw.entries.len() > MAX_ENTRIES {
            return refuse(format!("more than {MAX_ENTRIES} entries"));
        }
        if raw.key_version == 0 && !raw.entries.is_empty() {
            return refuse("entries under key version 0".into());
        }

        let mut lists = Vec::with_capacity(raw.lists.len());
        for (i, Object(list)) in raw.lists.iter().enumerate() {
            // `Uuid` also reads upper case and the forms without hyphens.
            match Uuid::try_parse(&list.id) {
                Ok(id) if id.to_string() == list.id => lists.push((id, list.kind)),
                _ => return refuse(format!("list {i}: id is not a lower-case UUID")),
            }
        }

        let len = raw.entries.len();
        let mut exact = Entries::with_capacity(len);
        let mut folded = Entries::new();
        for (i, Object(entry)) in raw.entries.iter().enumerate() {
            let Some(&(list_id, kind)) = lists.get(entry.l) else {
                return refuse(format!("entry {i}: l is outside lists"));
            };
            let new = || Entry {
                list_id,
                kind,
                expires: entry.x,
            };
            let Some(t) = token(&entry.t) else {
                return refuse(format!("entry {i}: t is not 32 lower-case hex characters"));
            };
            match (kind, &entry.f) {
                (Kind::Allow, None) => {}
                (Kind::Allow, Some(_)) => {
                    return refuse(format!("entry {i}: an allow entry with f"));
                }
                (Kind::Watch, None) => {
                    return refuse(format!("entry {i}: a watch entry without f"));
                }
                (Kind::Watch, Some(f)) => {
                    let Some(f) = token(f) else {
                        return refuse(format!("entry {i}: f is not 32 lower-case hex characters"));
                    };
                    folded.entry(f).or_default().push(new());
                }
            }
            exact.entry(t).or_default().push(new());
        }
        Ok(Self {
            list_version: raw.list_version,
            key_version: raw.key_version,
            len,
            exact,
            folded,
        })
    }

    pub fn list_version(&self) -> u64 {
        self.list_version
    }

    /// The plate key version every token in the file was made under.
    pub fn key_version(&self) -> u64 {
        self.key_version
    }

    /// What the lists say at `now_unix` about a plate with these tokens (the
    /// first 16 bytes of each), made under [`Self::key_version`].
    pub fn lookup(&self, exact: &[u8; 16], folded: &[u8; 16], now_unix: i64) -> ListMatch {
        let first = |entries: &Entries, token: &[u8; 16], kind: Kind| {
            let mut on = entries.get(token)?.iter();
            on.find(|e| e.kind == kind && e.expires.is_none_or(|x| x > now_unix))
                .map(|e| e.list_id)
        };
        // Watch before allow: a plate on both must still raise its alert.
        if let Some(list_id) = first(&self.exact, exact, Kind::Watch) {
            ListMatch::Watch {
                list_id,
                possible: false,
            }
        } else if let Some(list_id) = first(&self.exact, exact, Kind::Allow) {
            ListMatch::Allow { list_id }
        } else if let Some(list_id) = first(&self.folded, folded, Kind::Watch) {
            ListMatch::Watch {
                list_id,
                possible: true,
            }
        } else {
            ListMatch::Unlisted
        }
    }
}

/// The 16 bytes of a token; `hex` alone would also take upper case.
fn token(hex: &str) -> Option<[u8; 16]> {
    let mut token = [0; 16];
    let lower = !hex.bytes().any(|b| b.is_ascii_uppercase());
    (lower && hex::decode_to_slice(hex, &mut token).is_ok()).then_some(token)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fmt::Write as _;

    const ALLOW_0: Uuid = Uuid::from_u128(0xa0);
    const WATCH_1: Uuid = Uuid::from_u128(0xa1);
    const ALLOW_2: Uuid = Uuid::from_u128(0xa2);
    const WATCH_3: Uuid = Uuid::from_u128(0xa3);
    const NOW: i64 = 1_800_000_000;
    /// A token no entry has.
    const NONE: u8 = 0xee;

    /// A made-up token: one byte, sixteen times.
    fn tok(b: u8) -> [u8; 16] {
        [b; 16]
    }

    fn file(entries: &[&str]) -> String {
        format!(
            r#"{{"format":1,"list_version":17,"key_version":2,"lists":[{{"id":"{ALLOW_0}","kind":"allow"}},{{"id":"{WATCH_1}","kind":"watch"}},{{"id":"{ALLOW_2}","kind":"allow"}},{{"id":"{WATCH_3}","kind":"watch"}}],"entries":[{}]}}"#,
            entries.join(",")
        )
    }

    fn allow(l: usize, t: u8, x: Option<i64>) -> String {
        let x = x.map(|x| format!(r#","x":{x}"#)).unwrap_or_default();
        format!(r#"{{"l":{l},"t":"{}"{x}}}"#, hex::encode(tok(t)))
    }

    fn watch(l: usize, t: u8, f: u8, x: Option<i64>) -> String {
        let x = x.map(|x| format!(r#","x":{x}"#)).unwrap_or_default();
        let (t, f) = (hex::encode(tok(t)), hex::encode(tok(f)));
        format!(r#"{{"l":{l},"t":"{t}","f":"{f}"{x}}}"#)
    }

    fn lists(entries: &[String]) -> PlateLists {
        let entries: Vec<&str> = entries.iter().map(String::as_str).collect();
        PlateLists::parse(file(&entries).as_bytes()).unwrap()
    }

    fn watched(list_id: Uuid, possible: bool) -> ListMatch {
        ListMatch::Watch { list_id, possible }
    }

    fn allowed(list_id: Uuid) -> ListMatch {
        ListMatch::Allow { list_id }
    }

    #[test]
    fn versions_are_the_files_and_zero_is_valid() {
        let l = lists(&[]);
        assert_eq!((l.list_version(), l.key_version()), (17, 2));
        let l = PlateLists::parse(
            br#"{"format":1,"list_version":0,"key_version":0,"lists":[],"entries":[]}"#,
        )
        .unwrap();
        assert_eq!((l.list_version(), l.key_version()), (0, 0));
        assert_eq!(l.lookup(&tok(1), &tok(1), NOW), ListMatch::Unlisted);
    }

    /// Each row changes one thing in a file that parses.
    #[test]
    fn a_file_that_breaks_one_rule_is_refused_whole() {
        let good = file(&[&allow(0, 0xab, Some(NOW)), &watch(1, 0xcd, 0xef, None)]);
        assert!(PlateLists::parse(good.as_bytes()).is_ok());
        let (t0, t1, f1) = ("ab".repeat(16), "cd".repeat(16), "ef".repeat(16));
        let f1_key = format!(r#","f":"{f1}""#);
        let not_shape = "key that is missing, repeated, unknown or of the wrong type at line 1";
        let not_json = "not valid JSON, or data after it, at line 1";
        let not_hex = "is not 32 lower-case hex characters";
        let allow_id = ALLOW_0.to_string();
        let rows: &[(&str, &str, String, &str)] = &[
            (
                "invalid JSON",
                r#""format":1"#,
                r#""format":1,"#.into(),
                not_json,
            ),
            ("cut short", "]}", String::new(), not_json),
            ("trailing data", "]}", "]}{}".into(), not_json),
            (
                "byte order mark",
                r#"{"format""#,
                "\u{feff}{\"format\"".into(),
                not_json,
            ),
            (
                "format 2",
                r#""format":1"#,
                r#""format":2"#.into(),
                "format is not 1",
            ),
            (
                "format 0",
                r#""format":1"#,
                r#""format":0"#.into(),
                "format is not 1",
            ),
            (
                "format text",
                r#""format":1"#,
                r#""format":"hidden""#.into(),
                not_shape,
            ),
            ("format missing", r#""format":1,"#, String::new(), not_shape),
            (
                "list_version missing",
                r#""list_version":17,"#,
                String::new(),
                not_shape,
            ),
            (
                "key_version missing",
                r#""key_version":2,"#,
                String::new(),
                not_shape,
            ),
            (
                "key_version negative",
                r#""key_version":2"#,
                r#""key_version":-2"#.into(),
                not_shape,
            ),
            (
                "entries missing",
                r#","entries":["#,
                r#","x":["#.into(),
                not_shape,
            ),
            (
                "entry under key version 0",
                r#""key_version":2"#,
                r#""key_version":0"#.into(),
                "entries under key version 0",
            ),
            (
                "unknown key in the file",
                r#""format":1"#,
                r#""format":1,"hidden":1"#.into(),
                not_shape,
            ),
            (
                "unknown key in a list",
                r#""kind":"allow""#,
                r#""kind":"allow","hidden":1"#.into(),
                not_shape,
            ),
            (
                "unknown key in an entry",
                r#"{"l":0"#,
                r#"{"hidden":1,"l":0"#.into(),
                not_shape,
            ),
            (
                "repeated key in the file",
                r#""format":1"#,
                r#""format":1,"format":1"#.into(),
                not_shape,
            ),
            (
                "repeated key in an entry",
                r#""l":0"#,
                r#""l":1,"l":0"#.into(),
                not_shape,
            ),
            (
                "another kind",
                r#""kind":"allow""#,
                r#""kind":"hidden""#.into(),
                not_shape,
            ),
            (
                "kind missing",
                r#","kind":"allow""#,
                String::new(),
                not_shape,
            ),
            (
                "id missing",
                &format!(r#""id":"{allow_id}","#),
                String::new(),
                not_shape,
            ),
            (
                "id not a UUID",
                &allow_id,
                "hidden".into(),
                "list 0: id is not a lower-case UUID",
            ),
            (
                "id in upper case",
                &allow_id,
                allow_id.to_uppercase(),
                "list 0: id is not a lower-case UUID",
            ),
            (
                "id without hyphens",
                &allow_id,
                allow_id.replace('-', ""),
                "list 0: id is not a lower-case UUID",
            ),
            (
                "l outside lists",
                r#""l":1"#,
                r#""l":4"#.into(),
                "entry 1: l is outside lists",
            ),
            ("l negative", r#""l":1"#, r#""l":-1"#.into(), not_shape),
            ("l missing", r#""l":1,"#, String::new(), not_shape),
            (
                "t missing",
                &format!(r#","t":"{t0}""#),
                String::new(),
                not_shape,
            ),
            ("t in upper case", &t0, t0.to_uppercase(), not_hex),
            ("t one short", &t0, t0[1..].into(), not_hex),
            ("t one long", &t0, format!("{t0}a"), not_hex),
            ("t not hex", &t0, format!("{}g", &t0[1..]), not_hex),
            ("f in upper case", &f1, f1.to_uppercase(), not_hex),
            ("f one byte short", &f1, f1[2..].into(), not_hex),
            (
                "watch without f",
                &f1_key,
                String::new(),
                "entry 1: a watch entry without f",
            ),
            (
                "allow with f",
                &t0,
                format!(r#"{t0}","f":"{f1}"#),
                "entry 0: an allow entry with f",
            ),
            (
                "the file as an array",
                &good,
                "[1,17,2,[],[]]".into(),
                not_shape,
            ),
            (
                "a list as an array",
                &format!(r#"{{"id":"{ALLOW_0}","kind":"allow"}}"#),
                format!(r#"["{ALLOW_0}","allow"]"#),
                not_shape,
            ),
            (
                "an entry as an array",
                &watch(1, 0xcd, 0xef, None),
                format!(r#"[1,"{t1}","{f1}",{NOW}]"#),
                not_shape,
            ),
            ("f null", &format!(r#""{f1}""#), "null".into(), not_shape),
            (
                "x null",
                r#""x":1800000000"#,
                r#""x":null"#.into(),
                not_shape,
            ),
            (
                "x with a fraction",
                r#""x":1800000000"#,
                r#""x":1800000000.5"#.into(),
                not_shape,
            ),
        ];
        for (rule, from, to, reason) in rows {
            let bad = good.replacen(from, to, 1);
            assert_ne!(bad, good, "{rule}: the row changes nothing");
            let err = PlateLists::parse(bad.as_bytes())
                .err()
                .unwrap_or_else(|| panic!("{rule}: accepted"));
            let text = err.to_string();
            assert!(text.contains(reason), "{rule}: {text}");
            for held in ["hidden", &t0[..8], &t1[..8], &f1[..8], &allow_id[..8]] {
                assert!(
                    !text.to_lowercase().contains(held),
                    "{rule}: the error quotes the file: {text}"
                );
            }
        }
    }

    #[test]
    fn a_file_over_the_byte_cap_is_refused() {
        let mut bytes = file(&[]).into_bytes();
        bytes.resize(MAX_FILE_BYTES as usize, b' ');
        assert!(PlateLists::parse(&bytes).is_ok());
        bytes.push(b' ');
        let err = PlateLists::parse(&bytes).unwrap_err().to_string();
        assert!(err.contains("more than 2097152 bytes"), "{err}");
    }

    #[test]
    fn a_watch_entry_wins_over_an_allow_entry_for_the_same_plate() {
        let l = lists(&[allow(0, 1, None), watch(1, 1, 9, None)]);
        assert_eq!(l.lookup(&tok(1), &tok(9), NOW), watched(WATCH_1, false));
    }

    #[test]
    fn an_exact_allow_wins_over_a_folded_watch() {
        let l = lists(&[watch(1, 2, 9, None), allow(0, 1, None)]);
        assert_eq!(l.lookup(&tok(1), &tok(9), NOW), allowed(ALLOW_0));
        // Without the exact match the same fold is a possible match.
        assert_eq!(l.lookup(&tok(NONE), &tok(9), NOW), watched(WATCH_1, true));
        assert_eq!(l.lookup(&tok(NONE), &tok(NONE), NOW), ListMatch::Unlisted);
    }

    #[test]
    fn an_allow_entry_never_matches_by_fold() {
        // The plate's folded token equals the allow entry's only token.
        let l = lists(&[allow(0, 1, None)]);
        assert_eq!(l.lookup(&tok(NONE), &tok(1), NOW), ListMatch::Unlisted);
        // A watch entry with that fold makes it a watch, still not an allow.
        let l = lists(&[allow(0, 1, None), watch(1, 2, 1, None)]);
        assert_eq!(l.lookup(&tok(NONE), &tok(1), NOW), watched(WATCH_1, true));
    }

    #[test]
    fn a_watch_entrys_exact_and_folded_tokens_are_not_mixed_up() {
        let l = lists(&[watch(1, 1, 9, None)]);
        assert_eq!(l.lookup(&tok(9), &tok(1), NOW), ListMatch::Unlisted);
    }

    #[test]
    fn the_first_unexpired_entry_in_the_file_decides() {
        let soon = Some(NOW + 10);
        // List 2 stands before list 0: the order is the file's, not the index's.
        let l = lists(&[allow(2, 1, soon), allow(0, 1, None)]);
        assert_eq!(l.lookup(&tok(1), &tok(NONE), NOW), allowed(ALLOW_2));
        assert_eq!(l.lookup(&tok(1), &tok(NONE), NOW + 10), allowed(ALLOW_0));

        let l = lists(&[watch(3, 1, 9, soon), watch(1, 1, 9, None)]);
        assert_eq!(l.lookup(&tok(1), &tok(9), NOW), watched(WATCH_3, false));
        assert_eq!(
            l.lookup(&tok(1), &tok(9), NOW + 10),
            watched(WATCH_1, false)
        );

        // Two plates that share one fold.
        let l = lists(&[watch(3, 1, 9, soon), watch(1, 2, 9, None)]);
        assert_eq!(l.lookup(&tok(NONE), &tok(9), NOW), watched(WATCH_3, true));
        assert_eq!(
            l.lookup(&tok(NONE), &tok(9), NOW + 10),
            watched(WATCH_1, true)
        );
    }

    #[test]
    fn an_expired_watch_entry_leaves_the_allow_entry_in_force() {
        let l = lists(&[watch(1, 1, 9, Some(NOW)), allow(0, 1, None)]);
        assert_eq!(l.lookup(&tok(1), &tok(9), NOW), allowed(ALLOW_0));
    }

    #[test]
    fn an_entry_stops_matching_at_its_expiry_second() {
        let l = lists(&[allow(0, 1, Some(NOW)), watch(1, 2, 9, Some(NOW))]);
        let at = |t, now| l.lookup(&tok(t), &tok(9), now);
        assert_eq!(at(1, NOW - 1), allowed(ALLOW_0));
        assert_eq!(at(2, NOW - 1), watched(WATCH_1, false));
        assert_eq!(at(NONE, NOW - 1), watched(WATCH_1, true));
        for now in [NOW, NOW + 1] {
            for t in [1, 2, NONE] {
                assert_eq!(at(t, now), ListMatch::Unlisted, "token {t} at {now}");
            }
        }
    }

    /// A file of `n` watch entries, each on its own list, with every number as
    /// long as it can be. Entry `i` has the exact token `i` and the fold `!i`.
    fn largest(n: usize) -> String {
        let mut lists = String::new();
        let mut entries = String::new();
        for i in 0..n {
            let comma = if i == 0 { "" } else { "," };
            let (t, f) = (i as u128, !(i as u128));
            write!(
                lists,
                r#"{comma}{{"id":"{}","kind":"watch"}}"#,
                Uuid::from_u128(t)
            )
            .unwrap();
            write!(
                entries,
                r#"{comma}{{"l":{i},"t":"{t:032x}","f":"{f:032x}","x":{}}}"#,
                i64::MAX
            )
            .unwrap();
        }
        let max = u64::MAX;
        format!(
            r#"{{"format":1,"list_version":{max},"key_version":{max},"lists":[{lists}],"entries":[{entries}]}}"#
        )
    }

    #[test]
    fn ten_thousand_entries_parse_and_one_more_does_not() {
        let full = largest(10_000);
        assert!((full.len() as u64) < MAX_FILE_BYTES, "{}", full.len());
        let l = PlateLists::parse(full.as_bytes()).unwrap();
        let last = 9_999_u128;
        assert_eq!(
            l.lookup(&last.to_be_bytes(), &tok(NONE), NOW),
            watched(Uuid::from_u128(last), false)
        );
        assert_eq!(
            l.lookup(&tok(NONE), &(!last).to_be_bytes(), NOW),
            watched(Uuid::from_u128(last), true)
        );
        let err = PlateLists::parse(largest(10_001).as_bytes())
            .unwrap_err()
            .to_string();
        assert!(err.contains("more than 10000 entries"), "{err}");
    }

    #[test]
    fn debug_shows_versions_and_count_only() {
        let l = lists(&[allow(0, 0xab, None), watch(1, 0xcd, 0xef, None)]);
        assert_eq!(
            format!("{l:?}"),
            "PlateLists(list version 17, key version 2, 2 entries)"
        );
    }

    /// The file the cloud's builder also checks itself against.
    #[test]
    fn the_shared_contract_file_matches_as_its_input_says() {
        use sha2::{Digest as _, Sha256};
        let contract: serde_json::Value = serde_json::from_str(include_str!(
            "../../nexus-cloud-protocol/src/plate-list-file.v1.json"
        ))
        .unwrap();
        let bytes = contract["file"].as_str().unwrap().as_bytes();
        assert_eq!(Some(bytes.len() as u64), contract["size_bytes"].as_u64());
        assert_eq!(
            Some(hex::encode(Sha256::digest(bytes)).as_str()),
            contract["sha256"].as_str()
        );
        let l = PlateLists::parse(bytes).unwrap();
        let input = &contract["input"];
        assert_eq!(Some(l.list_version()), input["list_version"].as_u64());
        assert_eq!(Some(l.key_version()), input["key_version"].as_u64());

        let unix = |v: &serde_json::Value| {
            chrono::DateTime::parse_from_rfc3339(v.as_str().unwrap())
                .unwrap()
                .timestamp()
        };
        let first_16 = |v: &serde_json::Value| -> [u8; 16] {
            hex::decode(&v.as_str().unwrap()[..32])
                .unwrap()
                .try_into()
                .unwrap()
        };
        let now = unix(&input["now"]);
        let list = |s: &str| Uuid::parse_str(s).unwrap();
        let a = list("aaaaaaaa-0000-4000-8000-000000000001");
        let b = list("bbbbbbbb-0000-4000-8000-000000000002");
        // For each input entry: is it in the file, what its plate is, and what a
        // plate that only shares its fold is.
        let want = [
            (true, watched(b, false), watched(b, true)),
            (true, allowed(a), ListMatch::Unlisted),
            (false, watched(b, false), watched(b, true)),
            (true, watched(b, false), watched(b, true)),
            (false, allowed(a), ListMatch::Unlisted),
            (true, watched(b, false), watched(b, true)),
            (true, watched(b, false), watched(b, true)),
        ];
        let entries = input["entries"].as_array().unwrap();
        assert_eq!(entries.len(), want.len());
        for (entry, (kept, exact, folded)) in entries.iter().zip(want) {
            let why = entry["why"].as_str().unwrap();
            assert_eq!(why.starts_with("kept"), kept, "{why}");
            let id = list(entry["list_id"].as_str().unwrap());
            let t = first_16(&entry["plate_token"]);
            let f = first_16(&entry["plate_token_folded"]);
            assert_eq!(l.lookup(&t, &f, now), exact, "{why}");
            assert_eq!(l.lookup(&tok(NONE), &f, now), folded, "{why}");
            // An entry behind an earlier one never decides, so look at it too.
            let held = l.exact.get(&t).into_iter().flatten();
            let held: Vec<&Entry> = held.filter(|e| e.list_id == id).collect();
            assert_eq!(held.len(), usize::from(kept), "{why}");
            if let ([held], Some(_)) = (held.as_slice(), entry["expires_at"].as_str()) {
                assert_eq!(held.expires, Some(unix(&entry["expires_at"])), "{why}");
            }
        }
    }

    /// Prints the time of one lookup in a full list. Run with `--release`,
    /// `--ignored` and `--nocapture`.
    #[test]
    #[ignore = "timing, not a check"]
    fn time_one_lookup_in_a_full_list() {
        use std::hint::black_box;
        let full = largest(MAX_ENTRIES);
        let started = std::time::Instant::now();
        let l = PlateLists::parse(full.as_bytes()).unwrap();
        println!("parse {} bytes: {:?}", full.len(), started.elapsed());
        const ROUNDS: u32 = 1_000_000;
        let time = |what: &str, exact: fn(u128) -> u128, folded: fn(u128) -> u128| {
            let started = std::time::Instant::now();
            for i in 0..u128::from(ROUNDS) {
                let i = i % MAX_ENTRIES as u128;
                let (t, f) = (exact(i).to_be_bytes(), folded(i).to_be_bytes());
                black_box(l.lookup(black_box(&t), black_box(&f), NOW));
            }
            println!("{what}: {:?} per lookup", started.elapsed() / ROUNDS);
        };
        time("exact hit", |i| i, |i| !i);
        time("folded hit", |i| i + (1 << 64), |i| !i);
        time("miss", |i| i + (1 << 64), |i| i + (1 << 64));
    }
}
