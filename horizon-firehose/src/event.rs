//! Typed events and JSON serialization per DESIGN.md §4.
//!
//! Each variant maps directly to one of the firehose event types we
//! republish to Redis. Field order matches the schema for cosmetic
//! reasons (serde_json preserves insertion order). Optional fields are
//! `Option<T>` and serialize as JSON `null` when None — `_relay` is
//! always emitted regardless of single- or multi-relay deployment.
//!
//! Encoding rules (per DESIGN.md §4 "Encoding rules"):
//! - CIDs: emitted as the multibase-base32-lower string form (e.g.
//!   `bafyrei…`). ATProto's data model spec blesses CIDv1 exclusively
//!   (DASL: codec `dag-cbor (0x71)` or `raw (0x55)`, SHA-256), so the
//!   string form *is* the transmitted form — no version-preservation
//!   logic is needed. proto-blue's CBOR decoder hard-rejects any
//!   non-v1 input rather than silently normalising, so a hypothetical
//!   v0 CID would surface as a decode error rather than a quiet data
//!   change. Verified empirically against 79,651 CIDs in 1000
//!   captured fixtures: 100% v1, 0% v0.
//! - Bytes: emitted as lowercase hex (no `0x` prefix). Performed by
//!   the decoder when constructing the JSON record body, not here.
//! - Timestamps: pass-through strings — the firehose hands us ISO 8601
//!   already. We do not reformat.
//! - Unknown record `$type` values: the record body is a
//!   `serde_json::Value` so unknown shapes round-trip unchanged.

use serde::ser::SerializeStruct;
use serde::{Deserialize, Serialize, Serializer};

#[derive(Debug, Clone, Serialize)]
#[serde(untagged)]
pub enum Event {
    Commit(CommitEvent),
    Identity(IdentityEvent),
    Account(AccountEvent),
    Handle(HandleEvent),
    Tombstone(TombstoneEvent),
    /// `#sync`, published only with `publisher.publish_sync = true`.
    Sync(SyncEvent),
    /// A loss point, published only with `publisher.publish_resume =
    /// true`. Built by the publisher, never decoded from a frame, and
    /// XADDed without a stream-level `seq`.
    Resume(ResumeEvent),
}

impl Event {
    /// Stream-field "type" string per DESIGN.md §4 Redis stream format.
    pub fn type_name(&self) -> &'static str {
        match self {
            Event::Commit(_) => "commit",
            Event::Identity(_) => "identity",
            Event::Account(_) => "account",
            Event::Handle(_) => "handle",
            Event::Tombstone(_) => "tombstone",
            Event::Sync(_) => "sync",
            Event::Resume(_) => "resume",
        }
    }

    pub fn relay(&self) -> &str {
        match self {
            Event::Commit(e) => &e.relay,
            Event::Identity(e) => &e.relay,
            Event::Account(e) => &e.relay,
            Event::Handle(e) => &e.relay,
            Event::Tombstone(e) => &e.relay,
            Event::Sync(e) => &e.relay,
            Event::Resume(e) => &e.relay,
        }
    }

    /// The DID the event is about: `repo` on a commit, `did` on the
    /// other frame types. `None` for `resume`, which is about a relay.
    pub fn did(&self) -> Option<&str> {
        match self {
            Event::Commit(e) => Some(&e.repo),
            Event::Identity(e) => Some(&e.did),
            Event::Account(e) => Some(&e.did),
            Event::Handle(e) => Some(&e.did),
            Event::Tombstone(e) => Some(&e.did),
            Event::Sync(e) => Some(&e.did),
            Event::Resume(_) => None,
        }
    }

    pub fn to_json_bytes(&self) -> serde_json::Result<Vec<u8>> {
        serde_json::to_vec(self)
    }

    /// Serialise with the `_cap` field appended as the last key.
    /// `cap_field` is [`Capabilities::field_bytes`]: `"_cap":{…}`,
    /// computed once at startup. Every event serialises as a non-empty
    /// JSON object (all carry `_relay`), so splicing before the closing
    /// brace is always valid and avoids building a `serde_json::Value`
    /// per event.
    pub fn to_json_bytes_with_cap(&self, cap_field: &[u8]) -> serde_json::Result<Vec<u8>> {
        Ok(splice_cap(serde_json::to_vec(self)?, cap_field))
    }
}

/// Append `cap_field` (`"_cap":{…}`) as the last key of a serialised,
/// non-empty JSON object.
fn splice_cap(mut bytes: Vec<u8>, cap_field: &[u8]) -> Vec<u8> {
    debug_assert_eq!(bytes.last(), Some(&b'}'));
    bytes.pop();
    bytes.push(b',');
    bytes.extend_from_slice(cap_field);
    bytes.push(b'}');
    bytes
}

/// What this sidecar puts on the stream, stamped on every entry as
/// `_cap` so a consumer can tell from any single entry what to expect:
/// `{"v": 1, "caps": [...], "record_types": [...]}`. `caps` lists the
/// enabled optional behaviours in a fixed order; `record_types` is
/// present only when the record filter is non-empty. An entry with no
/// `_cap` at all comes from a sidecar older than 0.2.0.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Capabilities {
    /// `publisher.publish_sync`.
    pub sync: bool,
    /// `publisher.publish_resume`.
    pub resume: bool,
    /// `filter.forward_opless_commits`.
    pub opless_filtered: bool,
    /// `filter.record_types`.
    pub record_types: Vec<String>,
    /// `repos.mode = "tracked"`.
    pub tracked: bool,
    /// `repos.backfill` in tracked mode.
    pub backfill: bool,
    /// `verify.mode = "drop"`.
    pub verified: bool,
}

impl Capabilities {
    pub const VERSION: u32 = 1;

    pub fn caps(&self) -> Vec<&'static str> {
        let mut caps = Vec::new();
        if self.sync {
            caps.push("sync");
        }
        if self.resume {
            caps.push("resume");
        }
        if self.opless_filtered {
            caps.push("oplessFiltered");
        }
        // 0.3.0 caps, appended after the 0.2.0 ones in this order.
        if self.tracked {
            caps.push("tracked");
        }
        if self.backfill {
            caps.push("backfill");
        }
        if self.verified {
            caps.push("verified");
        }
        caps
    }

    pub fn to_json(&self) -> serde_json::Value {
        let mut v = serde_json::json!({ "v": Self::VERSION, "caps": self.caps() });
        if !self.record_types.is_empty() {
            v["record_types"] = serde_json::json!(self.record_types);
        }
        v
    }

    /// `"_cap":{…}` as bytes, for [`Event::to_json_bytes_with_cap`].
    pub fn field_bytes(&self) -> Vec<u8> {
        let mut out = b"\"_cap\":".to_vec();
        out.extend_from_slice(self.to_json().to_string().as_bytes());
        out
    }
}

/// A `#commit` frame. Serialised by hand (below) so the entry carries
/// `"live": true` just before `_relay` without a struct field that
/// could ever hold `false`: every `commit` entry is a live event.
/// Snapshot records travel in [`BackfillEvent`] instead.
#[derive(Debug, Clone, Deserialize)]
pub struct CommitEvent {
    pub repo: String,
    pub commit: String,
    pub rev: String,
    /// The `#commit` frame's `since`: the rev of the repo's previous
    /// commit, or null (the repo's first commit, or a frame that did
    /// not carry a string). Consumers use it to tell whether they have
    /// seen every commit of a repo in sequence.
    pub since: Option<String>,
    pub ops: Vec<Operation>,
    pub time: String,
    #[serde(rename = "_relay")]
    pub relay: String,
}

impl Serialize for CommitEvent {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut st = serializer.serialize_struct("CommitEvent", 8)?;
        st.serialize_field("repo", &self.repo)?;
        st.serialize_field("commit", &self.commit)?;
        st.serialize_field("rev", &self.rev)?;
        st.serialize_field("since", &self.since)?;
        st.serialize_field("ops", &self.ops)?;
        st.serialize_field("time", &self.time)?;
        st.serialize_field("live", &true)?;
        st.serialize_field("_relay", &self.relay)?;
        st.end()
    }
}

/// One record operation. `path` is `collection/rkey`; the serialised
/// form also carries the two halves as `collection` and `rkey`, placed
/// just after `path`, so a delete is self-describing without parsing.
/// They are derived at serialisation time and cannot disagree with
/// `path`.
#[derive(Debug, Clone, Deserialize)]
pub struct Operation {
    pub action: String,
    pub path: String,
    pub cid: Option<String>,
    pub record: Option<serde_json::Value>,
}

impl Operation {
    /// `(collection, rkey)` split from `path` at the first `/`. A path
    /// with no `/` is all collection, with an empty rkey.
    pub fn collection_and_rkey(&self) -> (&str, &str) {
        self.path.split_once('/').unwrap_or((&self.path, ""))
    }
}

impl Serialize for Operation {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let (collection, rkey) = self.collection_and_rkey();
        let mut st = serializer.serialize_struct("Operation", 6)?;
        st.serialize_field("action", &self.action)?;
        st.serialize_field("path", &self.path)?;
        st.serialize_field("collection", collection)?;
        st.serialize_field("rkey", rkey)?;
        st.serialize_field("cid", &self.cid)?;
        st.serialize_field("record", &self.record)?;
        st.end()
    }
}

/// One chunk of a repo snapshot, published as a `backfill` entry with
/// no stream-level `seq`. Chunks of one generation are numbered
/// contiguously from 0 and the final one has `last: true`; an empty
/// repo is a single chunk with no ops. Every op is a `create`. The
/// serialised form ends with `"live": false, "_relay": null`.
#[derive(Debug, Clone)]
pub struct BackfillEvent {
    /// The repo's DID.
    pub repo: String,
    /// CID of the commit the snapshot was taken at.
    pub commit: String,
    /// Rev of that commit.
    pub rev: String,
    /// Backfill generation, serialised as `gen`.
    pub generation: u64,
    /// 0-based index within this generation.
    pub chunk: u64,
    pub last: bool,
    pub ops: Vec<Operation>,
    /// When the repo was fetched.
    pub time: String,
}

impl BackfillEvent {
    /// Stream-field `type` of a backfill entry.
    pub const TYPE_NAME: &'static str = "backfill";

    /// Serialise with `_cap` as the last key, like
    /// [`Event::to_json_bytes_with_cap`].
    pub fn to_json_bytes_with_cap(&self, cap_field: &[u8]) -> serde_json::Result<Vec<u8>> {
        Ok(splice_cap(serde_json::to_vec(self)?, cap_field))
    }
}

impl Serialize for BackfillEvent {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut st = serializer.serialize_struct("BackfillEvent", 10)?;
        st.serialize_field("repo", &self.repo)?;
        st.serialize_field("commit", &self.commit)?;
        st.serialize_field("rev", &self.rev)?;
        st.serialize_field("gen", &self.generation)?;
        st.serialize_field("chunk", &self.chunk)?;
        st.serialize_field("last", &self.last)?;
        st.serialize_field("ops", &self.ops)?;
        st.serialize_field("time", &self.time)?;
        st.serialize_field("live", &false)?;
        st.serialize_field("_relay", &None::<&str>)?;
        st.end()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IdentityEvent {
    pub did: String,
    pub handle: Option<String>,
    #[serde(rename = "_relay")]
    pub relay: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AccountEvent {
    pub did: String,
    pub active: bool,
    pub status: Option<String>,
    #[serde(rename = "_relay")]
    pub relay: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HandleEvent {
    pub did: String,
    pub handle: String,
    #[serde(rename = "_relay")]
    pub relay: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TombstoneEvent {
    pub did: String,
    #[serde(rename = "_relay")]
    pub relay: String,
}

/// `#sync`: a repo's current head, announced without operations.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncEvent {
    pub did: String,
    pub rev: String,
    /// The frame's `time`, or null if it did not carry a string.
    pub time: Option<String>,
    #[serde(rename = "_relay")]
    pub relay: String,
}

/// Why a `resume` entry was published.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResumeReason {
    /// The relay rejected the cursor as stale (`OutdatedCursor`, under
    /// `on_stale_cursor = "live_tip"`) and continued from its oldest
    /// retained event.
    OutdatedCursor,
    /// A dial went out with no saved cursor for the relay, so the
    /// relay started at its live tip.
    NoSavedCursor,
    /// The replay guard concluded the relay reset its numbering and
    /// rebased the cursor (`on_stale_cursor = "live_tip"`).
    RelaySeqReset,
}

impl ResumeReason {
    /// The name the reason has in a `resume` entry, and in logs.
    pub fn as_str(self) -> &'static str {
        match self {
            ResumeReason::OutdatedCursor => "outdated_cursor",
            ResumeReason::NoSavedCursor => "no_saved_cursor",
            ResumeReason::RelaySeqReset => "relay_seq_reset",
        }
    }
}

/// A loss point on one relay. Events with seqs in
/// `[first_lost_seq, continues_from)` were not published. Either bound
/// can be unknown: `saved_cursor` and `first_lost_seq` are null when
/// there was no cursor for the relay yet.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResumeEvent {
    pub reason: ResumeReason,
    /// The relay's published cursor before the loss.
    pub saved_cursor: Option<u64>,
    /// First seq not published.
    pub first_lost_seq: Option<u64>,
    /// Seq of the first event after the loss.
    pub continues_from: u64,
    #[serde(rename = "_relay")]
    pub relay: String,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn commit_event_serialises_with_relay_and_field_order() {
        let ev = Event::Commit(CommitEvent {
            repo: "did:plc:abc".into(),
            commit: "bafy".into(),
            rev: "3kxxx".into(),
            since: Some("3kwww".into()),
            ops: vec![Operation {
                action: "create".into(),
                path: "app.bsky.feed.post/abc".into(),
                cid: Some("bafy123".into()),
                record: Some(json!({"$type": "app.bsky.feed.post", "text": "hello"})),
            }],
            time: "2026-04-19T00:00:00.000Z".into(),
            relay: "ws://relay.test".into(),
        });
        let v = serde_json::to_value(&ev).unwrap();
        assert_eq!(v["repo"], "did:plc:abc");
        assert_eq!(v["since"], "3kwww");
        assert_eq!(v["_relay"], "ws://relay.test");
        assert_eq!(v["ops"][0]["record"]["text"], "hello");
        assert_eq!(ev.type_name(), "commit");
    }

    #[test]
    fn delete_op_emits_explicit_nulls_not_omitted_fields() {
        let op = Operation {
            action: "delete".into(),
            path: "app.bsky.feed.like/xyz".into(),
            cid: None,
            record: None,
        };
        let v = serde_json::to_value(&op).unwrap();
        // Both must be present in the object as JSON null per
        // DESIGN.md §4 "Null fields are emitted as JSON null, not
        // omitted."
        assert!(v.as_object().unwrap().contains_key("cid"));
        assert!(v.as_object().unwrap().contains_key("record"));
        assert!(v["cid"].is_null());
        assert!(v["record"].is_null());
    }

    fn tombstone() -> Event {
        Event::Tombstone(TombstoneEvent {
            did: "did:plc:abc".into(),
            relay: "ws://r".into(),
        })
    }

    #[test]
    fn cap_with_nothing_enabled_is_version_and_empty_caps() {
        let caps = Capabilities::default();
        assert_eq!(caps.to_json(), json!({"v": 1, "caps": []}));
        let bytes = tombstone()
            .to_json_bytes_with_cap(&caps.field_bytes())
            .unwrap();
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(v["_cap"], json!({"v": 1, "caps": []}));
        assert_eq!(v["did"], "did:plc:abc");
        assert_eq!(v["_relay"], "ws://r");
    }

    #[test]
    fn cap_lists_enabled_caps_in_fixed_order_and_record_types_only_when_filtering() {
        let all = Capabilities {
            sync: true,
            resume: true,
            opless_filtered: true,
            record_types: vec!["app.bsky.feed.post".into()],
            ..Capabilities::default()
        };
        assert_eq!(
            all.to_json(),
            json!({
                "v": 1,
                "caps": ["sync", "resume", "oplessFiltered"],
                "record_types": ["app.bsky.feed.post"],
            })
        );
        let unfiltered = Capabilities {
            sync: true,
            ..Capabilities::default()
        };
        let v = unfiltered.to_json();
        assert_eq!(v["caps"], json!(["sync"]));
        assert!(v.get("record_types").is_none());
    }

    #[test]
    fn cap_is_appended_to_every_event_kind_as_valid_json() {
        let cap = Capabilities::default().field_bytes();
        let events = vec![
            tombstone(),
            Event::Sync(SyncEvent {
                did: "did:plc:abc".into(),
                rev: "3kaaa".into(),
                time: None,
                relay: "ws://r".into(),
            }),
            Event::Resume(ResumeEvent {
                reason: ResumeReason::NoSavedCursor,
                saved_cursor: None,
                first_lost_seq: None,
                continues_from: 7,
                relay: "ws://r".into(),
            }),
        ];
        for ev in events {
            let bytes = ev.to_json_bytes_with_cap(&cap).unwrap();
            let v: serde_json::Value = serde_json::from_slice(&bytes)
                .unwrap_or_else(|e| panic!("{} not valid JSON: {e}", ev.type_name()));
            assert_eq!(v["_cap"]["v"], 1, "{}", ev.type_name());
        }
    }

    #[test]
    fn sync_and_resume_serialise_with_explicit_nulls() {
        let sync = serde_json::to_value(Event::Sync(SyncEvent {
            did: "did:plc:abc".into(),
            rev: "3kaaa".into(),
            time: None,
            relay: "ws://r".into(),
        }))
        .unwrap();
        assert_eq!(sync["rev"], "3kaaa");
        assert!(sync.as_object().unwrap().contains_key("time"));

        let resume = Event::Resume(ResumeEvent {
            reason: ResumeReason::OutdatedCursor,
            saved_cursor: Some(10),
            first_lost_seq: Some(11),
            continues_from: 50,
            relay: "ws://r".into(),
        });
        assert_eq!(resume.type_name(), "resume");
        let v = serde_json::to_value(&resume).unwrap();
        assert_eq!(v["reason"], "outdated_cursor");
        assert_eq!(v["saved_cursor"], 10);
        assert_eq!(v["first_lost_seq"], 11);
        assert_eq!(v["continues_from"], 50);
        assert_eq!(v["_relay"], "ws://r");
    }

    /// Logs use `as_str`; it must be the name the stream entry carries.
    #[test]
    fn a_resume_reason_has_one_name_in_logs_and_on_the_stream() {
        for reason in [
            ResumeReason::OutdatedCursor,
            ResumeReason::NoSavedCursor,
            ResumeReason::RelaySeqReset,
        ] {
            assert_eq!(
                serde_json::to_value(reason).unwrap(),
                serde_json::Value::String(reason.as_str().into())
            );
        }
    }

    #[test]
    fn identity_event_with_null_handle_emits_null() {
        let ev = Event::Identity(IdentityEvent {
            did: "did:plc:abc".into(),
            handle: None,
            relay: "ws://r".into(),
        });
        let v = serde_json::to_value(&ev).unwrap();
        assert!(v.as_object().unwrap().contains_key("handle"));
        assert!(v["handle"].is_null());
    }

    // ─── 0.3.0: additive fields, backfill entries, new caps ───────────

    /// The 0.2.0 layout of a commit entry, kept only to pin what
    /// "additive" means.
    #[derive(Serialize)]
    struct CommitV02<'a> {
        repo: &'a str,
        commit: &'a str,
        rev: &'a str,
        since: &'a Option<String>,
        ops: Vec<OperationV02<'a>>,
        time: &'a str,
        #[serde(rename = "_relay")]
        relay: &'a str,
    }

    #[derive(Serialize)]
    struct OperationV02<'a> {
        action: &'a str,
        path: &'a str,
        cid: &'a Option<String>,
        record: &'a Option<serde_json::Value>,
    }

    fn sample_commit() -> CommitEvent {
        CommitEvent {
            repo: "did:plc:abc".into(),
            commit: "bafycommit".into(),
            rev: "3kxxx".into(),
            since: None,
            ops: vec![
                Operation {
                    action: "create".into(),
                    path: "app.bsky.feed.post/3kaaa".into(),
                    cid: Some("bafyrecord".into()),
                    record: Some(json!({"$type": "app.bsky.feed.post", "text": "hi"})),
                },
                Operation {
                    action: "delete".into(),
                    path: "app.bsky.feed.like/3kbbb".into(),
                    cid: None,
                    record: None,
                },
            ],
            time: "2026-04-19T00:00:00.000Z".into(),
            relay: "ws://relay.test".into(),
        }
    }

    #[test]
    fn commit_serialises_live_before_relay_and_collection_rkey_after_path() {
        let bytes = Event::Commit(sample_commit()).to_json_bytes().unwrap();
        let text = String::from_utf8(bytes).unwrap();
        assert_eq!(
            text,
            concat!(
                r#"{"repo":"did:plc:abc","commit":"bafycommit","rev":"3kxxx","since":null,"ops":["#,
                r#"{"action":"create","path":"app.bsky.feed.post/3kaaa","#,
                r#""collection":"app.bsky.feed.post","rkey":"3kaaa","cid":"bafyrecord","#,
                r#""record":{"$type":"app.bsky.feed.post","text":"hi"}},"#,
                r#"{"action":"delete","path":"app.bsky.feed.like/3kbbb","#,
                r#""collection":"app.bsky.feed.like","rkey":"3kbbb","cid":null,"record":null}],"#,
                r#""time":"2026-04-19T00:00:00.000Z","live":true,"_relay":"ws://relay.test"}"#,
            )
        );
    }

    #[test]
    fn commit_without_the_additive_fields_is_byte_identical_to_the_0_2_0_layout() {
        let c = sample_commit();
        let new = String::from_utf8(Event::Commit(c.clone()).to_json_bytes().unwrap()).unwrap();
        let old = serde_json::to_string(&CommitV02 {
            repo: &c.repo,
            commit: &c.commit,
            rev: &c.rev,
            since: &c.since,
            ops: c
                .ops
                .iter()
                .map(|o| OperationV02 {
                    action: &o.action,
                    path: &o.path,
                    cid: &o.cid,
                    record: &o.record,
                })
                .collect(),
            time: &c.time,
            relay: &c.relay,
        })
        .unwrap();
        // Cut exactly the three additive fields out of the new bytes.
        let mut stripped = new.replace(r#""live":true,"#, "");
        for op in &c.ops {
            let (collection, rkey) = op.collection_and_rkey();
            stripped = stripped.replacen(
                &format!(r#""collection":"{collection}","rkey":"{rkey}","#),
                "",
                1,
            );
        }
        assert_ne!(new, old, "the additive fields must be present");
        assert_eq!(stripped, old);
    }

    #[test]
    fn non_commit_events_serialise_exactly_as_in_0_2_0() {
        let id = Event::Identity(IdentityEvent {
            did: "did:plc:abc".into(),
            handle: None,
            relay: "ws://r".into(),
        });
        assert_eq!(
            String::from_utf8(id.to_json_bytes().unwrap()).unwrap(),
            r#"{"did":"did:plc:abc","handle":null,"_relay":"ws://r"}"#
        );
        let acct = Event::Account(AccountEvent {
            did: "did:plc:abc".into(),
            active: false,
            status: Some("takendown".into()),
            relay: "ws://r".into(),
        });
        assert_eq!(
            String::from_utf8(acct.to_json_bytes().unwrap()).unwrap(),
            r#"{"did":"did:plc:abc","active":false,"status":"takendown","_relay":"ws://r"}"#
        );
    }

    #[test]
    fn collection_and_rkey_split_at_the_first_slash() {
        let op = |path: &str| Operation {
            action: "delete".into(),
            path: path.into(),
            cid: None,
            record: None,
        };
        assert_eq!(op("a.b.c/xyz").collection_and_rkey(), ("a.b.c", "xyz"));
        assert_eq!(op("a.b.c/x/y").collection_and_rkey(), ("a.b.c", "x/y"));
        assert_eq!(op("noslash").collection_and_rkey(), ("noslash", ""));
    }

    #[test]
    fn commit_round_trips_through_its_own_json() {
        // The serialised form (with the derived fields) must read back
        // into the same event.
        let bytes = Event::Commit(sample_commit()).to_json_bytes().unwrap();
        let back: CommitEvent = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(back.ops.len(), 2);
        assert_eq!(back.ops[1].path, "app.bsky.feed.like/3kbbb");
        assert_eq!(
            Event::Commit(back).to_json_bytes().unwrap(),
            bytes,
            "re-serialising must reproduce the same bytes"
        );
    }

    #[test]
    fn backfill_entry_has_the_documented_field_order_and_null_relay() {
        let ev = BackfillEvent {
            repo: "did:plc:abc".into(),
            commit: "bafycommit".into(),
            rev: "3kxxx".into(),
            generation: 7,
            chunk: 0,
            last: true,
            ops: vec![Operation {
                action: "create".into(),
                path: "app.bsky.feed.post/3kaaa".into(),
                cid: Some("bafyrecord".into()),
                record: Some(json!({"text": "hi"})),
            }],
            time: "2026-11-27T00:00:00.000Z".into(),
        };
        let cap = Capabilities {
            tracked: true,
            backfill: true,
            ..Capabilities::default()
        };
        let text =
            String::from_utf8(ev.to_json_bytes_with_cap(&cap.field_bytes()).unwrap()).unwrap();
        assert_eq!(
            text,
            concat!(
                r#"{"repo":"did:plc:abc","commit":"bafycommit","rev":"3kxxx","gen":7,"chunk":0,"#,
                r#""last":true,"ops":[{"action":"create","path":"app.bsky.feed.post/3kaaa","#,
                r#""collection":"app.bsky.feed.post","rkey":"3kaaa","cid":"bafyrecord","#,
                r#""record":{"text":"hi"}}],"time":"2026-11-27T00:00:00.000Z","live":false,"#,
                r#""_relay":null,"_cap":{"caps":["tracked","backfill"],"v":1}}"#,
            )
        );
        assert_eq!(BackfillEvent::TYPE_NAME, "backfill");
    }

    #[test]
    fn empty_repo_backfill_is_one_entry_with_no_ops() {
        let ev = BackfillEvent {
            repo: "did:plc:abc".into(),
            commit: "bafycommit".into(),
            rev: "3kxxx".into(),
            generation: 1,
            chunk: 0,
            last: true,
            ops: vec![],
            time: "t".into(),
        };
        let v = serde_json::to_value(&ev).unwrap();
        assert_eq!(v["ops"], json!([]));
        assert_eq!(v["last"], true);
        assert_eq!(v["live"], false);
        assert!(v["_relay"].is_null());
    }

    #[test]
    fn new_caps_follow_the_0_2_0_caps_in_fixed_order_and_v_stays_1() {
        let all = Capabilities {
            sync: true,
            resume: true,
            opless_filtered: true,
            tracked: true,
            backfill: true,
            verified: true,
            record_types: vec![],
        };
        assert_eq!(
            all.to_json(),
            json!({
                "v": 1,
                "caps": ["sync", "resume", "oplessFiltered", "tracked", "backfill", "verified"],
            })
        );
        // Defaults are unchanged from 0.2.0, byte for byte.
        assert_eq!(
            Capabilities::default().field_bytes(),
            br#""_cap":{"caps":[],"v":1}"#.to_vec()
        );
    }
}
