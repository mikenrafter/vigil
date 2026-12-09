//! Role table and agent caps in the dispatch advice (spec UWT-6d).
//!
//! `hold add` and `vigil advice` already carry the quota verdicts; this adds
//! two more kinds of advice from the owner's file `dispatch-roles.json`:
//! a run whose model is not one the role table names for its kind, and a
//! Claude run that takes the Claude worker or reviewer count over its cap.
//! Both are advice, never a refusal, and both stay silent whenever the file,
//! the item's `kind` or its `model` is missing or unrecognised.

use super::{OpenItem, QuotaPool, is_live_hold};
use crate::{
    advisory_eval::{Advice, AdviceKind},
    clock::Timestamp,
    engine::Vigil,
};
use serde::Deserialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    io::Read as _,
    path::Path,
};

/// The largest config file read.
const MAX_CONFIG_BYTES: u64 = 64 * 1024;

/// The kind that counts as a reviewer for the caps; every other listed kind is a worker.
const REVIEW_KIND: &str = "review";

/// The cap names the file may carry.
const CAP_NAMES: [&str; 2] = ["claude-worker", "claude-reviewer"];

/// `$XDG_CONFIG_HOME/vigil/dispatch-roles.json`, validated.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RoleFile {
    roles: BTreeMap<String, Vec<String>>,
    caps: BTreeMap<String, u32>,
}

/// The validated table. Kinds are lowercased for lookup. Each model list
/// keeps the owner's spelling for the message; `tokens` lowercases at match.
struct RoleTable {
    roles: BTreeMap<String, Vec<String>>,
    caps: BTreeMap<String, u32>,
}

enum Loaded {
    /// No file: say nothing.
    Absent,
    Table(RoleTable),
    Broken(String),
}

fn load(path: Option<&Path>) -> Loaded {
    let Some(path) = path else { return Loaded::Absent };
    let mut bytes = Vec::new();
    let read = std::fs::File::open(path).and_then(|file| file.take(MAX_CONFIG_BYTES + 1).read_to_end(&mut bytes));
    match read {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Loaded::Absent,
        Err(error) => return Loaded::Broken(format!("cannot read {}: {error}", path.display())),
        Ok(_) if bytes.len() as u64 > MAX_CONFIG_BYTES => {
            return Loaded::Broken(format!("{} is larger than {MAX_CONFIG_BYTES} bytes", path.display()));
        }
        Ok(_) => {}
    }
    let file: RoleFile = match serde_json::from_slice(&bytes) {
        Ok(file) => file,
        Err(error) => return Loaded::Broken(format!("{}: {error}", path.display())),
    };
    if let Some(name) = file.caps.keys().find(|name| !CAP_NAMES.contains(&name.as_str())) {
        return Loaded::Broken(format!("{}: unknown cap {name:?} (known: {})", path.display(), CAP_NAMES.join(", ")));
    }
    let mut roles = BTreeMap::new();
    for (kind, models) in file.roles {
        if models.is_empty() || models.iter().any(|model| tokens(model).is_empty()) {
            return Loaded::Broken(format!("{}: role {kind:?} needs at least one model name", path.display()));
        }
        roles.insert(kind.trim().to_ascii_lowercase(), models);
    }
    Loaded::Table(RoleTable { roles, caps: file.caps })
}

/// A model spelling as lowercase alphanumeric words: `claude-opus-5-5` is
/// `claude opus 5 5`, so the family `opus` matches by word, not by substring.
fn tokens(name: &str) -> Vec<String> {
    name.to_ascii_lowercase().split(|c: char| !c.is_ascii_alphanumeric()).filter(|word| !word.is_empty()).map(str::to_owned).collect()
}

/// Does `model` name `family`: its words contain the family's words in a row.
fn names_family(model: &[String], family: &str) -> bool {
    let family = tokens(family);
    !family.is_empty() && model.windows(family.len()).any(|window| window == family.as_slice())
}

impl RoleTable {
    /// A model is recognised when a provider claims it or the table names it
    /// somewhere; `mystery-9000` is neither, so nothing is said about it.
    fn knows(&self, model: &str) -> bool {
        let words = tokens(model);
        super::provider_of_model(model).is_some() || self.roles.values().flatten().any(|family| names_family(&words, family))
    }
}

/// One open item the table can judge: a known model and a listed kind.
struct Classified<'a> {
    item: &'a OpenItem,
    kind: &'a str,
    model: &'a str,
    allowed: &'a [String],
    exception: Option<&'a str>,
    /// `claude-worker` or `claude-reviewer`, for a Claude-pool item.
    cap: Option<&'static str>,
}

fn classify<'a>(table: &'a RoleTable, item: &'a OpenItem) -> Option<Classified<'a>> {
    let kind = item.meta.get("kind")?.trim();
    let model = item.meta.get("model")?.trim();
    let allowed = table.roles.get(&kind.to_ascii_lowercase())?;
    if model.is_empty() || !table.knows(model) {
        return None;
    }
    // Never infer an exception: only a non-empty reason counts.
    let exception = item.meta.get("role-exception").map(|reason| reason.trim()).filter(|reason| !reason.is_empty());
    let claude = QuotaPool::for_item(&item.meta).0 == Some(QuotaPool::Claude);
    let cap = claude.then(|| if kind.eq_ignore_ascii_case(REVIEW_KIND) { "claude-reviewer" } else { "claude-worker" });
    Some(Classified { item, kind, model, allowed, exception, cap })
}

fn entry(id: String, kind: AdviceKind, message: String, at: Timestamp) -> Advice {
    Advice { id, kind, message, checked_at: at, value: None, resets_at: None, resets_error: None, window: None, unit: None }
}

impl Vigil {
    /// CLAIM(dispatch-role-cap): advice that a run breaks the owner's role
    /// table or Claude agent cap, from `dispatch-roles.json`: one `role-<label>`
    /// entry for a model the table does not list for the item's `kind`, one
    /// `cap-claude-<worker|reviewer>` entry when live Claude items of that
    /// class (across every live hold, an excepted item included) exceed the
    /// cap. An item with `meta.role-exception` is not warned and its reason
    /// is echoed once. No file, `kind` or recognised `model`: no entry; a
    /// broken file: one `dispatch-roles unavailable` entry. `only` limits
    /// the advice to that item (`hold add`); `None` is every open item
    /// (`vigil advice`) [spec UWT-6d;
    /// owners_two_opus_workers_warn_across_holds_without_refusing_dispatch].
    pub(crate) fn dispatch_role_advice(&self, only: Option<(&str, &str)>) -> Vec<Advice> {
        let now = self.clock.now();
        let table = match load(self.config.dispatch_roles_file.as_deref()) {
            Loaded::Absent => return Vec::new(),
            Loaded::Broken(reason) => return vec![entry("dispatch-roles".into(), AdviceKind::Unavailable, format!("dispatch-roles unavailable: {reason}"), now)],
            Loaded::Table(table) => table,
        };
        // ↳ CLAIM(dispatch-role-cap): an ended item or a released hold is not read here, so it stops counting at once.
        let items = self.live_items_for_roles(now);
        let classified: Vec<Classified> = items.iter().filter_map(|item| classify(&table, item)).collect();
        let mut counted: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
        for item in &classified {
            if let Some(cap) = item.cap {
                counted.entry(cap).or_default().insert(item.item.label.as_str());
            }
        }
        let mut advice = Vec::new();
        for item in classified.iter().filter(|item| only.is_none_or(|(watch, label)| item.item.watch == watch && item.item.label == label)) {
            let label = &item.item.label;
            if let Some(reason) = item.exception {
                advice.push(entry(
                    format!("role-exception-{label}"),
                    AdviceKind::Advice,
                    format!("{label}: the owner's role exception stands for this run ({reason}); role and cap checks skipped."),
                    now,
                ));
                continue;
            }
            if !item.allowed.iter().any(|family| names_family(&tokens(item.model), family)) {
                advice.push(entry(
                    format!("role-{label}"),
                    AdviceKind::Advice,
                    format!(
                        "{label}: {} runs go to {} here, not {}. Stop the run and hand it to one of those, or record the owner's exception.",
                        item.kind,
                        item.allowed.join(", "),
                        item.model
                    ),
                    now,
                ));
            }
            let Some(cap_name) = item.cap else { continue };
            let live = &counted[cap_name];
            let Some(&cap) = table.caps.get(cap_name) else { continue };
            if live.len() as u64 > u64::from(cap) {
                let role = cap_name.strip_prefix("claude-").unwrap_or(cap_name);
                let (noun, verb) = if live.len() == 1 { (role.to_owned(), "is") } else { (format!("{role}s"), "are") };
                let count = live.len();
                advice.push(entry(
                    format!("cap-{cap_name}"),
                    AdviceKind::Advice,
                    format!(
                        "{label}: {count} Claude {noun} {verb} live ({}), cap {cap}. Queue this run or stop one.",
                        live.iter().copied().collect::<Vec<_>>().join(", ")
                    ),
                    now,
                ));
            }
        }
        advice
    }

    fn live_items_for_roles(&self, now: Timestamp) -> Vec<OpenItem> {
        let watches = self.store.list().unwrap_or_default();
        watches
            .iter()
            .filter(|watch| is_live_hold(watch, now))
            .flat_map(|watch| {
                watch.items.iter().flatten().filter(|item| item.ended_at.is_none()).map(|item| OpenItem {
                    watch: watch.spec.id.to_string(),
                    label: item.label.clone(),
                    added_at: item.added_at,
                    meta: item.meta.clone(),
                    pool: None,
                    unknown_harness: None,
                })
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_documented_example_config_loads() {
        // why: the README and spec point owners at this file as their starting point.
        // catches: an example that the strict loader rejects.
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("docs/dispatch-roles.example.json");
        let Loaded::Table(table) = load(Some(&path)) else { panic!("example config must load") };
        assert_eq!(table.caps["claude-worker"], 1);
        assert_eq!(table.roles["review"], ["opus", "fable", "neon", "sol"]);
    }

    #[test]
    fn a_family_matches_whole_words_only() {
        // why: `sol` must not claim `solo-9` or `console`; a substring match would wave a wrong model through.
        // catches: substring matching of model families.
        let words = |model: &str| tokens(model);
        assert!(names_family(&words("gpt-6.1-sol"), "sol"));
        assert!(names_family(&words("Claude-Opus-5-5"), "opus"));
        assert!(!names_family(&words("solo-9"), "sol"));
        assert!(!names_family(&words("console"), "sol"));
        assert!(!names_family(&words("opus"), ""));
    }
}
