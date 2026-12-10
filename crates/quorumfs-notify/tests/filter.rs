//! The filter matcher against a model (DESIGN.md, Testing strategy).

use std::collections::BTreeMap;

use proptest::prelude::*;
use quorumfs_notify::Filter;

/// A condition, as the model sees it.
#[derive(Clone, Debug)]
enum Cond {
    Eq(String, String),
    Contains(String, String),
    Exists(String),
}

/// The model: a list of conditions, all of which must hold, checked by brute force.
fn model(conds: &[Cond], attrs: &[(String, String)]) -> bool {
    // Later attributes with the same key replace earlier ones, as in a map.
    let value = |k: &str| attrs.iter().rev().find(|(key, _)| key == k).map(|(_, v)| v);
    conds.iter().all(|c| match c {
        Cond::Eq(k, v) => value(k) == Some(v),
        Cond::Contains(k, s) => value(k).is_some_and(|v| {
            let (v, s) = (v.as_bytes(), s.as_bytes());
            s.is_empty() || v.windows(s.len()).any(|w| w == s)
        }),
        Cond::Exists(k) => value(k).is_some(),
    })
}

fn filter(conds: &[Cond]) -> Filter {
    conds.iter().fold(Filter::all(), |f, c| match c {
        Cond::Eq(k, v) => f.eq(k.clone(), v.clone()),
        Cond::Contains(k, s) => f.contains(k.clone(), s.clone()),
        Cond::Exists(k) => f.exists(k.clone()),
    })
}

/// Short strings from a tiny alphabet, with a non-ASCII letter, so keys collide and
/// substrings match often.
fn text() -> impl Strategy<Value = String> {
    proptest::string::string_regex("[abA\u{e9}]{0,4}").unwrap()
}

fn cond() -> impl Strategy<Value = Cond> {
    prop_oneof![
        (text(), text()).prop_map(|(k, v)| Cond::Eq(k, v)),
        (text(), text()).prop_map(|(k, s)| Cond::Contains(k, s)),
        text().prop_map(Cond::Exists),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(2_000))]

    #[test]
    fn matches_like_the_model(
        conds in proptest::collection::vec(cond(), 0..6),
        attrs in proptest::collection::vec((text(), text()), 0..6),
    ) {
        let map: BTreeMap<String, String> = attrs.iter().cloned().collect();
        prop_assert_eq!(filter(&conds).matches(&map), model(&conds, &attrs));
    }

    #[test]
    fn a_notification_matches_a_filter_built_from_its_own_attributes(
        attrs in proptest::collection::btree_map(text(), text(), 0..6),
    ) {
        let exact = attrs.iter().fold(Filter::all(), |f, (k, v)| f.eq(k.clone(), v.clone()));
        prop_assert!(exact.matches(&attrs));
        let present = attrs.keys().fold(Filter::all(), |f, k| f.exists(k.clone()));
        prop_assert!(present.matches(&attrs));
    }
}
