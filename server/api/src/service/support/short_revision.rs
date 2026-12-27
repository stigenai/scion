#![allow(clippy::unwrap_used)]

use super::*;
use scion_store::{MemStore, RefExpect};
use tonic::Code;

async fn record(meta: &MemStore, repo: &str, prefix: &str, fill: char, parents: Vec<ObjectId>) -> String {
    let text = format!("{prefix}{}", fill.to_string().repeat(66 - prefix.len()));
    meta.put_changeset(
        repo,
        &ChangesetRecord {
            id: text.parse().unwrap(),
            root_tree: ObjectId::hash(ObjectKind::Tree, b"tree"),
            generation: 1,
            parents,
            fp_depth: 0,
            fp_jump: None,
        },
    )
    .await
    .unwrap();
    text
}

async fn resolved(meta: &MemStore, rev: &str) -> String {
    resolve_revision(meta, "r", rev).await.unwrap().id.to_string()
}

#[tokio::test]
async fn short_revision_lengths_and_navigation() {
    let meta = MemStore::new();
    meta.create_repo("r").await.unwrap();
    meta.create_repo("other").await.unwrap();
    let first = record(&meta, "r", "c1a", '0', vec![]).await;
    let second = record(&meta, "r", "c1b", 'f', vec![]).await;
    let merge = record(
        &meta,
        "r",
        "c1c",
        '5',
        vec![first.parse().unwrap(), second.parse().unwrap()],
    )
    .await;
    record(&meta, "other", "c1c555555555", '0', vec![]).await;
    assert_eq!(resolved(&meta, &merge).await, merge);
    for len in [12, 13, 40, 65] {
        assert_eq!(resolved(&meta, &merge[..len]).await, merge);
    }
    for (suffix, expected) in [("~1", &first), ("^0", &merge), ("^2", &second)] {
        assert_eq!(&resolved(&meta, &format!("{}{suffix}", &merge[..12])).await, expected);
    }
}

#[tokio::test]
async fn short_revision_denied_prefixes() {
    let meta = MemStore::new();
    meta.create_repo("r").await.unwrap();
    let parent = record(&meta, "r", "c1a", '0', vec![]).await;
    let second = record(&meta, "r", "c1b", '0', vec![]).await;
    let merge = record(
        &meta,
        "r",
        "c1c",
        '5',
        vec![parent.parse().unwrap(), second.parse().unwrap()],
    )
    .await;
    record(&meta, "r", "c1cf", '0', vec![]).await;
    for rev in (2..12).map(|len| merge[..len].to_owned()).chain([
        format!("{}^0", &merge[..11]),
        format!("{}~1", &merge[..11]),
        "b1c555555555".into(),
        "c1C555555555".into(),
        "c1c55555555 ".into(),
        "c1c5555555é".into(),
        "c1c55555555g".into(),
        format!("{merge}0"),
    ]) {
        let err = resolve_revision(&meta, "r", &rev).await.unwrap_err();
        assert_eq!(err.code(), Code::NotFound, "{rev}");
    }
}

#[tokio::test]
async fn short_revision_rejects_invalid_and_absent_bases() {
    let meta = MemStore::new();
    meta.create_repo("r").await.unwrap();
    let full = record(&meta, "r", "c1a", '0', vec![]).await;
    let invalid = [
        "c1",
        "C1a",
        "c1A",
        "b1a",
        "c2a",
        " c1a",
        "c1a ",
        "c1é",
        "c1g",
        "a00",
        "deadbeef",
        "c1a^1",
        "c1a~1",
        "c1a^z",
        &format!("{full}0"),
    ];
    assert!(changeset_prefix_bounds(&full).is_none());
    for rev in invalid {
        assert!(changeset_prefix_bounds(rev).is_none(), "{rev}");
    }
    for rev in invalid.into_iter().chain(["c1d", "c1d000000000"]) {
        assert_eq!(
            resolve_revision(&meta, "r", rev).await.unwrap_err().code(),
            Code::NotFound,
            "{rev}"
        );
    }
    assert_eq!(
        resolve_revision(&meta, "missing", &full[..12])
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
}

#[tokio::test]
async fn short_revision_collision_and_exact_precedence() {
    let meta = MemStore::new();
    meta.create_repo("r").await.unwrap();
    let prefix = "c1a123456789";
    let first = record(&meta, "r", prefix, '0', vec![]).await;
    let second = record(&meta, "r", prefix, 'f', vec![]).await;
    for rev in [prefix, &format!("{prefix}~1")] {
        let err = resolve_revision(&meta, "r", rev).await.unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);
        assert!(err.message().contains("ambiguous revision"));
        assert!(!err.message().contains(&first) && !err.message().contains(&second));
    }
    assert_eq!(resolved(&meta, &first[..13]).await, first);
    assert_eq!(resolved(&meta, &second[..13]).await, second);

    let first_id = first.parse::<ObjectId>().unwrap();
    let second_id = second.parse::<ObjectId>().unwrap();
    assert_eq!(resolved(&meta, &first).await, first);
    assert_eq!(resolved(&meta, &second).await, second);
    meta.cas_ref("r", &prefix[..11], RefExpect::Absent, first_id)
        .await
        .unwrap();
    assert_eq!(resolved(&meta, &prefix[..11]).await, first);
    meta.cas_ref("r", &format!("tags/{prefix}"), RefExpect::Absent, first_id)
        .await
        .unwrap();
    assert_eq!(resolved(&meta, prefix).await, first);
    meta.cas_ref("r", prefix, RefExpect::Absent, second_id).await.unwrap();
    assert_eq!(resolved(&meta, prefix).await, second);
    let literal = format!("{prefix}^0");
    meta.cas_ref("r", &literal, RefExpect::Absent, first_id).await.unwrap();
    assert_eq!(resolved(&meta, &literal).await, first);

    let git = &first[..40];
    meta.put_derived(
        "r",
        scion_query::GITSHA_KIND,
        scion_query::GITSHA_VERSION,
        &hex::decode(git).unwrap(),
        &second_id.to_bytes(),
    )
    .await
    .unwrap();
    assert_eq!(resolved(&meta, git).await, second);
    assert_eq!(resolved(&meta, &second[..40]).await, second);

    let dangling = &second[..14];
    let absent = ObjectId::hash(ObjectKind::Changeset, b"absent");
    meta.cas_ref("r", dangling, RefExpect::Absent, absent).await.unwrap();
    assert_eq!(
        resolve_revision(&meta, "r", dangling).await.unwrap_err().code(),
        Code::NotFound
    );
}
