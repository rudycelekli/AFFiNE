//! Deterministic integration tests for lazy SQLite document hydration, staged remote broadcast
//! merging, remote update and `DocLoaded` persistence, offline permanent deletion replay on join,
//! and atomic flush rollback/retry on storage errors.

#![cfg(not(target_family = "wasm"))]

use affine_client::{
    ClientError, EditorDocMode, HostKind, MemoryHostBridge, SqliteWorkspaceStore, WorkspaceSession,
    WsHandle,
};
use affine_store::{sqlite::resolve_workspace_db_path, sync::SpaceSyncEvent};
use blocksuite_playground_doc::{
    schema::{BlockSpec, ParagraphType},
    session::PageDocSession,
};

fn encode_base64_std(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = chunk.get(1).copied().map(u32::from).unwrap_or(0);
        let b2 = chunk.get(2).copied().map(u32::from).unwrap_or(0);
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((triple >> 18) & 0x3F) as usize] as char);
        out.push(TABLE[((triple >> 12) & 0x3F) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((triple >> 6) & 0x3F) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(triple & 0x3F) as usize] as char
        } else {
            '='
        });
    }
    out
}

const WS_URL: &str = "wss://app.affine.pro/socket.io/?EIO=4&transport=websocket";

fn join_room(session: &mut WorkspaceSession, host: &mut MemoryHostBridge, t: i64) -> bool {
    session.connect_sync(&mut *host, WS_URL, t).unwrap();
    session.on_ws_open(&mut *host, WS_URL, t + 50).unwrap();
    session
        .on_ws_text(
            &mut *host,
            WS_URL,
            r#"0{"sid":"eio-1","upgrades":[],"pingInterval":25000,"pingTimeout":20000}"#,
            t + 100,
        )
        .unwrap();
    session
        .on_ws_text(&mut *host, WS_URL, r#"40{"sid":"sio-1"}"#, t + 150)
        .unwrap();
    let events = session
        .on_ws_text(
            &mut *host,
            WS_URL,
            r#"430[{"data":{"clientId":"c-1","success":true,"protocolVersion":1}}]"#,
            t + 200,
        )
        .unwrap();
    events
        .iter()
        .any(|e| matches!(e, SpaceSyncEvent::Joined { .. }))
}

fn sent_frames(host: &MemoryHostBridge) -> Vec<String> {
    let mut out = Vec::new();
    for h in 0..8u64 {
        if let Some(frames) = host.ws_sent(WsHandle(h)) {
            out.extend(frames.iter().cloned());
        }
    }
    out
}

async fn open_session(store: &SqliteWorkspaceStore, client: u64, t: i64) -> WorkspaceSession {
    store
        .load_workspace_session(
            "u-sync",
            client,
            HostKind::Native,
            "affine-cloud",
            "https://app.affine.pro",
            t,
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn lazy_hydration_merges_staged_remote_deltas_persists_and_replays_offline_deletes() {
    let base_dir =
        std::env::temp_dir().join(format!("affine-lazy-remote-persist-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base_dir);
    std::fs::create_dir_all(&base_dir).unwrap();

    // 1. Create two documents and persist them to SQLite.
    let (doc_a, doc_b) = {
        let store = SqliteWorkspaceStore::open(&base_dir, "workspace", "affine-cloud", "ws-sync")
            .await
            .unwrap();
        let mut session = open_session(&store, 701, 1_000).await;
        let (a, pending_a) = session
            .create_document("Doc A", EditorDocMode::Page, None, 1_100)
            .unwrap();
        let (b, pending_b) = session
            .create_document("Doc B", EditorDocMode::Page, None, 1_200)
            .unwrap();
        store
            .persist_pending_updates(&pending_a, None, 1_100)
            .await
            .unwrap();
        store
            .persist_pending_updates(&pending_b, None, 1_200)
            .await
            .unwrap();
        store.checkpoint().await.unwrap();
        store.close().await;
        (a.id.as_str().to_string(), b.id.as_str().to_string())
    };

    // 2. Reopen with 0 hydrated docs; receive a remote broadcast delta for unhydrated Doc A.
    let store = SqliteWorkspaceStore::open(&base_dir, "workspace", "affine-cloud", "ws-sync")
        .await
        .unwrap();
    let mut session = open_session(&store, 702, 2_000).await;
    let mut host = MemoryHostBridge::new(HostKind::Native, "inst-sync-1");
    assert_eq!(session.loaded_doc_count(), 0);
    assert!(!session.is_doc_loaded(&doc_a));
    assert!(join_room(&mut session, &mut host, 2_100));

    let on_disk = store
        .storage()
        .get_doc_readonly(&doc_a)
        .await
        .unwrap()
        .map(|r| r.bin)
        .unwrap();
    let mut peer = PageDocSession::new(&doc_a, 999).unwrap();
    peer.apply_remote_update_v1(&on_disk).unwrap();
    let sv = peer.encode_state_vector_v1().unwrap();
    peer.add_block(
        "remote-p-1",
        BlockSpec::Paragraph {
            paragraph_type: ParagraphType::Text,
            text: "Typed by collaborator".into(),
        },
        Some("note-1"),
        None,
        2_400,
    )
    .unwrap();
    let delta = peer.encode_diff_v1(&sv).unwrap();

    let broadcast = format!(
        r#"42["space:broadcast-doc-updates",{{"spaceType":"workspace","spaceId":"ws-sync","docId":"{doc_a}","updates":["{}"],"timestamp":2500,"editor":"peer-2"}}]"#,
        encode_base64_std(&delta)
    );
    let events = session
        .on_ws_text(&mut host, WS_URL, &broadcast, 2_500)
        .unwrap();
    assert!(
        events
            .iter()
            .any(|e| matches!(e, SpaceSyncEvent::RemoteDocUpdates { .. }))
    );
    assert!(
        !session.is_doc_loaded(&doc_a),
        "remote delta must not mark unhydrated doc as loaded"
    );

    // Opening Doc A hydrates SQLite baseline + merges the staged remote delta cleanly.
    store
        .open_or_hydrate_document(&mut session, &doc_a, 2_600)
        .await
        .unwrap();
    let snap = session.doc_snapshot(&doc_a).unwrap();
    for block_id in ["root", "surface", "note-1", "p-1", "remote-p-1"] {
        assert!(
            snap.block(block_id).is_some(),
            "expected block `{block_id}` after lazy hydration + staged delta merge"
        );
    }

    // 3. Flush persists the remote delta; reopen offline and verify `remote-p-1` survived.
    let written = store
        .flush_session_mutations(&mut session, None, 2_700)
        .await
        .unwrap();
    assert!(
        written > 0,
        "flush_session_mutations must persist remote updates"
    );
    store.checkpoint().await.unwrap();
    store.close().await;

    let store = SqliteWorkspaceStore::open(&base_dir, "workspace", "affine-cloud", "ws-sync")
        .await
        .unwrap();
    let mut session = open_session(&store, 703, 3_000).await;
    store
        .open_or_hydrate_document(&mut session, &doc_a, 3_100)
        .await
        .unwrap();
    let reopened_snap = session.doc_snapshot(&doc_a).unwrap();
    for block_id in ["root", "surface", "note-1", "p-1", "remote-p-1"] {
        assert!(
            reopened_snap.block(block_id).is_some(),
            "expected block `{block_id}` after offline reopen"
        );
    }

    // 4. Offline open of a server-only document returns DocumentLoading without polluting open_docs.
    let mut host = MemoryHostBridge::new(HostKind::Native, "inst-sync-2");
    let loading_err = store
        .open_or_hydrate_document(&mut session, "only-on-server", 3_200)
        .await
        .err()
        .expect("server-only document must return DocumentLoading");
    assert_eq!(
        loading_err,
        ClientError::DocumentLoading("only-on-server".into())
    );
    assert!(!session.is_doc_loaded("only-on-server"));
    assert!(session.is_doc_loading("only-on-server"));

    // 5. Offline permanent delete of Doc B, flush SQLite rows, then join -> sends space:delete-doc.
    assert!(session.delete_document_permanently(&doc_b, 3_300).unwrap());
    let _ = store
        .flush_session_mutations(&mut session, None, 3_350)
        .await
        .unwrap();
    assert!(
        store
            .storage()
            .get_doc_readonly(&doc_b)
            .await
            .unwrap()
            .is_none(),
        "Doc B rows must be removed from SQLite after flush"
    );

    assert!(join_room(&mut session, &mut host, 3_400));
    let frames = sent_frames(&host);
    assert!(
        frames
            .iter()
            .any(|f| f.contains("space:delete-doc") && f.contains(&doc_b)),
        "offline permanent delete must emit space:delete-doc after joining room"
    );
    let join_batch_ack_id = frames
        .iter()
        .find_map(|f| {
            if f.contains("space:join-batch") && f.contains("only-on-server") {
                f.strip_prefix("42")
                    .and_then(|rest| rest.split('[').next())
                    .filter(|id| !id.is_empty())
                    .map(str::to_string)
            } else {
                None
            }
        })
        .expect(
            "queued remote load must emit space:join-batch for unjoined doc after joining room",
        );
    let join_batch_ack = format!(
        r#"43{join_batch_ack_id}[{{"data":{{"clientId":"c-1","success":true,"protocolVersion":1}}}}]"#
    );
    let _ = session
        .on_ws_text(&mut host, WS_URL, &join_batch_ack, 3_650)
        .unwrap();
    let frames = sent_frames(&host);
    assert!(
        frames
            .iter()
            .any(|f| f.contains("space:load-doc") && f.contains("only-on-server")),
        "queued remote load must emit space:load-doc after space:join-batch ack"
    );

    // 6. Simulate server replying with DocLoaded for `only-on-server`, flush, and reopen offline.
    let mut server_doc = PageDocSession::new("only-on-server", 888).unwrap();
    server_doc
        .add_block(
            "root",
            BlockSpec::Page {
                title: "Remote Only".into(),
            },
            None,
            None,
            3_500,
        )
        .unwrap();
    server_doc
        .add_block(
            "note-1",
            BlockSpec::Note { xywh: None },
            Some("root"),
            None,
            3_500,
        )
        .unwrap();
    server_doc
        .add_block(
            "server-p-1",
            BlockSpec::Paragraph {
                paragraph_type: ParagraphType::Text,
                text: "Fetched from server".into(),
            },
            Some("note-1"),
            None,
            3_500,
        )
        .unwrap();
    let server_full = server_doc.encode_update_v1().unwrap();
    let load_ack_id = frames
        .iter()
        .find_map(|f| {
            if f.contains("space:load-doc") && f.contains("only-on-server") {
                f.strip_prefix("42")
                    .and_then(|rest| rest.split('[').next())
                    .filter(|id| !id.is_empty())
                    .map(str::to_string)
            } else {
                None
            }
        })
        .expect("space:load-doc request must carry Socket.IO ack id");
    let doc_loaded_ack = format!(
        r#"43{load_ack_id}[{{"data":{{"missing":"{}","state":"","timestamp":3700}}}}]"#,
        encode_base64_std(&server_full)
    );
    let loaded_events = session
        .on_ws_text(&mut host, WS_URL, &doc_loaded_ack, 3_700)
        .unwrap();
    assert!(loaded_events.iter().any(
        |e| matches!(e, SpaceSyncEvent::DocLoaded { doc_id, .. } if doc_id == "only-on-server")
    ));
    assert!(session.is_doc_loaded("only-on-server"));
    assert!(!session.is_doc_loading("only-on-server"));
    assert!(
        session
            .doc_snapshot("only-on-server")
            .unwrap()
            .block("server-p-1")
            .is_some()
    );
    assert!(
        store
            .flush_session_mutations(&mut session, None, 3_750)
            .await
            .unwrap()
            > 0
    );
    store.checkpoint().await.unwrap();
    store.close().await;

    let store = SqliteWorkspaceStore::open(&base_dir, "workspace", "affine-cloud", "ws-sync")
        .await
        .unwrap();
    let mut session = open_session(&store, 704, 4_000).await;
    store
        .open_or_hydrate_document(&mut session, "only-on-server", 4_100)
        .await
        .unwrap();
    assert!(
        session
            .doc_snapshot("only-on-server")
            .unwrap()
            .block("server-p-1")
            .is_some(),
        "DocLoaded content must persist to SQLite and reopen offline"
    );

    store.close().await;
    let _ = std::fs::remove_dir_all(&base_dir);
}

#[tokio::test]
async fn atomic_flush_failure_preserves_sqlite_state_and_retries_cleanly() {
    let base_dir =
        std::env::temp_dir().join(format!("affine-atomic-flush-retry-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base_dir);
    std::fs::create_dir_all(&base_dir).unwrap();

    let rw_store = SqliteWorkspaceStore::open(&base_dir, "workspace", "local", "ws-atomic")
        .await
        .unwrap();
    let mut session = rw_store
        .load_workspace_session(
            "u-atomic",
            901,
            HostKind::Native,
            "local",
            "https://app.affine.pro",
            1_000,
        )
        .await
        .unwrap();
    let (doc, pending) = session
        .create_document("Atomic Target", EditorDocMode::Page, None, 1_100)
        .unwrap();
    let doc_id = doc.id.as_str().to_string();
    rw_store
        .persist_pending_updates(&pending, None, 1_100)
        .await
        .unwrap();
    rw_store.checkpoint().await.unwrap();

    // Permanently delete `doc_id` in session memory (queues both row delete and root update).
    assert!(session.delete_document_permanently(&doc_id, 1_200).unwrap());

    // Inject a storage write failure by flushing against a read-only handle on the same DB file.
    let db_path = resolve_workspace_db_path(&base_dir, "workspace", "local", "ws-atomic").unwrap();
    let ro_store = SqliteWorkspaceStore::open_existing_file(&db_path)
        .await
        .unwrap();
    assert!(
        ro_store
            .flush_session_mutations(&mut session, None, 1_250)
            .await
            .is_err(),
        "flushing against a read-only store must fail"
    );
    ro_store.close().await;

    // Verify SQLite has neither partial row deletion nor an advanced root directory.
    assert!(
        rw_store
            .storage()
            .get_doc_readonly(&doc_id)
            .await
            .unwrap()
            .is_some(),
        "failed flush must leave document rows intact in SQLite"
    );
    let check_session = rw_store
        .load_workspace_session(
            "u-atomic",
            902,
            HostKind::Native,
            "local",
            "https://app.affine.pro",
            1_300,
        )
        .await
        .unwrap();
    assert!(
        check_session
            .directory()
            .lock_directory()
            .db()
            .root()
            .get_page(&doc_id)
            .unwrap()
            .is_some(),
        "failed flush must leave root directory entry intact in SQLite"
    );

    // Retry on the writable store: both deletion and root directory update commit atomically.
    let written = rw_store
        .flush_session_mutations(&mut session, None, 1_350)
        .await
        .unwrap();
    assert!(written > 0);
    assert!(
        rw_store
            .storage()
            .get_doc_readonly(&doc_id)
            .await
            .unwrap()
            .is_none(),
        "retried flush must remove document rows from SQLite"
    );
    let reloaded = rw_store
        .load_workspace_session(
            "u-atomic",
            903,
            HostKind::Native,
            "local",
            "https://app.affine.pro",
            1_400,
        )
        .await
        .unwrap();
    assert!(
        reloaded
            .directory()
            .lock_directory()
            .db()
            .root()
            .get_page(&doc_id)
            .unwrap()
            .is_none(),
        "retried flush must persist root directory deletion in SQLite"
    );

    rw_store.close().await;
    let _ = std::fs::remove_dir_all(&base_dir);
}
