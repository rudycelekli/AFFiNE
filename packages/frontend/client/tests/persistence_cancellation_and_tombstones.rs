//! Deterministic integration tests for `flush_session_mutations` future-cancellation safety,
//! cross-restart permanent-delete tombstones and stale `DocLoaded` rejection, real-server
//! in-flight `load-doc` + broadcast-delta baseline guards, hydrated state-vector room sync on open,
//! `WorkspaceRootDoc` reused-`client_id` rotation, and `loading_docs` error/disconnect recovery.

#![cfg(not(target_family = "wasm"))]

use std::{
    future::Future,
    pin::pin,
    task::{Context, Poll, Wake, Waker},
};

use affine_client::{
    ClientError, EditorDocMode, HostKind, MemoryHostBridge, SqliteWorkspaceStore, WorkspaceSession,
    WsHandle,
};
use affine_store::{
    sqlite::resolve_workspace_db_path,
    sync::SpaceSyncEvent,
    workspace_db::{PageIdSource, WorkspaceRootDoc},
};
use blocksuite_playground_doc::{
    schema::{BlockSpec, ParagraphType},
    session::PageDocSession,
};

struct NoopWaker;
impl Wake for NoopWaker {
    fn wake(self: std::sync::Arc<Self>) {}
}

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

fn sent_frames(host: &MemoryHostBridge) -> Vec<String> {
    let mut out = Vec::new();
    for h in 0..16u64 {
        if let Some(frames) = host.ws_sent(WsHandle(h)) {
            out.extend(frames.iter().cloned());
        }
    }
    out
}

fn extract_ack_id(frame: &str) -> Option<String> {
    frame
        .strip_prefix("42")
        .and_then(|rest| rest.split('[').next())
        .filter(|id| !id.is_empty() && id.bytes().all(|b| b.is_ascii_digit()))
        .map(str::to_string)
}

fn join_room_on(session: &mut WorkspaceSession, host: &mut MemoryHostBridge, t: i64) -> bool {
    let before = sent_frames(host).len();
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
    let frames = sent_frames(host);
    let join_id = frames[before..]
        .iter()
        .find(|f| f.contains("\"space:join\"") || f.contains("space:join-batch"))
        .and_then(|f| extract_ack_id(f))
        .expect("initial join frame must have ack id");
    let ack = format!(
        r#"43{join_id}[{{"data":{{"clientId":"c-1","success":true,"protocolVersion":1}}}}]"#
    );
    let events = session
        .on_ws_text(&mut *host, WS_URL, &ack, t + 200)
        .unwrap();
    events
        .iter()
        .any(|e| matches!(e, SpaceSyncEvent::Joined { .. }))
}

fn flush_and_ack_join_for_load(
    session: &mut WorkspaceSession,
    host: &mut MemoryHostBridge,
    doc_id: &str,
    from_idx: usize,
    t: i64,
) -> String {
    session.on_tick(&mut *host, WS_URL, t).unwrap();
    let frames = sent_frames(host);
    if let Some(join_id) = frames[from_idx..]
        .iter()
        .find(|f| f.contains("space:join-batch") && f.contains(doc_id))
        .and_then(|f| extract_ack_id(f))
    {
        let join_ack = format!(
            r#"43{join_id}[{{"data":{{"clientId":"c-1","success":true,"protocolVersion":1}}}}]"#
        );
        session
            .on_ws_text(&mut *host, WS_URL, &join_ack, t + 10)
            .unwrap();
    }
    let after = sent_frames(host);
    after[from_idx..]
        .iter()
        .rfind(|f| f.contains("space:load-doc") && f.contains(doc_id))
        .and_then(|f| extract_ack_id(f))
        .unwrap_or_else(|| {
            panic!(
                "expected space:load-doc for {doc_id}, got {:?}",
                &after[from_idx..]
            )
        })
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

#[test]
fn root_doc_rotates_client_id_when_reopened_with_previously_used_client_id() {
    let mut initial = WorkspaceRootDoc::new("ws-reused-cid", 901);
    initial.initialize_meta().unwrap();
    initial
        .create_page(PageIdSource::Explicit("p-first"), "First", 1_000)
        .unwrap();
    let v1 = initial.encode_update_v1().unwrap();

    // Reopen using the EXACT SAME `client_id = 901` and write a second page:
    let mut reopened = WorkspaceRootDoc::from_update_v1("ws-reused-cid", 901, &v1).unwrap();
    reopened
        .create_page(PageIdSource::Explicit("p-second"), "Second", 2_000)
        .expect("reopened root doc must rotate client_id instead of failing local writes");
    assert_eq!(reopened.list_pages().unwrap().len(), 2);
}

#[tokio::test]
async fn flush_session_mutations_cancellation_preserves_deletes_and_updates_for_retry() {
    let base_dir = std::env::temp_dir().join(format!("affine-flush-cancel-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base_dir);
    std::fs::create_dir_all(&base_dir).unwrap();

    let store = SqliteWorkspaceStore::open(&base_dir, "workspace", "local", "ws-cancel")
        .await
        .unwrap();
    let mut session = open_session(&store, 810, 1_000).await;

    let (doc_del, pending_del_create) = session
        .create_document("To Delete", EditorDocMode::Page, None, 1_100)
        .unwrap();
    store
        .persist_pending_updates(&pending_del_create, None, 1_100)
        .await
        .unwrap();
    let del_id = doc_del.id.as_str().to_string();

    assert!(session.delete_document_permanently(&del_id, 1_200).unwrap());
    let (doc_keep, pending_keep) = session
        .create_document("Keep Me", EditorDocMode::Page, None, 1_250)
        .unwrap();
    let keep_id = doc_keep.id.as_str().to_string();
    session.enqueue_pending_persist_updates(pending_keep);

    let db_path = resolve_workspace_db_path(&base_dir, "workspace", "local", "ws-cancel").unwrap();
    let locker = affine_store::sqlite::SqliteDocStorage::new(db_path.to_string_lossy().to_string());
    locker.connect().await.unwrap();
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel::<()>();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let lock_path = db_path.clone();
    let lock_handle = tokio::spawn(async move {
        use sqlx::Connection;
        let mut conn =
            sqlx::SqliteConnection::connect(&format!("sqlite://{}", lock_path.display()))
                .await
                .unwrap();
        sqlx::query("BEGIN IMMEDIATE;")
            .execute(&mut conn)
            .await
            .unwrap();
        let _ = ready_tx.send(());
        let _ = release_rx.await;
        sqlx::query("ROLLBACK;").execute(&mut conn).await.unwrap();
    });
    ready_rx.await.unwrap();

    {
        let waker = Waker::from(std::sync::Arc::new(NoopWaker));
        let mut cx = Context::from_waker(&waker);
        let mut fut = pin!(store.flush_session_mutations(&mut session, None, 1_300));
        let poll_res = fut.as_mut().poll(&mut cx);
        assert!(
            matches!(poll_res, Poll::Pending),
            "expected flush future to suspend on locked SQLite WAL, got {poll_res:?}"
        );
    }

    let _ = release_tx.send(());
    lock_handle.await.unwrap();
    locker.close().await;

    let written = store
        .flush_session_mutations(&mut session, None, 1_400)
        .await
        .unwrap();
    assert!(
        written > 0,
        "cancelled flush must restore batch so retry writes > 0 rows"
    );
    assert!(
        store
            .storage()
            .get_doc_readonly(&del_id)
            .await
            .unwrap()
            .is_none(),
        "retried flush after cancellation must delete target doc from SQLite"
    );
    assert!(
        store
            .storage()
            .get_doc_readonly(&keep_id)
            .await
            .unwrap()
            .is_some(),
        "retried flush after cancellation must persist kept doc updates"
    );

    store.close().await;
    let _ = std::fs::remove_dir_all(&base_dir);
}

#[tokio::test]
async fn permanent_delete_survives_restart_replays_on_join_and_blocks_late_doc_loaded() {
    let base_dir =
        std::env::temp_dir().join(format!("affine-delete-tombstone-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base_dir);
    std::fs::create_dir_all(&base_dir).unwrap();

    let (del_offline_id, del_inflight_id, stale_payload) = {
        let store = SqliteWorkspaceStore::open(&base_dir, "workspace", "affine-cloud", "ws-tomb")
            .await
            .unwrap();
        let mut session = open_session(&store, 820, 1_000).await;
        let (d1, p1) = session
            .create_document("Offline Deleted", EditorDocMode::Page, None, 1_100)
            .unwrap();
        store
            .persist_pending_updates(&p1, None, 1_100)
            .await
            .unwrap();

        let id1 = d1.id.as_str().to_string();
        assert!(session.delete_document_permanently(&id1, 1_200).unwrap());
        store
            .flush_session_mutations(&mut session, None, 1_250)
            .await
            .unwrap();
        assert_eq!(
            store
                .storage()
                .list_pending_remote_delete_tombstones()
                .await
                .unwrap(),
            vec![id1.clone()]
        );

        let mut remote_page = PageDocSession::new("doc-inflight", 821).unwrap();
        remote_page
            .add_block(
                "root",
                BlockSpec::Page {
                    title: "Stale Inflight".into(),
                },
                None,
                None,
                1_300,
            )
            .unwrap();
        remote_page
            .add_block(
                "note-1",
                BlockSpec::Note { xywh: None },
                Some("root"),
                None,
                1_300,
            )
            .unwrap();
        let payload = remote_page.encode_update_v1().unwrap();

        store.close().await;
        (id1, "doc-inflight".to_string(), payload)
    };

    let store = SqliteWorkspaceStore::open(&base_dir, "workspace", "affine-cloud", "ws-tomb")
        .await
        .unwrap();
    let mut restarted = open_session(&store, 822, 2_000).await;
    let mut host = MemoryHostBridge::new(HostKind::Native, "inst-tomb");
    assert!(join_room_on(&mut restarted, &mut host, 2_100));

    let frames = sent_frames(&host);
    assert!(
        frames
            .iter()
            .any(|f| f.contains("space:delete-doc") && f.contains(&del_offline_id)),
        "restarted session must replay space:delete-doc for persisted tombstone, got {frames:?}"
    );

    let mark_idx = frames.len();
    let load_err = store
        .open_or_hydrate_document(&mut restarted, &del_inflight_id, 2_300)
        .await
        .expect_err("uncached doc must start loading");
    assert_eq!(
        load_err,
        ClientError::DocumentLoading(del_inflight_id.clone())
    );
    let pkt_id =
        flush_and_ack_join_for_load(&mut restarted, &mut host, &del_inflight_id, mark_idx, 2_320);

    restarted
        .delete_document_permanently(&del_inflight_id, 2_350)
        .unwrap();
    store
        .flush_session_mutations(&mut restarted, None, 2_360)
        .await
        .unwrap();

    let b64 = encode_base64_std(&stale_payload);
    let stale_ack =
        format!(r#"43{pkt_id}[{{"data":{{"missing":"{b64}","state":"","timestamp":2400}}}}]"#);
    restarted
        .on_ws_text(&mut host, WS_URL, &stale_ack, 2_400)
        .unwrap();

    assert!(
        !restarted.is_doc_loaded(&del_inflight_id),
        "late DocLoaded ACK after permanent delete must NOT resurrect doc in memory"
    );
    store
        .flush_session_mutations(&mut restarted, None, 2_450)
        .await
        .unwrap();
    assert!(
        store
            .storage()
            .get_doc_readonly(&del_inflight_id)
            .await
            .unwrap()
            .is_none(),
        "late DocLoaded ACK after permanent delete must NOT resurrect doc in SQLite"
    );

    store.close().await;
    let _ = std::fs::remove_dir_all(&base_dir);
}

#[tokio::test]
async fn real_server_inflight_broadcast_delta_and_hydrated_state_vector_sync_on_open() {
    let base_dir =
        std::env::temp_dir().join(format!("affine-unhydrated-delta-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base_dir);
    std::fs::create_dir_all(&base_dir).unwrap();

    let mut remote_peer = PageDocSession::new("doc-cloud", 830).unwrap();
    remote_peer
        .add_block(
            "root",
            BlockSpec::Page {
                title: "Cloud Doc".into(),
            },
            None,
            None,
            1_000,
        )
        .unwrap();
    remote_peer
        .add_block(
            "note-1",
            BlockSpec::Note { xywh: None },
            Some("root"),
            None,
            1_000,
        )
        .unwrap();
    remote_peer
        .add_block(
            "p-1",
            BlockSpec::Paragraph {
                paragraph_type: ParagraphType::Text,
                text: "Baseline text".into(),
            },
            Some("note-1"),
            None,
            1_000,
        )
        .unwrap();
    let full_baseline = remote_peer.encode_update_v1().unwrap();
    let sv_after_base = remote_peer.encode_state_vector_v1().unwrap();
    remote_peer
        .insert_text("p-1", "prop:text", 13, " + Delta", 1_100)
        .unwrap();
    let delta_only = remote_peer.encode_diff_v1(&sv_after_base).unwrap();
    let sv_after_delta = remote_peer.encode_state_vector_v1().unwrap();
    remote_peer
        .insert_text("p-1", "prop:text", 21, " + Peer2", 1_150)
        .unwrap();
    let delta_peer2 = remote_peer.encode_diff_v1(&sv_after_delta).unwrap();

    // 1. Real server order: open `doc-cloud` -> `space:join-batch` ACK -> `space:load-doc` in flight
    //    -> collaborator `space:broadcast-doc-updates(delta_only)` arrives -> `flush` -> app killed!
    {
        let store = SqliteWorkspaceStore::open(&base_dir, "workspace", "affine-cloud", "ws-delta")
            .await
            .unwrap();
        let mut session = open_session(&store, 831, 1_200).await;
        let mut host = MemoryHostBridge::new(HostKind::Native, "inst-delta-1");
        assert!(join_room_on(&mut session, &mut host, 1_250));

        let mark = sent_frames(&host).len();
        assert_eq!(
            store
                .open_or_hydrate_document(&mut session, "doc-cloud", 1_280)
                .await
                .err(),
            Some(ClientError::DocumentLoading("doc-cloud".into()))
        );
        let _in_flight_load =
            flush_and_ack_join_for_load(&mut session, &mut host, "doc-cloud", mark, 1_290);

        let delta_b64 = encode_base64_std(&delta_only);
        let broadcast = format!(
            r#"42["space:broadcast-doc-updates",{{"spaceType":"workspace","spaceId":"ws-delta","docId":"doc-cloud","updates":["{delta_b64}"],"timestamp":1300,"editor":"peer-1"}}]"#
        );
        session
            .on_ws_text(&mut host, WS_URL, &broadcast, 1_300)
            .unwrap();
        store
            .flush_session_mutations(&mut session, None, 1_350)
            .await
            .unwrap();
        assert!(
            store
                .storage()
                .get_doc_readonly("doc-cloud")
                .await
                .unwrap()
                .is_none(),
            "broadcast delta arriving while load-doc is in flight must NOT write a skeletonless row"
        );

        // Even if a partial delta row somehow exists on disk, baseline check catches it on reopen:
        store
            .storage()
            .push_doc_update("doc-cloud", &delta_only, None, 1_360)
            .await
            .unwrap();
        store.close().await;
    }

    // 2. Reopen after restart: opening `doc-cloud` STILL returns `DocumentLoading` & sends `load-doc`,
    //    `DocNotFound` returns `ClientError::DocNotFound`, disconnect re-sends `load-doc`, and baseline + delta merge!
    {
        let store = SqliteWorkspaceStore::open(&base_dir, "workspace", "affine-cloud", "ws-delta")
            .await
            .unwrap();
        let mut session = open_session(&store, 832, 2_000).await;
        let mut host = MemoryHostBridge::new(HostKind::Native, "inst-delta-2");
        assert!(join_room_on(&mut session, &mut host, 2_050));

        let mark_cloud = sent_frames(&host).len();
        assert_eq!(
            store
                .open_or_hydrate_document(&mut session, "doc-cloud", 2_100)
                .await
                .err(),
            Some(ClientError::DocumentLoading("doc-cloud".into()))
        );
        let _ =
            flush_and_ack_join_for_load(&mut session, &mut host, "doc-cloud", mark_cloud, 2_105);

        let mark_404 = sent_frames(&host).len();
        let _ = store
            .open_or_hydrate_document(&mut session, "doc-404", 2_110)
            .await;
        let id404 =
            flush_and_ack_join_for_load(&mut session, &mut host, "doc-404", mark_404, 2_115);
        let ack404 =
            format!(r#"43{id404}[{{"error":{{"name":"DOC_NOT_FOUND","message":"missing"}}}}]"#);
        session
            .on_ws_text(&mut host, WS_URL, &ack404, 2_120)
            .unwrap();
        assert!(!session.is_doc_loading("doc-404"));
        assert_eq!(
            store
                .open_or_hydrate_document(&mut session, "doc-404", 2_130)
                .await
                .err(),
            Some(ClientError::DocNotFound("doc-404".into()))
        );

        session
            .on_ws_error(&mut host, WS_URL, "network drop", 2_200)
            .unwrap();
        let reconnect_mark = sent_frames(&host).len();
        session.on_tick(&mut host, WS_URL, 5_000).unwrap();
        session.on_ws_open(&mut host, WS_URL, 5_050).unwrap();
        session
            .on_ws_text(
                &mut host,
                WS_URL,
                r#"0{"sid":"eio-2","upgrades":[],"pingInterval":25000,"pingTimeout":20000}"#,
                5_100,
            )
            .unwrap();
        session
            .on_ws_text(&mut host, WS_URL, r#"40{"sid":"sio-2"}"#, 5_150)
            .unwrap();
        let after_open = sent_frames(&host);
        let join_id = after_open[reconnect_mark..]
            .iter()
            .find(|f| f.contains("\"space:join\"") || f.contains("space:join-batch"))
            .and_then(|f| extract_ack_id(f))
            .unwrap();
        let join_ack = format!(
            r#"43{join_id}[{{"data":{{"clientId":"c-2","success":true,"protocolVersion":1}}}}]"#
        );
        let post_rejoin_mark = sent_frames(&host).len();
        session
            .on_ws_text(&mut host, WS_URL, &join_ack, 5_200)
            .unwrap();
        let load_id = flush_and_ack_join_for_load(
            &mut session,
            &mut host,
            "doc-cloud",
            post_rejoin_mark,
            5_210,
        );
        let base_b64 = encode_base64_std(&full_baseline);
        let load_ack = format!(
            r#"43{load_id}[{{"data":{{"missing":"{base_b64}","state":"","timestamp":5300}}}}]"#
        );
        session
            .on_ws_text(&mut host, WS_URL, &load_ack, 5_300)
            .unwrap();
        assert!(session.is_doc_loaded("doc-cloud"));

        store
            .flush_session_mutations(&mut session, None, 5_350)
            .await
            .unwrap();
        store.close().await;
    }

    // 3. Reopen ONLINE with `doc-cloud` ALREADY hydrated on disk: opening `doc-cloud` MUST send
    //    `space:join-batch` + state-vector `space:load-doc` so missed collaborator edits (` + Peer2`) arrive!
    {
        let store = SqliteWorkspaceStore::open(&base_dir, "workspace", "affine-cloud", "ws-delta")
            .await
            .unwrap();
        let mut online = open_session(&store, 833, 6_000).await;
        let mut host = MemoryHostBridge::new(HostKind::Native, "inst-delta-3");
        assert!(join_room_on(&mut online, &mut host, 6_050));

        let mark = sent_frames(&host).len();
        let _ = store
            .open_or_hydrate_document(&mut online, "doc-cloud", 6_100)
            .await
            .expect("cached local doc opens immediately");
        let sv_load_id =
            flush_and_ack_join_for_load(&mut online, &mut host, "doc-cloud", mark, 6_110);
        let frames = sent_frames(&host);
        let sv_frame = frames[mark..]
            .iter()
            .rfind(|f| f.contains("space:load-doc") && f.contains("doc-cloud"))
            .unwrap();
        assert!(
            sv_frame.contains("\"stateVector\":\""),
            "opening hydrated local doc online must request stateVector delta, got {sv_frame}"
        );

        let peer2_b64 = encode_base64_std(&delta_peer2);
        let sv_ack = format!(
            r#"43{sv_load_id}[{{"data":{{"missing":"{peer2_b64}","state":"","timestamp":6200}}}}]"#
        );
        online
            .on_ws_text(&mut host, WS_URL, &sv_ack, 6_200)
            .unwrap();
        let snap = online.doc_snapshot("doc-cloud").unwrap();
        let p1 = snap.block("p-1").unwrap();
        assert!(
            format!("{:?}", p1.content).contains("Baseline text + Delta + Peer2"),
            "state-vector load-doc on hydrated open must pull missed collaborator edits, got {:?}",
            p1.content
        );

        store.close().await;
    }

    let _ = std::fs::remove_dir_all(&base_dir);
}
