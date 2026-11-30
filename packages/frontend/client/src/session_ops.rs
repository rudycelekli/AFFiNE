//! Authoritative document-lifecycle mutations on [`WorkspaceSession`] (rename, trash, restore,
//! journal binding, and pending WAL persistence queueing).

use std::collections::BTreeMap;

use affine_store::{
    sync::PushDocIntent,
    workspace_db::{DocPropertiesRow, FolderRow, PendingDocUpdate, WorkspaceDbTableName},
};
use blocksuite_editor::EditorDocId;
use blocksuite_playground_doc::read::BlockContent;

use crate::{ClientError, ClientResult, session::WorkspaceSession};

impl WorkspaceSession {
    /// Rename `doc_id` authoritatively in both `WorkspaceRootDoc` (`meta.pages`) and its open
    /// `PageDocSession` (`affine:page` `prop:title`), queuing root and page CRDT updates for
    /// `SpaceSyncEngine` and SQLite WAL persistence.
    pub fn rename_document(
        &mut self,
        doc_id: &str,
        new_title: &str,
        now_ms: i64,
    ) -> ClientResult<bool> {
        let mut changed = false;
        let root_update = {
            let mut dir = self.directory.lock_directory();
            dir.db_mut()
                .rename_page(doc_id, new_title)
                .map_err(|e| ClientError::Store(e.to_string()))?
        };
        if let Some(bytes) = root_update {
            self.sync.push_doc_update(
                self.space_id.clone(),
                bytes,
                PushDocIntent::Update,
                now_ms,
            )?;
            changed = true;
        }
        if let Some(page) = self.open_docs.get_mut(doc_id) {
            let snap = page
                .read_page_snapshot()
                .map_err(|e| ClientError::Store(e.to_string()))?;
            if let Some(root) = &snap.root
                && let BlockContent::Page { title } = &root.content
                && title.plain != new_title
            {
                let before_sv = page
                    .encode_state_vector_v1()
                    .map_err(|e| ClientError::Store(e.to_string()))?;
                let before_state = page
                    .encode_update_v1()
                    .map_err(|e| ClientError::Store(e.to_string()))?;
                let ts = now_ms.max(0) as u64;
                let old_len = title.plain.encode_utf16().count() as u64;
                if old_len > 0 {
                    page.remove_text(&root.id, "prop:title", 0, old_len, ts)
                        .map_err(|e| ClientError::Store(e.to_string()))?;
                }
                if !new_title.is_empty() {
                    page.insert_text(&root.id, "prop:title", 0, new_title, ts)
                        .map_err(|e| ClientError::Store(e.to_string()))?;
                }
                let after_state = page
                    .encode_update_v1()
                    .map_err(|e| ClientError::Store(e.to_string()))?;
                if before_state != after_state {
                    let encoded_diff = page
                        .encode_diff_v1(&before_sv)
                        .map_err(|e| ClientError::Store(e.to_string()))?;
                    let diff = if !encoded_diff.is_empty() && encoded_diff.as_slice() != [0, 0] {
                        encoded_diff
                    } else {
                        after_state
                    };
                    let updated_snap = page
                        .read_page_snapshot()
                        .map_err(|e| ClientError::Store(e.to_string()))?;
                    self.directory.upsert_doc_snapshot(
                        &EditorDocId::new(doc_id),
                        std::sync::Arc::new(updated_snap),
                        page.revision(),
                    );
                    self.sync.push_doc_update(
                        doc_id,
                        diff.clone(),
                        PushDocIntent::Update,
                        now_ms,
                    )?;
                    self.pending_persist_updates.push(PendingDocUpdate {
                        doc_id: doc_id.to_string(),
                        update: diff,
                    });
                    changed = true;
                }
            }
        }
        Ok(changed)
    }

    /// Soft-delete (trash) `doc_id` in `WorkspaceRootDoc` and queue the root update for sync/WAL.
    pub fn trash_document(&mut self, doc_id: &str, now_ms: i64) -> ClientResult<bool> {
        let root_update = {
            let mut dir = self.directory.lock_directory();
            dir.db_mut()
                .trash_page(doc_id, now_ms)
                .map_err(|e| ClientError::Store(e.to_string()))?
        };
        if let Some(bytes) = root_update {
            self.sync.push_doc_update(
                self.space_id.clone(),
                bytes,
                PushDocIntent::Update,
                now_ms,
            )?;
            return Ok(true);
        }
        Ok(false)
    }

    /// Restore a trashed `doc_id` in `WorkspaceRootDoc` and queue the root update for sync/WAL.
    pub fn restore_document(&mut self, doc_id: &str, now_ms: i64) -> ClientResult<bool> {
        let root_update = {
            let mut dir = self.directory.lock_directory();
            dir.db_mut()
                .restore_page(doc_id)
                .map_err(|e| ClientError::Store(e.to_string()))?
        };
        if let Some(bytes) = root_update {
            self.sync.push_doc_update(
                self.space_id.clone(),
                bytes,
                PushDocIntent::Update,
                now_ms,
            )?;
            return Ok(true);
        }
        Ok(false)
    }

    /// Permanently delete `doc_id` from `WorkspaceRootDoc` (`meta.pages` and `spaces`), evict any
    /// in-memory open page session, issue `space:delete-doc` when connected, and queue `doc_id`
    /// for SQLite WAL row deletion (`updates`, `snapshots`, `clocks`, `indexer_sync`) plus a
    /// durable tombstone in `peer_clocks` until server deletion is acknowledged.
    pub fn delete_document_permanently(&mut self, doc_id: &str, now_ms: i64) -> ClientResult<bool> {
        let root_update = {
            let mut dir = self.directory.lock_directory();
            dir.db_mut()
                .delete_page(doc_id)
                .map_err(|e| ClientError::Store(e.to_string()))?
        };
        self.open_docs.remove(doc_id);
        self.staged_remote_updates.remove(doc_id);
        self.loading_docs.remove(doc_id);
        self.pending_remote_loads.remove(doc_id);
        self.missing_remote_docs.remove(doc_id);
        self.synced_docs.remove(doc_id);
        self.permanently_deleted_docs.insert(doc_id.to_string());
        self.pending_acked_remote_deletes.retain(|d| d != doc_id);
        if self.active_doc_id.as_deref() == Some(doc_id) {
            self.active_doc_id = None;
        }
        self.pending_persist_updates.retain(|u| u.doc_id != doc_id);
        if !self.pending_deleted_docs.iter().any(|d| d == doc_id) {
            self.pending_deleted_docs.push(doc_id.to_string());
        }
        self.pending_remote_deletes.insert(doc_id.to_string());
        if self.sync.state() == affine_store::sync::SpaceSyncState::Ready {
            let _ = self.sync.delete_doc(doc_id, now_ms);
        }
        if let Some(bytes) = root_update {
            self.sync.push_doc_update(
                self.space_id.clone(),
                bytes,
                PushDocIntent::Update,
                now_ms,
            )?;
            return Ok(true);
        }
        Ok(false)
    }

    pub(crate) fn seed_persisted_delete_tombstones(&mut self, doc_ids: Vec<String>) {
        for id in doc_ids {
            self.permanently_deleted_docs.insert(id.clone());
            self.pending_remote_deletes.insert(id);
        }
    }

    pub fn is_permanently_deleted(&self, doc_id: &str) -> bool {
        self.permanently_deleted_docs.contains(doc_id)
    }

    pub fn is_remote_doc_missing(&self, doc_id: &str) -> bool {
        self.missing_remote_docs.contains(doc_id)
    }

    #[cfg(not(target_family = "wasm"))]
    pub(crate) fn has_pending_remote_delete(&self, doc_id: &str) -> bool {
        self.pending_remote_deletes.contains(doc_id)
    }

    #[cfg(not(target_family = "wasm"))]
    pub(crate) fn drain_pending_acked_remote_deletes(&mut self) -> Vec<String> {
        std::mem::take(&mut self.pending_acked_remote_deletes)
    }

    #[cfg(not(target_family = "wasm"))]
    pub(crate) fn enqueue_pending_persist_update(&mut self, doc_id: &str, update: Vec<u8>) {
        if !update.is_empty() && update.as_slice() != [0, 0] {
            self.pending_persist_updates.push(PendingDocUpdate {
                doc_id: doc_id.to_string(),
                update,
            });
        }
    }

    #[cfg(not(target_family = "wasm"))]
    pub(crate) fn prepend_staged_remote_update(&mut self, doc_id: &str, update: Vec<u8>) {
        if !update.is_empty() && update.as_slice() != [0, 0] {
            let entry = self
                .staged_remote_updates
                .entry(doc_id.to_string())
                .or_default();
            entry.insert(0, update);
        }
    }

    fn acknowledge_remote_delete(&mut self, doc_id: &str) {
        self.loading_docs.remove(doc_id);
        self.pending_remote_loads.remove(doc_id);
        self.pending_remote_deletes.remove(doc_id);
        if !self
            .pending_acked_remote_deletes
            .iter()
            .any(|d| d == doc_id)
        {
            self.pending_acked_remote_deletes.push(doc_id.to_string());
        }
    }

    pub(crate) fn ensure_hydrated_doc_synced(
        &mut self,
        doc_id: &str,
        now_ms: i64,
    ) -> ClientResult<()> {
        if self.permanently_deleted_docs.contains(doc_id) || self.synced_docs.contains(doc_id) {
            return Ok(());
        }
        if self.sync.state() != affine_store::sync::SpaceSyncState::Ready {
            return Ok(());
        }
        let Some(page) = self.open_docs.get(doc_id) else {
            return Ok(());
        };
        let sv = page
            .encode_state_vector_v1()
            .map_err(|e| ClientError::Store(e.to_string()))?;
        self.synced_docs.insert(doc_id.to_string());
        let _ = self.sync.load_doc(doc_id, Some(&sv), now_ms)?;
        Ok(())
    }

    fn sync_all_open_docs_on_join(&mut self, now_ms: i64) {
        let unsynced: Vec<(String, Vec<u8>)> = self
            .open_docs
            .iter()
            .filter(|(id, _)| {
                !self.synced_docs.contains(*id) && !self.permanently_deleted_docs.contains(*id)
            })
            .filter_map(|(id, page)| {
                page.encode_state_vector_v1()
                    .ok()
                    .map(|sv| (id.clone(), sv))
            })
            .collect();
        for (doc_id, sv) in unsynced {
            self.synced_docs.insert(doc_id.clone());
            let _ = self.sync.load_doc(&doc_id, Some(&sv), now_ms);
        }
    }

    pub(crate) fn process_sync_events(
        &mut self,
        now_ms: i64,
    ) -> ClientResult<Vec<affine_store::sync::SpaceSyncEvent>> {
        use affine_store::sync::{DocLifecycleAction, SpaceSyncEvent};

        let events = self.sync.drain_events();
        for ev in &events {
            match ev {
                SpaceSyncEvent::Joined { .. } => {
                    let pending_deletes: Vec<String> =
                        self.pending_remote_deletes.iter().cloned().collect();
                    for doc_id in pending_deletes {
                        let _ = self.sync.delete_doc(&doc_id, now_ms);
                    }
                    let queued: Vec<String> = std::mem::take(&mut self.pending_remote_loads)
                        .into_iter()
                        .collect();
                    for doc_id in queued {
                        let _ = self.sync.load_doc(&doc_id, None, now_ms);
                    }
                    self.sync_all_open_docs_on_join(now_ms);
                }
                SpaceSyncEvent::RemoteDocUpdates {
                    doc_id, updates, ..
                } => {
                    for bin in updates {
                        self.apply_remote_update_bytes(doc_id, bin)?;
                    }
                }
                SpaceSyncEvent::DocLoaded {
                    doc_id, missing, ..
                } => {
                    self.apply_remote_doc_loaded(doc_id, missing)?;
                }
                SpaceSyncEvent::DocNotFound { doc_id } => {
                    self.loading_docs.remove(doc_id);
                    self.pending_remote_loads.remove(doc_id);
                    if !self.open_docs.contains_key(doc_id) {
                        self.missing_remote_docs.insert(doc_id.clone());
                    }
                }
                SpaceSyncEvent::DocDeleted { doc_id } => {
                    self.acknowledge_remote_delete(doc_id);
                }
                SpaceSyncEvent::DocLifecycleApplied {
                    doc_id,
                    lifecycle,
                    deleted_doc_ids,
                    ..
                } => {
                    if *lifecycle == DocLifecycleAction::Delete {
                        self.acknowledge_remote_delete(doc_id);
                        if let Some(ids) = deleted_doc_ids {
                            for id in ids {
                                self.acknowledge_remote_delete(id);
                            }
                        }
                    }
                }
                SpaceSyncEvent::DocInvalidated { .. } => {
                    if let Ok(root_sv) = self
                        .directory
                        .lock_directory()
                        .db()
                        .root()
                        .encode_state_vector_v1()
                    {
                        let _ = self.sync.load_doc(&self.space_id, Some(&root_sv), now_ms);
                    }
                    self.synced_docs.clear();
                    self.sync_all_open_docs_on_join(now_ms);
                }
                SpaceSyncEvent::RequestFailed { doc_id, .. } => {
                    if let Some(id) = doc_id {
                        self.loading_docs.remove(id);
                        self.pending_remote_loads.remove(id);
                        self.synced_docs.remove(id);
                    }
                }
                SpaceSyncEvent::AuthRequired { doc_id, .. }
                | SpaceSyncEvent::PermissionRevoked { doc_id, .. } => {
                    if let Some(id) = doc_id {
                        self.loading_docs.remove(id);
                        self.pending_remote_loads.remove(id);
                        self.synced_docs.remove(id);
                    } else {
                        self.loading_docs.clear();
                        self.pending_remote_loads.clear();
                        self.synced_docs.clear();
                    }
                }
                SpaceSyncEvent::Disconnected { .. } => {
                    self.synced_docs.clear();
                    for id in &self.loading_docs {
                        self.pending_remote_loads.insert(id.clone());
                    }
                }
                _ => {}
            }
        }
        Ok(events)
    }

    pub(crate) fn apply_remote_update_bytes(
        &mut self,
        doc_id: &str,
        update_v1: &[u8],
    ) -> ClientResult<()> {
        if update_v1.is_empty() || update_v1 == [0, 0] {
            return Ok(());
        }
        if doc_id == self.space_id {
            self.directory
                .lock_directory()
                .db_mut()
                .apply_remote_root_update(update_v1)?;
            self.pending_persist_updates.push(PendingDocUpdate {
                doc_id: doc_id.to_string(),
                update: update_v1.to_vec(),
            });
            return Ok(());
        }
        if doc_id.starts_with("db$") {
            return self.apply_remote_db_table_update(doc_id, update_v1);
        }
        if self.permanently_deleted_docs.contains(doc_id) {
            return Ok(());
        }
        self.missing_remote_docs.remove(doc_id);
        if let Some(page) = self.open_docs.get_mut(doc_id) {
            page.apply_remote_update_v1(update_v1)
                .map_err(|e| ClientError::Store(e.to_string()))?;
            if page.inner().client_required() {
                let next_id = blocksuite_playground_doc::try_random_client_id()
                    .map_err(|e| ClientError::Store(e.to_string()))?;
                page.inner_mut().set_client(next_id);
            }
            if let Ok(snap) = page.read_page_snapshot() {
                self.directory.upsert_doc_snapshot(
                    &blocksuite_editor::EditorDocId::new(doc_id),
                    std::sync::Arc::new(snap),
                    page.revision(),
                );
            }
            self.pending_persist_updates.push(PendingDocUpdate {
                doc_id: doc_id.to_string(),
                update: update_v1.to_vec(),
            });
        } else {
            self.staged_remote_updates
                .entry(doc_id.to_string())
                .or_default()
                .push(update_v1.to_vec());
        }
        Ok(())
    }

    /// Return whether `doc_id` is currently waiting on a remote `space:load-doc` response.
    pub fn is_doc_loading(&self, doc_id: &str) -> bool {
        self.loading_docs.contains(doc_id)
    }

    /// Mark `doc_id` as loading from remote sync and issue (or queue) `space:load-doc` without
    /// inserting a synthetic empty session into `open_docs`.
    pub fn request_remote_doc_load_status(
        &mut self,
        doc_id: &str,
        now_ms: i64,
    ) -> ClientResult<()> {
        if self.permanently_deleted_docs.contains(doc_id) {
            return Err(ClientError::DocNotFound(doc_id.to_string()));
        }
        if self.open_docs.contains_key(doc_id) {
            self.loading_docs.remove(doc_id);
            return Ok(());
        }
        self.loading_docs.insert(doc_id.to_string());
        if self.sync.state() == affine_store::sync::SpaceSyncState::Ready {
            let _ = self.sync.load_doc(doc_id, None, now_ms)?;
        } else {
            self.pending_remote_loads.insert(doc_id.to_string());
        }
        Ok(())
    }

    /// Take all staged remote broadcast deltas accumulated for an unhydrated document.
    pub(crate) fn take_staged_remote_updates(&mut self, doc_id: &str) -> Vec<Vec<u8>> {
        self.staged_remote_updates
            .remove(doc_id)
            .unwrap_or_default()
    }

    /// Apply a `SpaceSyncEvent::DocLoaded` payload, hydrating an uncached document together with
    /// any staged broadcast deltas and enqueueing the fetched state for SQLite persistence.
    pub(crate) fn apply_remote_doc_loaded(
        &mut self,
        doc_id: &str,
        missing: &[u8],
    ) -> ClientResult<()> {
        self.loading_docs.remove(doc_id);
        self.pending_remote_loads.remove(doc_id);
        if self.permanently_deleted_docs.contains(doc_id) {
            self.staged_remote_updates.remove(doc_id);
            return Ok(());
        }
        if missing.is_empty() || missing == [0, 0] {
            if doc_id != self.space_id
                && !doc_id.starts_with("db$")
                && !self.open_docs.contains_key(doc_id)
                && self
                    .staged_remote_updates
                    .get(doc_id)
                    .is_none_or(|v| v.is_empty())
            {
                self.missing_remote_docs.insert(doc_id.to_string());
            }
            return Ok(());
        }
        self.missing_remote_docs.remove(doc_id);
        if doc_id == self.space_id
            || doc_id.starts_with("db$")
            || self.open_docs.contains_key(doc_id)
        {
            return self.apply_remote_update_bytes(doc_id, missing);
        }
        let mut page =
            blocksuite_playground_doc::session::PageDocSession::new(doc_id, self.client_id())
                .map_err(|e| ClientError::Store(e.to_string()))?;
        page.apply_remote_update_v1(missing)
            .map_err(|e| ClientError::Store(e.to_string()))?;
        if page.inner().client_required() {
            let next_id = blocksuite_playground_doc::try_random_client_id()
                .map_err(|e| ClientError::Store(e.to_string()))?;
            page.inner_mut().set_client(next_id);
        }
        let staged = self.take_staged_remote_updates(doc_id);
        for delta in &staged {
            page.apply_remote_update_v1(delta)
                .map_err(|e| ClientError::Store(e.to_string()))?;
            if page.inner().client_required() {
                let next_id = blocksuite_playground_doc::try_random_client_id()
                    .map_err(|e| ClientError::Store(e.to_string()))?;
                page.inner_mut().set_client(next_id);
            }
        }
        self.synced_docs.insert(doc_id.to_string());
        self.register_loaded_doc(doc_id, page);
        self.pending_persist_updates.push(PendingDocUpdate {
            doc_id: doc_id.to_string(),
            update: missing.to_vec(),
        });
        for delta in staged {
            self.pending_persist_updates.push(PendingDocUpdate {
                doc_id: doc_id.to_string(),
                update: delta,
            });
        }
        Ok(())
    }

    /// Restore drained deletion and update queues after a failed or cancelled atomic SQLite flush
    /// so a subsequent retry commits the exact same mutations without loss.
    #[cfg(not(target_family = "wasm"))]
    pub(crate) fn restore_failed_flush(
        &mut self,
        mut deleted_docs: Vec<String>,
        mut acked_deletes: Vec<String>,
        mut updates: Vec<PendingDocUpdate>,
    ) {
        for existing in std::mem::take(&mut self.pending_deleted_docs) {
            if !deleted_docs.iter().any(|d| d == &existing) {
                deleted_docs.push(existing);
            }
        }
        self.pending_deleted_docs = deleted_docs;
        for existing in std::mem::take(&mut self.pending_acked_remote_deletes) {
            if !acked_deletes.iter().any(|d| d == &existing) {
                acked_deletes.push(existing);
            }
        }
        self.pending_acked_remote_deletes = acked_deletes;
        let mut tail = std::mem::take(&mut self.pending_persist_updates);
        updates.append(&mut tail);
        self.pending_persist_updates = updates;
    }

    /// Drain document IDs permanently deleted since the last SQLite flush.
    pub fn drain_pending_deleted_docs(&mut self) -> Vec<String> {
        std::mem::take(&mut self.pending_deleted_docs)
    }

    /// Bind `doc_id` to a journal `date` in `db$docProperties` while preserving any existing
    /// properties on that row, and queue the table update for `SpaceSyncEngine` and SQLite WAL.
    pub fn set_doc_journal_date(
        &mut self,
        doc_id: &str,
        date: &str,
        now_ms: i64,
    ) -> ClientResult<()> {
        let diff = {
            let mut dir = self.directory.lock_directory();
            let existing = match dir.db().db_table(WorkspaceDbTableName::DocProperties) {
                Some(table) => table
                    .get_row::<DocPropertiesRow>(doc_id)
                    .map_err(|e| ClientError::Store(e.to_string()))?,
                None => None,
            };
            let mut row = existing.unwrap_or_else(|| DocPropertiesRow {
                id: doc_id.to_string(),
                primary_mode: Some("page".to_string()),
                edgeless_color_theme: None,
                journal: None,
                page_width: None,
                is_template: None,
                integration_type: None,
                created_by: None,
                updated_by: None,
                custom_fields: BTreeMap::new(),
            });
            row.journal = Some(date.to_string());
            dir.db_mut()
                .upsert_db_row(WorkspaceDbTableName::DocProperties, &row)
                .map_err(|e| ClientError::Store(e.to_string()))?
        };
        if !diff.is_empty() && diff.as_slice() != [0, 0] {
            self.sync.push_doc_update(
                WorkspaceDbTableName::DocProperties.local_doc_id(),
                diff,
                PushDocIntent::Update,
                now_ms,
            )?;
        }
        Ok(())
    }

    /// Upsert a folder placement row in `db$folders` and queue the table update for
    /// `SpaceSyncEngine` and SQLite WAL persistence.
    pub fn upsert_folder_row(&mut self, row: &FolderRow, now_ms: i64) -> ClientResult<()> {
        let diff = {
            let mut dir = self.directory.lock_directory();
            dir.db_mut()
                .upsert_db_row(WorkspaceDbTableName::Folders, row)
                .map_err(|e| ClientError::Store(e.to_string()))?
        };
        if !diff.is_empty() && diff.as_slice() != [0, 0] {
            self.sync.push_doc_update(
                WorkspaceDbTableName::Folders.local_doc_id(),
                diff,
                PushDocIntent::Update,
                now_ms,
            )?;
        }
        Ok(())
    }

    /// Enqueue externally returned `PendingDocUpdate`s so a subsequent `drain_pending_persist_updates`
    /// persists them atomically to SQLite WAL.
    pub fn enqueue_pending_persist_updates(&mut self, mut updates: Vec<PendingDocUpdate>) {
        self.pending_persist_updates.append(&mut updates);
    }

    pub(crate) fn apply_remote_db_table_update(
        &mut self,
        doc_id: &str,
        update_v1: &[u8],
    ) -> ClientResult<()> {
        if let Some(suffix) = doc_id.strip_prefix("db$") {
            let table = match suffix {
                "folders" => Some(WorkspaceDbTableName::Folders),
                "docProperties" => Some(WorkspaceDbTableName::DocProperties),
                "docCustomPropertyInfo" => Some(WorkspaceDbTableName::DocCustomPropertyInfo),
                "pinnedCollections" => Some(WorkspaceDbTableName::PinnedCollections),
                "explorerIcon" => Some(WorkspaceDbTableName::ExplorerIcon),
                _ => None,
            };
            if let Some(table) = table {
                self.directory
                    .lock_directory()
                    .db_mut()
                    .load_db_table(table, update_v1)?;
            }
        }
        self.pending_persist_updates.push(PendingDocUpdate {
            doc_id: doc_id.to_string(),
            update: update_v1.to_vec(),
        });
        Ok(())
    }
}
