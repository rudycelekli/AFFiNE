//! Async off-main-thread native `PdfPageProvider` backed by `HayroPdfRenderer`:
//! - Parses each distinct `(cache_key, len, content_hash)` PDF at most once (`<= 4` docs LRU)
//!   and extracts all page `(width_pt, height_pt)` dimensions up front without rasterization.
//! - Retains ZERO permanent pixel caches in the provider; background worker completions live
//!   only in a bounded (`<= 32 MiB`) take-on-read staging mailbox until `PlaygroundView` moves
//!   them into its single authoritative `<= 96 MiB` viewer cache (or drops them via `drop_image`).

use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{Arc, Condvar, Mutex, OnceLock},
};

use blocksuite_preview::pdf::{HayroPdfRenderer, PdfPageRenderer, PdfRenderRequest};

use super::{
    PdfAsyncPageResult, PdfPageCount, PdfPageProvider, PdfPreviewPage,
    code_preview::notify_preview_wakeup,
    pdf_preview::{
        MAX_SINGLE_PDF_PAGE_RGBA_BYTES, PdfStagingMailbox, clamp_pdf_raster_scale,
        fast_pdf_content_hash,
    },
    preview::rgba_buffer_to_render_image,
};

const MAX_PARSED_PDF_DOCS: usize = 4;
const PDF_WORKER_THREADS: usize = 2;
const MAX_QUEUED_PDF_JOBS: usize = 24;

type PdfDocKey = (String, usize, u64);
type PdfJobKey = (u64, PdfDocKey, usize, u32);

#[derive(Clone)]
struct ParsedPdfEntry {
    renderers: Arc<[Mutex<HayroPdfRenderer>; PDF_WORKER_THREADS]>,
    dims: Arc<Vec<(f32, f32)>>,
}

#[derive(Default)]
struct ParsedDocCache {
    map: HashMap<PdfDocKey, ParsedPdfEntry>,
    invalid: HashSet<PdfDocKey>,
    order: VecDeque<PdfDocKey>,
}

impl ParsedDocCache {
    fn get(&mut self, key: &PdfDocKey) -> Option<Result<ParsedPdfEntry, ()>> {
        if self.invalid.contains(key) {
            return Some(Err(()));
        }
        let entry = self.map.get(key)?.clone();
        if self.order.back() != Some(key) {
            self.order.retain(|k| k != key);
            self.order.push_back(key.clone());
        }
        Some(Ok(entry))
    }

    fn insert_valid(&mut self, key: PdfDocKey, entry: ParsedPdfEntry) {
        if !self.map.contains_key(&key) {
            while self.map.len() >= MAX_PARSED_PDF_DOCS {
                let Some(oldest) = self.order.pop_front() else {
                    break;
                };
                self.map.remove(&oldest);
            }
            self.order.push_back(key.clone());
        }
        self.map.insert(key, entry);
    }

    fn insert_invalid(&mut self, key: PdfDocKey) {
        if self.invalid.len() >= 64 {
            self.invalid.clear();
        }
        self.invalid.insert(key);
    }
}

struct PdfRenderJob {
    key: PdfJobKey,
    renderers: Arc<[Mutex<HayroPdfRenderer>; PDF_WORKER_THREADS]>,
    page_count: usize,
    scale: f32,
}

#[derive(Default)]
struct PdfWorkerQueue {
    jobs: VecDeque<PdfRenderJob>,
    in_flight: HashSet<PdfJobKey>,
    active_workers: usize,
}

struct NativePdfRuntime {
    docs: Mutex<ParsedDocCache>,
    mailbox: Mutex<PdfStagingMailbox<PdfJobKey>>,
    queue: Mutex<PdfWorkerQueue>,
    cv_work: Condvar,
    cv_idle: Condvar,
}

fn pdf_runtime() -> &'static Arc<NativePdfRuntime> {
    static RT: OnceLock<Arc<NativePdfRuntime>> = OnceLock::new();
    RT.get_or_init(|| {
        let rt = Arc::new(NativePdfRuntime {
            docs: Mutex::new(ParsedDocCache::default()),
            mailbox: Mutex::new(PdfStagingMailbox::with_cap(MAX_SINGLE_PDF_PAGE_RGBA_BYTES)),
            queue: Mutex::new(PdfWorkerQueue::default()),
            cv_work: Condvar::new(),
            cv_idle: Condvar::new(),
        });
        for idx in 0..PDF_WORKER_THREADS {
            let worker_rt = Arc::clone(&rt);
            let _ = std::thread::Builder::new()
                .name(format!("affine-pdf-preview-{idx}"))
                .spawn(move || pdf_worker_loop(worker_rt, idx));
        }
        rt
    })
}

fn doc_key_for(cache_key: &str, bytes: &[u8]) -> PdfDocKey {
    (
        cache_key.to_string(),
        bytes.len(),
        fast_pdf_content_hash(bytes),
    )
}

fn resolve_parsed_doc(cache_key: &str, bytes: &[u8]) -> Result<ParsedPdfEntry, ()> {
    let key = doc_key_for(cache_key, bytes);
    let rt = pdf_runtime();
    if let Some(hit) = rt.docs.lock().unwrap_or_else(|p| p.into_inner()).get(&key) {
        return hit;
    }
    let parsed = match (
        HayroPdfRenderer::from_bytes(bytes.to_vec()),
        HayroPdfRenderer::from_bytes(bytes.to_vec()),
    ) {
        (Ok(doc0), Ok(doc1)) if doc0.page_count() > 0 => {
            let count = doc0.page_count();
            let mut dims = Vec::with_capacity(count);
            for i in 0..count {
                let sz = doc0
                    .page_size(i)
                    .map(|s| (s.width_pt.max(1.0), s.height_pt.max(1.0)))
                    .unwrap_or((595.0, 842.0));
                dims.push(sz);
            }
            Ok(ParsedPdfEntry {
                renderers: Arc::new([Mutex::new(doc0), Mutex::new(doc1)]),
                dims: Arc::new(dims),
            })
        }
        _ => Err(()),
    };
    let mut docs = rt.docs.lock().unwrap_or_else(|p| p.into_inner());
    match &parsed {
        Ok(entry) => docs.insert_valid(key, entry.clone()),
        Err(()) => docs.insert_invalid(key),
    }
    parsed
}

fn render_with_entry(
    entry: &ParsedPdfEntry,
    page_index: usize,
    scale: f32,
) -> Option<(PdfPreviewPage, usize)> {
    let page_count = entry.dims.len();
    if page_index >= page_count {
        return None;
    }
    let (w_pt, h_pt) = entry.dims[page_index];
    let eff_scale = clamp_pdf_raster_scale(w_pt, h_pt, scale);
    let buf = {
        let guard = entry.renderers[0].lock().unwrap_or_else(|p| p.into_inner());
        guard
            .render_page(PdfRenderRequest::for_page(page_index, eff_scale))
            .ok()?
    };
    let bytes = buf.byte_len();
    let image = rgba_buffer_to_render_image(&buf)?;
    Some((
        PdfPreviewPage {
            page_index,
            page_count,
            image,
            width_pt: buf.logical_width.max(1.0),
            height_pt: buf.logical_height.max(1.0),
        },
        bytes,
    ))
}

fn pdf_worker_loop(rt: Arc<NativePdfRuntime>, worker_idx: usize) {
    loop {
        let job = {
            let mut q = rt.queue.lock().unwrap_or_else(|p| p.into_inner());
            while q.jobs.is_empty() {
                q = rt.cv_work.wait(q).unwrap_or_else(|p| p.into_inner());
            }
            let Some(job) = q.jobs.pop_front() else {
                continue;
            };
            q.active_workers += 1;
            job
        };

        let slot_idx = worker_idx % PDF_WORKER_THREADS;
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let buf = {
                let guard = job.renderers[slot_idx]
                    .lock()
                    .unwrap_or_else(|p| p.into_inner());
                guard
                    .render_page(PdfRenderRequest::for_page(job.key.2, job.scale))
                    .ok()
            }?;
            let bytes = buf.byte_len();
            let image = rgba_buffer_to_render_image(&buf)?;
            Some((
                PdfPreviewPage {
                    page_index: job.key.2,
                    page_count: job.page_count,
                    image,
                    width_pt: buf.logical_width.max(1.0),
                    height_pt: buf.logical_height.max(1.0),
                },
                bytes,
            ))
        }))
        .ok()
        .flatten();

        let still_wanted = {
            let mut q = rt.queue.lock().unwrap_or_else(|p| p.into_inner());
            q.in_flight.remove(&job.key)
        };
        if still_wanted {
            let mut mb = rt.mailbox.lock().unwrap_or_else(|p| p.into_inner());
            match outcome {
                Some((page, bytes)) => {
                    let _ = mb.stage_ready(job.key.clone(), page, bytes);
                }
                None => mb.stage_failed(job.key.clone()),
            }
            drop(mb);
            notify_preview_wakeup();
        }
        {
            let mut q = rt.queue.lock().unwrap_or_else(|p| p.into_inner());
            q.active_workers = q.active_workers.saturating_sub(1);
            if q.jobs.is_empty() && q.active_workers == 0 {
                rt.cv_idle.notify_all();
            }
        }
    }
}

pub(super) struct NativePdfPageProvider;

impl PdfPageProvider for NativePdfPageProvider {
    fn page_count(&self, cache_key: &str, bytes: &[u8]) -> PdfPageCount {
        match resolve_parsed_doc(cache_key, bytes) {
            Ok(entry) => PdfPageCount::Ready(entry.dims.len()),
            Err(()) => PdfPageCount::Invalid,
        }
    }

    fn page_dimensions(&self, cache_key: &str, bytes: &[u8]) -> Option<Vec<(f32, f32)>> {
        let entry = resolve_parsed_doc(cache_key, bytes).ok()?;
        Some((*entry.dims).clone())
    }

    fn render_pdf_page(
        &self,
        cache_key: &str,
        bytes: &[u8],
        page_index: usize,
        scale: f32,
    ) -> Option<PdfPreviewPage> {
        let entry = resolve_parsed_doc(cache_key, bytes).ok()?;
        render_with_entry(&entry, page_index, scale).map(|(page, _)| page)
    }

    fn request_pdf_page_async(
        &self,
        cache_key: &str,
        bytes: &[u8],
        page_index: usize,
        scale: f32,
    ) -> PdfAsyncPageResult {
        self.request_pdf_page_scoped(0, cache_key, bytes, page_index, scale)
    }

    fn request_pdf_page_scoped(
        &self,
        scope_id: u64,
        cache_key: &str,
        bytes: &[u8],
        page_index: usize,
        scale: f32,
    ) -> PdfAsyncPageResult {
        let Ok(entry) = resolve_parsed_doc(cache_key, bytes) else {
            return PdfAsyncPageResult::Failed;
        };
        let page_count = entry.dims.len();
        if page_index >= page_count {
            return PdfAsyncPageResult::Failed;
        }
        let (w_pt, h_pt) = entry.dims[page_index];
        let eff_scale = clamp_pdf_raster_scale(w_pt, h_pt, scale);
        let scale_bits = eff_scale.to_bits();
        let doc_key = doc_key_for(cache_key, bytes);
        let job_key: PdfJobKey = (scope_id, doc_key.clone(), page_index, scale_bits);
        let rt = pdf_runtime();
        if let Some(staged) = rt
            .mailbox
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take(&job_key)
        {
            return match staged {
                Ok(page) => PdfAsyncPageResult::Ready(page),
                Err(()) => PdfAsyncPageResult::Failed,
            };
        }

        let mut q = rt.queue.lock().unwrap_or_else(|p| p.into_inner());
        if !q.in_flight.contains(&job_key) {
            let thumb_bits = 0.35_f32.to_bits();
            if scale_bits != thumb_bits {
                let PdfWorkerQueue {
                    jobs, in_flight, ..
                } = &mut *q;
                jobs.retain(|existing| {
                    let supersede = existing.key.0 == scope_id
                        && existing.key.1 == doc_key
                        && existing.key.2 == page_index
                        && existing.key.3 != thumb_bits
                        && existing.key.3 != scale_bits;
                    if supersede {
                        in_flight.remove(&existing.key);
                    }
                    !supersede
                });
            }
            while q.jobs.len() >= MAX_QUEUED_PDF_JOBS {
                // Drop queued low-priority thumbnail jobs first before evicting oldest main-page job.
                let thumb_idx = q.jobs.iter().position(|j| j.key.3 == thumb_bits);
                let dropped = if let Some(idx) = thumb_idx {
                    q.jobs.remove(idx)
                } else {
                    q.jobs.pop_front()
                };
                let Some(dropped) = dropped else {
                    break;
                };
                q.in_flight.remove(&dropped.key);
            }
            q.in_flight.insert(job_key.clone());
            let new_job = PdfRenderJob {
                key: job_key,
                renderers: Arc::clone(&entry.renderers),
                page_count,
                scale: eff_scale,
            };
            if scale_bits != thumb_bits {
                let first_thumb = q
                    .jobs
                    .iter()
                    .position(|j| j.key.3 == thumb_bits)
                    .unwrap_or(q.jobs.len());
                q.jobs.insert(first_thumb, new_job);
            } else {
                q.jobs.push_back(new_job);
            }
            rt.cv_work.notify_one();
        }
        PdfAsyncPageResult::Pending
    }
}

/// Drops unstarted main-page background jobs (and cancels in-flight staging) for `(scope_id, source_id)`
/// outside `keep_pages` so fast scrolling across 100+ pages renders the stopped viewport page next
/// without waiting behind or being evicted by stale scrolled-past pages.
pub fn prune_unstarted_native_pdf_jobs_for_source(
    scope_id: u64,
    source_id: &str,
    keep_pages: &HashSet<usize>,
    keep_embedded_scale: bool,
) {
    let thumb_bits = 0.35_f32.to_bits();
    let embed_bits = 1.5_f32.to_bits();
    let rt = pdf_runtime();
    let mut q = rt.queue.lock().unwrap_or_else(|p| p.into_inner());
    let PdfWorkerQueue {
        jobs, in_flight, ..
    } = &mut *q;
    let should_keep = |key: &PdfJobKey| -> bool {
        key.0 != scope_id
            || key.1.0 != source_id
            || key.3 == thumb_bits
            || (keep_embedded_scale && key.3 == embed_bits)
            || keep_pages.contains(&key.2)
    };
    jobs.retain(|job| should_keep(&job.key));
    in_flight.retain(should_keep);
}

/// Deterministically blocks until all enqueued native background PDF preview jobs complete.
/// Intended for headless offscreen screenshot harnesses and `TestSession::settle` (zero `sleep`).
pub fn flush_native_pdf_previews() {
    let rt = pdf_runtime();
    let mut q = rt.queue.lock().unwrap_or_else(|p| p.into_inner());
    while !q.jobs.is_empty() || q.active_workers > 0 {
        q = rt.cv_idle.wait(q).unwrap_or_else(|p| p.into_inner());
    }
}

/// Drains unconsumed staged background PDF renders belonging strictly to `(scope_id, source_id)`
/// (excluding `keep_scales`), returning their `RenderImage` handles for deferred `window.drop_image`
/// reclamation without disturbing other views or embedded previews.
pub fn clear_staged_native_pdf_previews_for_source(
    scope_id: u64,
    source_id: &str,
    keep_scales: &[u32],
) -> Vec<Arc<ui::RenderImage>> {
    let rt = pdf_runtime();
    let mut mb = rt.mailbox.lock().unwrap_or_else(|p| p.into_inner());
    mb.drain_matching(|(sc_id, doc_k, _, sc)| {
        *sc_id == scope_id && doc_k.0 == source_id && !keep_scales.contains(sc)
    })
}

/// Drains staged background PDF renders for `(scope_id, source_id)` whose `(page_index, scale_bits)`
/// is NOT in `keep_keys`, immediately reclaiming superseded fallback scales (`1.0x`) once upgraded.
pub fn retain_staged_native_pdf_previews_for_source(
    scope_id: u64,
    source_id: &str,
    keep_keys: &HashSet<(usize, u32)>,
) -> Vec<Arc<ui::RenderImage>> {
    let rt = pdf_runtime();
    let mut mb = rt.mailbox.lock().unwrap_or_else(|p| p.into_inner());
    mb.drain_matching(|(sc_id, doc_k, page_idx, sc)| {
        *sc_id == scope_id && doc_k.0 == source_id && !keep_keys.contains(&(*page_idx, *sc))
    })
}

/// Total RGBA bytes currently waiting in the native staging mailbox (`0` once consumed).
pub fn native_pdf_staged_bytes() -> usize {
    pdf_runtime()
        .mailbox
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .total_bytes()
}

/// Returns `true` when no native background PDF rasterization jobs are queued or running.
pub fn native_pdf_is_idle() -> bool {
    let q = pdf_runtime()
        .queue
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    q.jobs.is_empty() && q.active_workers == 0
}
