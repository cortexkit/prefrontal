//! Rehearse the lap that finishes old attempts and deletes the texts of
//! finished workers and closed items on a copy of the live store.
//!
//! Usage: text_expiry_rehearsal <COPY_DB> [KEEP_DAYS]
//!
//! The lap meets rows from every earlier version, which no fixture covers, and
//! one row it can't read stops the deletion for the whole store. Make the copy
//! as `migration_rehearsal` says, with `archive.db` beside it.
use prefrontal_core_store::{
    open_production_copy, payload_archive::TextCursor, AlfonsoCoreStore, CoreStoreError,
};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

#[path = "support/live_stores.rs"]
mod live_stores;

#[derive(Default)]
struct Pass {
    pages: usize,
    changed: usize,
    total: Duration,
    longest: Duration,
}

impl Pass {
    fn page<T>(
        &mut self,
        run: impl FnOnce() -> Result<(usize, T), CoreStoreError>,
    ) -> Result<T, CoreStoreError> {
        let started = Instant::now();
        let (changed, rest) = run()?;
        let elapsed = started.elapsed();
        self.pages += 1;
        self.changed += changed;
        self.total += elapsed;
        self.longest = self.longest.max(elapsed);
        Ok(rest)
    }

    fn print(&self, name: &str) {
        println!(
            "{name}: pages={} changed={} total_ms={} longest_page_ms={}",
            self.pages,
            self.changed,
            self.total.as_millis(),
            self.longest.as_millis()
        );
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let path = args
        .next()
        .ok_or("usage: text_expiry_rehearsal <COPY_DB> [KEEP_DAYS]")?;
    let keep_days: u32 = args.next().map_or(Ok(30), |days| days.parse())?;
    let path = std::path::Path::new(&path).canonicalize()?;
    if live_stores::paths().any(|live| live == path) {
        return Err("refusing the live store; rehearse on a copy".into());
    }
    let store = open_production_copy(path.to_string_lossy(), AlfonsoCoreStore::open_cut_release)?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as i64;
    if !store.finished_task_texts_ready()? {
        return Err("the copy lacks the two indexes that are built after a start".into());
    }

    let mut attempts = Pass::default();
    let mut after = String::new();
    while let Some(next) = attempts.page(|| store.finish_old_attempts_page(&after, now))? {
        after = next;
    }
    attempts.print("old attempts");

    let mut tasks = Pass::default();
    let mut roots = Pass::default();
    let mut root = None::<String>;
    while let Some(next) = roots.page(|| {
        store
            .next_finished_task_root(root.as_deref())
            .map(|root| (usize::from(root.is_some()), root))
    })? {
        let mut cursor = Some(TextCursor::default());
        while let Some(after) = cursor {
            cursor = tasks.page(|| {
                store
                    .delete_finished_task_texts(&next, keep_days, &after, now, |_, _, _| None)
                    .map(|page| (page.deleted, page.next))
            })?;
        }
        root = Some(next);
    }
    roots.print("folders");
    tasks.print("task texts");
    let mut pauses = Pass::default();
    pauses.page(|| {
        store
            .delete_pause_texts_of_finished_tasks()
            .map(|deleted| (deleted, ()))
    })?;
    pauses.print("messages to paused workers");

    let mut found = Pass::default();
    let mut briefs = Pass::default();
    let mut cursor = Some(TextCursor::default());
    while let Some(after) = cursor {
        let (mut due, next) = found.page(|| {
            store
                .closed_item_briefs(&after, now)
                .map(|(items, next)| (items.len(), (items, next)))
        })?;
        due.retain(|item| item.root.is_none() || item.due(keep_days, now));
        while !due.is_empty() {
            let done =
                briefs.page(|| store.delete_closed_item_briefs(&due, now, |_, _, _| None))?;
            due.drain(..done.max(1));
        }
        cursor = next;
    }
    found.print("closed items");
    briefs.print("item briefs");
    println!("lap: passed");
    Ok(())
}
