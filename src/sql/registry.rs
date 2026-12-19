use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use tokio::sync::{Mutex as AsyncMutex, Semaphore};
use tokio::task::JoinHandle;

use super::Description;
use crate::codec::Request;
use crate::connection::Handle;
use crate::error::{Error, Result};
use crate::iproto::{key, request};

type Slot = Arc<AsyncMutex<Option<Arc<Registration>>>>;

#[derive(Default)]
struct Entry {
    holders: usize,
    slot: Slot,
}

impl Entry {
    fn acquire(&mut self) -> Slot {
        self.holders += 1;
        Arc::clone(&self.slot)
    }

    fn release(&mut self) -> Option<tokio::sync::OwnedMutexGuard<Option<Arc<Registration>>>> {
        self.holders -= 1;
        if self.holders != 0 {
            return None;
        }
        // A previous release may already own the slot, in which case it also
        // owns removal. Never allow a fresh PREPARE to overtake UNPREPARE.
        Arc::clone(&self.slot).try_lock_owned().ok()
    }
}

pub(crate) struct Registry {
    entries: Mutex<HashMap<Arc<str>, Entry>>,
    permits: Arc<Semaphore>,
}

impl Default for Registry {
    fn default() -> Self {
        Self { entries: Mutex::default(), permits: Arc::new(Semaphore::new(64)) }
    }
}

pub(super) struct Registration {
    pub(super) id: u64,
    generation: u64,
    pub(super) description: Arc<Description>,
    runtime: tokio::runtime::Handle,
}

pub(super) struct Lease {
    pub(super) handle: Handle,
    pub(super) sql: Arc<str>,
    slot: Slot,
    released: bool,
}

impl Lease {
    pub(super) fn new(handle: Handle, sql: String) -> Self {
        Self::acquire(handle, sql.into())
    }

    fn acquire(handle: Handle, sql: Arc<str>) -> Self {
        let slot = {
            let mut entries =
                handle.statements().entries.lock().expect("statement registry poisoned");
            entries.entry(Arc::clone(&sql)).or_default().acquire()
        };
        Self { handle, sql, slot, released: false }
    }

    pub(super) async fn registration(&self, generation: u64) -> Result<Arc<Registration>> {
        self.handle.within_timeout(self.ensure(generation)).await
    }

    #[expect(
        clippy::significant_drop_tightening,
        reason = "the slot must guard the entire single-flight request, including admission"
    )]
    async fn ensure(&self, generation: u64) -> Result<Arc<Registration>> {
        let mut slot = Arc::clone(&self.slot).lock_owned().await;
        if self.handle.generation() != generation {
            return Err(Error::Closed);
        }
        if let Some(current) = slot.as_ref().filter(|r| r.generation == generation) {
            return Ok(Arc::clone(current));
        }
        // Admission precedes spawning: cancellation while queued costs no task.
        let permit = Arc::clone(&self.handle.statements().permits)
            .acquire_owned()
            .await
            .map_err(|_| Error::Closed)?;
        let owner = Self::acquire(self.handle.clone(), Arc::clone(&self.sql));
        tokio::spawn(async move {
            let result = owner.prepare(generation).await;
            if let Ok(registration) = &result {
                *slot = Some(Arc::clone(registration));
            }
            // Unlock before the task drops its lease: it may be the last holder.
            drop(slot);
            drop(owner);
            drop(permit);
            result
        })
        .await
        .map_err(|_| Error::Closed)?
    }

    async fn prepare(&self, generation: u64) -> Result<Arc<Registration>> {
        let sync = self.handle.next_sync();
        let packet =
            Request::new(request::PREPARE, sync, None).str(key::SQL_TEXT, &self.sql).finish()?;
        let response = self.handle.prepare_in(sync, packet, generation).await?;
        let id = response
            .stmt_id()
            .ok_or_else(|| Error::protocol("PREPARE reply carries no statement id"))?;
        let description = match Description::decode(&response) {
            Ok(value) => value,
            Err(err) => {
                let _ = unprepare(&self.handle, generation, id).await;
                return Err(err);
            }
        };
        Ok(Arc::new(Registration {
            id,
            generation,
            description: Arc::new(description),
            runtime: tokio::runtime::Handle::current(),
        }))
    }

    pub(super) async fn release(mut self) -> Result<()> {
        let Some(task) = self.detach() else { return Ok(()) };
        self.handle.within_timeout(async { task.await.map_err(|_| Error::Closed)? }).await
    }

    #[expect(
        clippy::significant_drop_tightening,
        reason = "the slot serializes a concurrent prepare behind server cleanup"
    )]
    fn detach(&mut self) -> Option<JoinHandle<Result<()>>> {
        if self.released {
            return None;
        }
        self.released = true;
        let mut entries =
            self.handle.statements().entries.lock().expect("statement registry poisoned");
        let mut slot = entries.get_mut(&self.sql)?.release()?;
        let Some(registration) = slot.take().filter(|r| r.generation == self.handle.generation())
        else {
            entries.remove(&self.sql);
            return None;
        };
        drop(entries);
        let handle = self.handle.clone();
        let sql = Arc::clone(&self.sql);
        let sync = handle.next_sync();
        let packet = release_packet(sync, registration.id).ok()?;
        let generation = registration.generation;
        Some(registration.runtime.spawn(async move {
            let result = handle.prepare_in(sync, packet, generation).await.map(drop);
            retire(&handle, &sql, slot);
            result
        }))
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        drop(self.detach());
    }
}

fn retire(
    handle: &Handle,
    sql: &str,
    slot: tokio::sync::OwnedMutexGuard<Option<Arc<Registration>>>,
) {
    let mut entries = handle.statements().entries.lock().expect("statement registry poisoned");
    if entries.get(sql).is_some_and(|entry| entry.holders == 0) {
        entries.remove(sql);
    }
    drop(slot);
    drop(entries);
}

fn release_packet(sync: u64, id: u64) -> Result<bytes::Bytes> {
    Request::new(request::PREPARE, sync, None).uint(key::STMT_ID, id).finish()
}

async fn unprepare(handle: &Handle, generation: u64, id: u64) -> Result<()> {
    let sync = handle.next_sync();
    handle.prepare_in(sync, release_packet(sync, id)?, generation).await.map(drop)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn only_last_holder_can_release_and_new_acquisition_waits_for_cleanup() {
        let mut entry = Entry::default();
        let first = entry.acquire();
        let second = entry.acquire();
        *first.lock().await = Some(Arc::new(Registration {
            runtime: tokio::runtime::Handle::current(),
            id: 42,
            generation: 1,
            description: Arc::new(Description { columns: vec![], parameters: vec![] }),
        }));
        assert!(entry.release().is_none());
        assert_eq!(second.try_lock().unwrap().as_ref().unwrap().id, 42);
        let mut closing = entry.release().unwrap();
        assert_eq!(closing.take().unwrap().id, 42);
        let next = entry.acquire();
        assert!(next.try_lock().is_err());
        drop(closing);
        assert!(next.try_lock().unwrap().is_none());
    }
}
