//! Bounded process-local caching for public issuer metadata and signing keys.
use std::{
    collections::HashMap,
    sync::{Arc, LazyLock, Mutex},
    time::{Duration, Instant},
};

use hubuum_auth_core::protocol::Transport;
use serde_json::Value;
use tokio::sync::{Mutex as AsyncMutex, Semaphore};

use crate::OidcError;

const MAX_DOCUMENTS: usize = 128;
const RETRY_INTERVAL: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum Purpose {
    Interactive,
    InteractiveKeyMiss,
    Delegated,
}

type Key = (String, bool, Purpose);
static DOCUMENTS: LazyLock<Mutex<HashMap<Key, Arc<Entry>>>> = LazyLock::new(Mutex::default);

struct Entry {
    response: AsyncMutex<Option<Response>>,
    waiters: Semaphore,
}

struct Response {
    fetched: Instant,
    refreshed_on_miss: bool,
    value: Result<Arc<Value>, OidcError>,
}

impl Response {
    fn reusable(&self, purpose: Purpose, kid: Option<&str>) -> bool {
        let age = self.fetched.elapsed();
        if purpose == Purpose::InteractiveKeyMiss {
            return age < RETRY_INTERVAL && (self.refreshed_on_miss || self.value.is_err());
        }
        if age < RETRY_INTERVAL {
            return true;
        }
        let Ok(value) = &self.value else {
            return false;
        };
        purpose == Purpose::Delegated
            && age < Duration::from_secs(60)
            && kid.is_some_and(|kid| {
                value["keys"]
                    .as_array()
                    .is_some_and(|keys| keys.iter().any(|key| key["kid"] == kid))
            })
    }
}

pub(super) async fn fetch(
    transport: Transport,
    url: &str,
    purpose: Purpose,
    kid: Option<&str>,
) -> Result<Arc<Value>, OidcError> {
    // A rotation refresh replaces the keys used by ordinary interactive reads.
    let cache_purpose = match purpose {
        Purpose::InteractiveKeyMiss => Purpose::Interactive,
        other => other,
    };
    let key = (
        url.to_owned(),
        transport.allow_private_targets(),
        cache_purpose,
    );
    let entry = {
        let mut entries = DOCUMENTS.lock().unwrap_or_else(|err| err.into_inner());
        if entries.len() >= MAX_DOCUMENTS && !entries.contains_key(&key) {
            entries.retain(|_, entry| {
                Arc::strong_count(entry) > 1
                    || entry.response.try_lock().is_ok_and(|slot| {
                        slot.as_ref().is_some_and(|response| {
                            response.fetched.elapsed() < Duration::from_secs(60)
                        })
                    })
            });
            if entries.len() >= MAX_DOCUMENTS {
                return Err(OidcError::Unavailable);
            }
        }
        entries
            .entry(key)
            .or_insert_with(|| {
                Arc::new(Entry {
                    response: AsyncMutex::new(None),
                    waiters: Semaphore::new(32),
                })
            })
            .clone()
    };
    entry.get(purpose, kid, transport.json(url)).await
}

impl Entry {
    async fn get(
        &self,
        purpose: Purpose,
        kid: Option<&str>,
        load: impl Future<Output = Result<Value, OidcError>>,
    ) -> Result<Arc<Value>, OidcError> {
        let _waiter = self
            .waiters
            .try_acquire()
            .map_err(|_| OidcError::Unavailable)?;
        let mut slot = self.response.lock().await;
        if let Some(response) = slot.as_ref()
            && response.reusable(purpose, kid)
        {
            return response.value.clone();
        }
        let value = load.await.map(Arc::new);
        *slot = Some(Response {
            fetched: Instant::now(),
            refreshed_on_miss: purpose == Purpose::InteractiveKeyMiss,
            value: value.clone(),
        });
        value
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;
    #[tokio::test]
    async fn simultaneous_issuer_document_reads_share_the_load() {
        let entry = Entry {
            response: AsyncMutex::new(None),
            waiters: Semaphore::new(32),
        };
        let calls = std::cell::Cell::new(0);
        let load = || async {
            calls.set(calls.get() + 1);
            tokio::task::yield_now().await;
            Ok(serde_json::json!({"keys":[{"kid":"current"}]}))
        };
        let (first, second) = tokio::join!(
            entry.get(Purpose::Delegated, Some("current"), load()),
            entry.get(Purpose::Delegated, Some("current"), load())
        );
        assert!(Arc::ptr_eq(&first.unwrap(), &second.unwrap()));
        assert_eq!(calls.get(), 1);
    }

    #[tokio::test]
    async fn interactive_key_miss_replaces_cached_keys_once_during_cooldown() {
        let entry = Entry {
            response: AsyncMutex::new(None),
            waiters: Semaphore::new(32),
        };
        let load = |kid| async move { Ok(serde_json::json!({"keys":[{"kid":kid}]})) };
        entry
            .get(Purpose::Interactive, None, load("old"))
            .await
            .unwrap();
        let rotated = entry
            .get(Purpose::InteractiveKeyMiss, None, load("new"))
            .await
            .unwrap();
        assert_eq!(rotated["keys"][0]["kid"], "new");
        for purpose in [Purpose::InteractiveKeyMiss, Purpose::Interactive] {
            let cached = entry.get(purpose, None, load("unused")).await.unwrap();
            assert!(Arc::ptr_eq(&rotated, &cached));
        }
    }

    #[rstest]
    #[case(1, "unknown", true)]
    #[case(6, "unknown", false)]
    #[case(6, "current", true)]
    #[case(61, "current", false)]
    fn delegated_refresh_window(#[case] seconds: u64, #[case] kid: &str, #[case] reuse: bool) {
        let response = Response {
            fetched: Instant::now() - Duration::from_secs(seconds),
            refreshed_on_miss: false,
            value: Ok(Arc::new(serde_json::json!({"keys":[{"kid":"current"}]}))),
        };
        assert_eq!(response.reusable(Purpose::Delegated, Some(kid)), reuse);
    }
}
