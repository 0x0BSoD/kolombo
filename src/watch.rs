//! An informer whose failures stay visible: the store plus the health of the watch that fills it.

use futures::StreamExt;
use kube::{
    Api, Resource,
    runtime::{WatchStreamExt, reflector, reflector::store::Writer, watcher},
};
use serde::de::DeserializeOwned;
use std::{
    fmt::Debug,
    hash::Hash,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{sync::oneshot, task::JoinHandle};

/// After the first list, an error older than this is forgotten: a watch that reconnects on a quiet
/// resource emits nothing to clear it. A lasting failure repeats well within it (backoff is at most
/// 30s, doubled by jitter).
const STALE: Duration = Duration::from_secs(90);

#[derive(Default)]
struct Health {
    listed: bool,
    error: Option<(String, Instant)>,
}

impl Health {
    fn observe<K>(&mut self, event: &Result<watcher::Event<K>, watcher::Error>, now: Instant) {
        use watcher::Event;
        match event {
            Err(e) => self.error = Some((e.to_string(), now)),
            // Every retry of a failing list starts with Init, so it proves nothing.
            Ok(Event::Init) => {}
            Ok(Event::InitDone) => {
                self.listed = true;
                self.error = None;
            }
            Ok(Event::InitApply(_) | Event::Apply(_) | Event::Delete(_)) => self.error = None,
        }
    }

    fn error(&self, now: Instant) -> Option<&str> {
        self.error
            .as_ref()
            .filter(|(_, at)| !self.listed || now.duration_since(*at) < STALE)
            .map(|(e, _)| e.as_str())
    }
}

/// A running watch; dropping it stops it.
pub struct Watch {
    task: JoinHandle<()>,
    health: Arc<Mutex<Health>>,
    settled: Option<oneshot::Receiver<()>>,
}

impl Watch {
    /// The current failure of the watch, if any.
    pub fn error(&self) -> Option<String> {
        self.health
            .lock()
            .unwrap()
            .error(Instant::now())
            .map(str::to_string)
    }

    /// True once a full list has arrived: only then does an empty store mean "nothing there".
    pub fn listed(&self) -> bool {
        self.health.lock().unwrap().listed
    }

    /// Resolves when the first list arrived or failed, or the watch was dropped. Some only once.
    pub fn settled(&mut self) -> Option<oneshot::Receiver<()>> {
        self.settled.take()
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        // Dropping a JoinHandle only detaches the task; without abort the watch would run forever.
        self.task.abort();
    }
}

/// Mirror what `api` lists into the writer's store, retrying with backoff on errors.
pub fn spawn<K>(
    rt: &tokio::runtime::Handle,
    api: Api<K>,
    config: watcher::Config,
    writer: Writer<K>,
) -> Watch
where
    K: Resource + Clone + DeserializeOwned + Debug + Send + Sync + 'static,
    K::DynamicType: Eq + Hash + Clone + Send + Sync,
{
    let health: Arc<Mutex<Health>> = Arc::default();
    let (tx, rx) = oneshot::channel();
    // managedFields is 30-50% of an object and never shown (kubectl hides it too): drop it before caching.
    let stream = reflector(
        writer,
        watcher(api, config).modify(|o| o.meta_mut().managed_fields = None),
    )
    .default_backoff();
    let shared = health.clone();
    let mut tx = Some(tx);
    // The stream does nothing unless polled, so drive it in a background task.
    let task = rt.spawn(stream.for_each(move |event| {
        let done = {
            let mut h = shared.lock().unwrap();
            h.observe(&event, Instant::now());
            h.listed || h.error.is_some()
        };
        if done && let Some(tx) = tx.take() {
            let _ = tx.send(());
        }
        async {}
    }));
    Watch {
        task,
        health,
        settled: Some(rx),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use k8s_openapi::api::core::v1::Pod;
    use watcher::Event;

    fn failure() -> Result<Event<Pod>, watcher::Error> {
        Err(watcher::Error::NoResourceVersion)
    }

    #[test]
    fn an_error_survives_retries_and_clears_on_data() {
        let t = Instant::now();
        let mut h = Health::default();
        h.observe(&failure(), t);
        h.observe::<Pod>(&Ok(Event::Init), t);
        assert!(
            h.error(t + STALE * 2).is_some(),
            "never listed: the error stays"
        );
        h.observe::<Pod>(&Ok(Event::InitDone), t);
        assert!(h.listed && h.error(t).is_none(), "an empty list is success");
    }

    #[test]
    fn an_error_after_the_first_list_expires() {
        let t = Instant::now();
        let mut h = Health::default();
        h.observe::<Pod>(&Ok(Event::InitDone), t);
        h.observe(&failure(), t);
        assert!(h.error(t).is_some());
        assert!(h.error(t + STALE).is_none());
    }

    async fn until(what: impl Fn() -> bool) {
        for _ in 0..500 {
            if what() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("timed out");
    }

    fn pods(client: kube::Client) -> (Watch, kube::runtime::reflector::Store<Pod>) {
        let (store, writer) = reflector::store();
        let rt = tokio::runtime::Handle::current();
        let watch = spawn(&rt, Api::all(client), Default::default(), writer);
        (watch, store)
    }

    #[tokio::test]
    async fn a_forbidden_list_is_reported_until_a_retry_works() {
        let mut lists = 0;
        let (mut watch, store) = pods(crate::fake::client(move |uri| {
            if uri.contains("watch=true") {
                return None;
            }
            lists += 1;
            Some(match lists {
                1 => crate::fake::status(403, "pods is forbidden"),
                _ => crate::fake::list("Pod", &[]),
            })
        }));
        watch.settled().unwrap().await.unwrap();
        assert!(!watch.listed());
        assert!(watch.error().unwrap().contains("pods is forbidden"));
        until(|| watch.listed()).await;
        assert!(watch.error().is_none() && store.state().is_empty());
    }

    #[tokio::test]
    async fn a_failing_watch_after_the_list_keeps_the_objects() {
        let (watch, store) = pods(crate::fake::client(|uri| {
            Some(if uri.contains("watch=true") {
                crate::fake::status(500, "watch broke")
            } else {
                crate::fake::list("Pod", &[r#"{"metadata": {"name": "a", "namespace": "n"}}"#])
            })
        }));
        until(|| watch.error().is_some()).await;
        assert!(watch.listed() && watch.error().unwrap().contains("watch broke"));
        assert_eq!(store.state().len(), 1);
    }
}
