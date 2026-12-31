//! A definition is queued once per link, before its first submission.
//! A hash collision can only cause fallback, never route substitution.
use std::{hash::BuildHasher, time::Instant};

use bytes::Bytes;
use tokio::sync::OnceCell;

use super::Sender;
use crate::{
    Client, Endpoint, MethodName, Result,
    managed::protocol::{Control, TEMPLATES, Template},
};

pub(super) struct Templates {
    hash: foldhash::fast::RandomState,
    slots: Box<[OnceCell<Template>]>,
}

impl Default for Templates {
    fn default() -> Self {
        Self {
            hash: Default::default(),
            slots: (0..TEMPLATES).map(|_| OnceCell::new()).collect(),
        }
    }
}

impl Templates {
    pub(super) async fn get(
        &self,
        sender: &Sender,
        endpoint: &Endpoint,
        method: &MethodName,
        client: &Client,
        deadline: Instant,
    ) -> Result<Option<u16>> {
        if !Template::fits(endpoint, method) {
            return Ok(None);
        }
        let key = (
            endpoint,
            method,
            client.timeout,
            client.max_retries,
            client.use_msgpack,
        );
        let index = self.hash.hash_one(key) as usize % TEMPLATES;
        let template = index as u16;
        let cell = &self.slots[index];
        let spec = if let Some(spec) = cell.get() {
            spec
        } else {
            // Another caller may own the definition with a later deadline.
            let define = cell.get_or_try_init(|| async {
                let spec = Template {
                    endpoint: endpoint.clone(),
                    method: method.clone(),
                    timeout: client.timeout,
                    max_retries: client.max_retries,
                    use_msgpack: client.use_msgpack,
                };
                sender
                    .send(
                        Control::Define {
                            template,
                            spec: spec.clone(),
                        },
                        Bytes::new(),
                        deadline,
                    )
                    .await?;
                Ok::<_, crate::Error>(spec)
            });
            tokio::time::timeout_at(deadline.into(), define)
                .await
                .map_err(|_| crate::ErrorKind::Timeout)??
        };
        Ok((key
            == (
                &spec.endpoint,
                &spec.method,
                spec.timeout,
                spec.max_retries,
                spec.use_msgpack,
            ))
            .then_some(template))
    }
}

#[cfg(test)]
mod tests {
    use std::{net::SocketAddr, sync::Arc, time::Duration};

    use bytes::BytesMut;
    use ruapc_bufpool::managed::ring;
    use tokio::{sync::Barrier, task::JoinSet};

    use super::*;
    use crate::managed::{
        protocol::{Descriptor, Op, Submission},
        stream::test_sender as pair,
    };

    fn deadline() -> Instant {
        Instant::now() + Duration::from_secs(30)
    }

    fn controls(reader: &mut ring::Reader) -> Vec<Control> {
        let mut input = BytesMut::new();
        reader.read(&mut input, ring::CAPACITY).unwrap();
        let mut frames = Vec::new();
        while !input.is_empty() {
            let (control, data) = ruapc_wire::ipc::decode_frame(&mut input).unwrap().unwrap();
            assert!(data.is_empty());
            frames.push(control);
        }
        frames
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_first_use_publishes_one_definition_before_all_submissions() {
        const CALLERS: usize = 32;
        let (sender, _stream, _peer, mut reader) = pair();
        let templates = Arc::new(Templates::default());
        let endpoint: Endpoint = "tcp+rdma://127.0.0.1:80,127.0.0.1:81".parse().unwrap();
        let client = Client {
            timeout: Duration::from_millis(350),
            max_retries: 7,
            use_msgpack: false,
            ..Client::default()
        };
        let barrier = Arc::new(Barrier::new(CALLERS));
        let mut jobs = JoinSet::new();
        for id in 1..=CALLERS as u64 {
            let (sender, templates, barrier) = (sender.clone(), templates.clone(), barrier.clone());
            let (endpoint, client) = (endpoint.clone(), client.clone());
            jobs.spawn(async move {
                barrier.wait().await;
                let template = templates
                    .get(
                        &sender,
                        &endpoint,
                        &crate::__method_name!("echo"),
                        &client,
                        deadline(),
                    )
                    .await
                    .unwrap()
                    .unwrap();
                sender
                    .send(
                        Op(Descriptor::Submit {
                            template,
                            request: Submission {
                                service_level: 0,
                                traffic_class: 0,
                                metadata: Default::default(),
                                memory: None,
                                id,
                                connect_by: id,
                                parent_deadline: None,
                                shared: None,
                            },
                        }),
                        Bytes::new(),
                        deadline(),
                    )
                    .await
                    .unwrap();
            });
        }
        while let Some(job) = jobs.join_next().await {
            job.unwrap();
        }
        let frames = controls(&mut reader);
        let [Control::Define { template, spec }, submissions @ ..] = frames.as_slice() else {
            panic!("first frame must define the template");
        };
        let cached = templates.slots[*template as usize].get().unwrap();
        assert!(MethodName::is_static(&cached.method));
        assert_eq!(spec.endpoint, endpoint);
        assert_eq!(spec.method.as_str(), "echo");
        assert_eq!(spec.timeout, client.timeout);
        assert_eq!(spec.max_retries, client.max_retries);
        assert_eq!(spec.use_msgpack, client.use_msgpack);
        assert_eq!(submissions.len(), CALLERS);
        for frame in submissions {
            assert!(
                matches!(frame, Op(Descriptor::Submit { template: index, .. }) if index == template)
            );
        }
    }

    #[tokio::test]
    async fn collisions_compare_every_template_parameter_without_replacing_the_owner() {
        let (sender, _stream, _peer, mut reader) = pair();
        let templates = Templates::default();
        let endpoint: Endpoint = "tcp+rdma://127.0.0.1:80".parse().unwrap();
        let other: Endpoint = "tcp+rdma://127.0.0.1:80,127.0.0.1:81".parse().unwrap();
        let client = Client::default();
        let original = templates
            .get(
                &sender,
                &endpoint,
                &crate::__method_name!("echo"),
                &client,
                deadline(),
            )
            .await
            .unwrap()
            .unwrap();
        let spec = templates.slots[original as usize].get().unwrap();
        // Force every lookup to collide regardless of the random hash seed.
        for slot in &templates.slots {
            slot.get_or_init(|| async { spec.clone() }).await;
        }
        let mut timeout = client.clone();
        timeout.timeout *= 2;
        let mut retries = client.clone();
        retries.max_retries += 1;
        let mut codec = client.clone();
        codec.use_msgpack = !codec.use_msgpack;
        for (peer, method, settings) in [
            (&other, "echo", &client),
            (&endpoint, "ping", &client),
            (&endpoint, "echo", &timeout),
            (&endpoint, "echo", &retries),
            (&endpoint, "echo", &codec),
        ] {
            assert_eq!(
                templates
                    .get(&sender, peer, &method.into(), settings, deadline())
                    .await
                    .unwrap(),
                None
            );
        }
        // The connect budget and QoS travel with each Submit.
        let settings = Client {
            connect_timeout: Duration::from_millis(10),
            rdma_qos: Some(crate::RdmaQos {
                service_level: 3,
                traffic_class: 104,
            }),
            ..client
        };
        assert_eq!(
            templates
                .get(
                    &sender,
                    &endpoint,
                    &crate::__method_name!("echo"),
                    &settings,
                    deadline(),
                )
                .await
                .unwrap(),
            Some(original)
        );
        assert!(
            matches!(controls(&mut reader).as_slice(), [Control::Define { template, .. }] if *template == original)
        );
    }

    #[tokio::test]
    async fn waiting_for_another_definition_uses_the_waiting_calls_deadline() {
        let (sender, _stream, _peer, mut reader) = pair();
        let templates = Templates::default();
        let client = Client::default();
        let endpoint: Endpoint = "tcp+rdma://127.0.0.1:23".parse().unwrap();
        let method: MethodName = "echo".into();
        let key = (
            &endpoint,
            &method,
            client.timeout,
            client.max_retries,
            client.use_msgpack,
        );
        let index = templates.hash.hash_one(key) as usize % TEMPLATES;
        {
            let mut defining =
                std::pin::pin!(templates.slots[index].get_or_init(std::future::pending));
            assert!(futures_util::poll!(defining.as_mut()).is_pending());
            let end = Instant::now() + Duration::from_millis(10);
            let waiting = templates.get(&sender, &endpoint, &method, &client, end);
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(1), waiting)
                    .await
                    .unwrap()
                    .unwrap_err()
                    .kind,
                crate::ErrorKind::Timeout
            );
            assert!(controls(&mut reader).is_empty());
        }
        assert_eq!(
            templates
                .get(&sender, &endpoint, &method, &client, deadline())
                .await
                .unwrap(),
            Some(index as u16)
        );
    }

    #[tokio::test]
    async fn oversized_routes_fall_back_without_occupying_a_slot() {
        let (sender, _stream, _peer, mut reader) = pair();
        let templates = Templates::default();
        let client = Client::default();
        let peer = |n: u16| {
            let addrs = (1..=n).map(|port| SocketAddr::from(([127, 0, 0, 1], port)));
            Endpoint::rdma(crate::Transport::TCP, addrs).unwrap()
        };
        let endpoint = peer(16);
        let method = MethodName::from("x".repeat(256));
        assert_eq!(
            templates
                .get(&sender, &peer(17), &method, &client, deadline())
                .await
                .unwrap(),
            None
        );
        assert_eq!(
            templates
                .get(
                    &sender,
                    &endpoint,
                    &"x".repeat(257).into(),
                    &client,
                    deadline()
                )
                .await
                .unwrap(),
            None
        );
        assert!(templates.slots.iter().all(|slot| !slot.initialized()));
        assert!(controls(&mut reader).is_empty());
        assert!(
            templates
                .get(&sender, &endpoint, &method, &client, deadline())
                .await
                .unwrap()
                .is_some()
        );
        assert!(matches!(
            controls(&mut reader).as_slice(),
            [Control::Define { .. }]
        ));
    }
}
