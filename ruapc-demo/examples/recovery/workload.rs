//! Each worker numbers attempts independently, including failed calls. The
//! server records entry before doing work, so a lost reply cannot hide replay.

use std::sync::{Arc, Mutex};

use ruapc::{Buffer, BufferReply, Client, Context, Error, ErrorKind, Result, Router};
use ruapc_demo::{crc32c_of, fill_pattern};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

const MAX_BYTES: usize = 4 << 20;
const MAX_CALLS: u64 = 1 << 28;

fn invalid(message: &str) -> Error {
    Error::new(ErrorKind::InvalidArgument, message.into())
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
struct Id {
    worker: u8,
    seq: u64,
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
struct Checksum {
    id: Id,
    crc: u32,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
struct Echo {
    id: Id,
    text: String,
    crc: u32,
}

impl Id {
    fn seed(self) -> u64 {
        u64::from(self.worker) << 32 | self.seq
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub(super) struct Ledger {
    entered: Vec<Vec<u64>>,
    duplicates: u64,
    invalid: u64,
}

impl Ledger {
    pub(super) fn entered(&self, worker: usize, seq: u64) -> bool {
        self.entered
            .get(worker)
            .and_then(|words| words.get((seq / 64) as usize))
            .is_some_and(|word| word & (1 << (seq % 64)) != 0)
    }

    /// Every successful attempt must have entered exactly once. Failed attempts
    /// may have entered once or never. Return how many reached the handler.
    pub(super) fn verify(&self, results: &[(u64, Vec<u64>)]) -> std::result::Result<u64, String> {
        if self.duplicates != 0 || self.invalid != 0 {
            return Err(format!(
                "{} duplicate entries, {} invalid requests",
                self.duplicates, self.invalid
            ));
        }
        if self.entered.len() > results.len() {
            return Err("handler ran for an unknown worker".into());
        }
        let mut ambiguous = 0;
        for (worker, (count, failures)) in results.iter().enumerate() {
            let words = self.entered.get(worker).map_or(&[][..], Vec::as_slice);
            if *count > MAX_CALLS
                || words.len() as u64 > count.div_ceil(64)
                || words
                    .get((count / 64) as usize)
                    .is_some_and(|word| word >> (count % 64) != 0)
            {
                return Err(format!("worker {worker} has an out-of-range execution"));
            }
            let mut successes: u64 = words.iter().map(|word| u64::from(word.count_ones())).sum();
            let mut previous = None;
            for &seq in failures {
                if seq >= *count || previous.is_some_and(|p| seq <= p) {
                    return Err(format!(
                        "worker {worker} has an invalid failed sequence {seq}"
                    ));
                }
                previous = Some(seq);
                if self.entered(worker, seq) {
                    successes -= 1;
                    ambiguous += 1;
                }
            }
            if successes != count - failures.len() as u64 {
                return Err(format!(
                    "worker {worker} has successes without handler entry"
                ));
            }
        }
        Ok(ambiguous)
    }
}

#[derive(Default)]
pub(super) struct Audit(Mutex<Ledger>);

impl Audit {
    pub(super) fn register(self: &Arc<Self>, router: &mut Router) {
        self.clone().ruapc_export(router);
    }

    pub(super) fn snapshot(&self) -> Ledger {
        self.0.lock().unwrap().clone()
    }

    fn enter(&self, Id { worker, seq }: Id) -> Result<()> {
        let mut ledger = self.0.lock().unwrap();
        if seq >= MAX_CALLS {
            ledger.invalid += 1;
            return Err(invalid("recovery sequence limit exceeded"));
        }
        let worker = usize::from(worker);
        let word = (seq / 64) as usize;
        let bit = 1 << (seq % 64);
        if worker >= ledger.entered.len() {
            ledger.entered.resize_with(worker + 1, Vec::new);
        }
        let words = &mut ledger.entered[worker];
        if word >= words.len() {
            words.resize(word + 1, 0);
        }
        if words[word] & bit != 0 {
            ledger.duplicates += 1;
            return Err(invalid("duplicate handler execution"));
        }
        words[word] |= bit;
        Ok(())
    }

    fn check(&self, valid: bool) -> Result<()> {
        if !valid {
            self.0.lock().unwrap().invalid += 1;
            return Err(invalid("invalid recovery request"));
        }
        Ok(())
    }
}

#[ruapc::service]
trait Recovery {
    async fn echo(&self, ctx: &Context, req: &Echo) -> Result<Echo>;
    async fn read(&self, ctx: &Context, req: &Checksum) -> Result<Id>;
    async fn write(&self, ctx: &Context, id: &Id) -> Result<BufferReply<Checksum>>;
}

fn allocate(ctx: &Context, bytes: usize) -> Result<Buffer> {
    let mut buf = ctx.state.buffer_pool.allocate(bytes)?;
    buf.set_len(bytes);
    Ok(buf)
}

impl Recovery for Audit {
    async fn echo(&self, _: &Context, req: &Echo) -> Result<Echo> {
        self.enter(req.id)?;
        self.check(req.text.len() <= MAX_BYTES && crc32c_of([req.text.as_bytes()]) == req.crc)?;
        Ok(req.clone())
    }

    async fn read(&self, ctx: &Context, req: &Checksum) -> Result<Id> {
        self.enter(req.id)?;
        self.check(ctx.remote_read_space()?.total_len() <= MAX_BYTES as u64)?;
        let buffers = ctx.remote_read_all().await?;
        self.check(crc32c_of(&buffers) == req.crc)?;
        Ok(req.id)
    }

    async fn write(&self, ctx: &Context, id: &Id) -> Result<BufferReply<Checksum>> {
        self.enter(*id)?;
        let len = usize::try_from(ctx.remote_write_len()?)?;
        self.check((1..=MAX_BYTES).contains(&len))?;
        let mut source = allocate(ctx, len)?;
        fill_pattern(&mut source, id.seed());
        let crc = crc32c_of([&source]);
        let sent = ctx.remote_write_all(&[source]).await?;
        Ok(sent.into_reply(Checksum { id: *id, crc }))
    }
}

pub(super) struct Worker {
    worker: u8,
    bytes: usize,
    buffer: Option<Buffer>,
}

impl Worker {
    pub(super) fn new(ctx: &Context, worker: usize, bytes: usize) -> Result<Self> {
        if !(1..=MAX_BYTES).contains(&bytes) {
            return Err(invalid("recovery payload must be 1 byte to 4 MiB"));
        }
        Ok(Self {
            worker: u8::try_from(worker)?,
            bytes: if worker.is_multiple_of(4) { 16 } else { bytes },
            buffer: (worker % 4 >= 2)
                .then(|| allocate(ctx, bytes))
                .transpose()?,
        })
    }

    pub(super) fn name(&self) -> &'static str {
        ["echo", "typed", "read", "write"][usize::from(self.worker) % 4]
    }

    pub(super) async fn call(&mut self, client: &Client, ctx: &Context, seq: u64) -> Result<()> {
        let id = Id {
            worker: self.worker,
            seq,
        };
        let valid = match &mut self.buffer {
            None => {
                // Vary the contents within each body so reordered blocks differ.
                let mut data = vec![0; self.bytes];
                fill_pattern(&mut data, id.seed());
                for byte in &mut data {
                    *byte = b' ' + (*byte & 63);
                }
                let crc = crc32c_of([&data]);
                let req = Echo {
                    id,
                    text: String::from_utf8(data).expect("ASCII pattern"),
                    crc,
                };
                client.echo(ctx, &req).await? == req
            }
            Some(buf) if self.worker % 4 == 2 => {
                fill_pattern(buf, id.seed());
                let req = Checksum {
                    id,
                    crc: crc32c_of([&*buf]),
                };
                client.with_read_buffer(buf).read(ctx, &req).await? == id
            }
            Some(buf) => {
                let address = buf.as_ptr().addr();
                let result = client.with_write_buffer_mut(buf).write(ctx, &id).await;
                // A returned call must restore even a failed lent destination.
                // Inspect payload bytes only after a successful transfer.
                if buf.as_ptr().addr() != address || buf.len() != self.bytes {
                    return Err(invalid("lent destination was not restored"));
                }
                *result?.response()
                    == Checksum {
                        id,
                        crc: crc32c_of([buf]),
                    }
            }
        };
        if !valid {
            return Err(invalid("recovery response identity or payload mismatch"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn all_workloads_round_trip_and_reconcile_without_rdma() {
        let config = ruapc::SocketPoolConfig::stream_only();
        let audit = Arc::<Audit>::default();
        let mut router = Router::default();
        audit.register(&mut router);
        let server = ruapc::Server::create(router, &config).unwrap();
        let addr = server.listen("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let ctx = Context::create(&config)
            .unwrap()
            .with_endpoint(ruapc::Endpoint::tcp([addr]).unwrap());
        for index in 0..4 {
            let mut worker = Worker::new(&ctx, index, 4097).unwrap();
            for seq in 0..2 {
                worker.call(&Client::default(), &ctx, seq).await.unwrap();
            }
        }
        drop(ctx);
        server.stop();
        server.join().await;
        let wire = serde_json::to_vec(&audit.snapshot()).unwrap();
        let ledger: Ledger = serde_json::from_slice(&wire).unwrap();
        assert_eq!(ledger.verify(&vec![(2, vec![]); 4]), Ok(0));
    }

    #[test]
    fn lost_replies_and_out_of_order_entries_across_words() {
        let audit = Audit::default();
        for seq in (0..65).rev().filter(|&seq| seq != 3) {
            audit.enter(Id { worker: 1, seq }).unwrap();
        }
        let ledger = audit.snapshot();
        let results = [(1, vec![0]), (65, vec![3, 64])];
        assert_eq!(ledger.verify(&results), Ok(1));
        assert!(ledger.verify(&[(1, vec![]), (65, vec![3, 64])]).is_err());
        assert!(audit.enter(Id { worker: 1, seq: 64 }).is_err());
        assert!(audit.snapshot().verify(&results).is_err());
    }

    #[test]
    fn unexpected_entry_or_corruption_fails_even_with_lost_replies() {
        let audit = Audit::default();
        audit.enter(Id { worker: 0, seq: 3 }).unwrap();
        let ledger = audit.snapshot();
        assert!(ledger.verify(&[]).is_err());
        assert!(ledger.verify(&[(3, vec![0, 1, 2])]).is_err());
        assert!(audit.check(false).is_err());
        assert!(audit.snapshot().verify(&[(4, vec![0, 1, 2, 3])]).is_err());
    }
}
