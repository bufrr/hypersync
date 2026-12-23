use crate::priority::gwlog;
use crate::protocol::{
    block_round, is_plausible_mainnet_round, read_live_frame_with_timeout, response_is_peer_full,
    round_lag_from_tip, RoundForwardGate, ACTIVE_ROUND_MAX_LAG, MAX_LIVE_FRAME,
};
use crate::util::lock;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::OwnedReadHalf;
use tokio::net::TcpStream;
use tokio::sync::{mpsc, OwnedSemaphorePermit, Semaphore};
use tokio::time::timeout;

#[allow(unused_imports)]
use super::*;

// Bidirectionally relay a node connection and its chosen upstream until either side closes.
// Returns (bytes upstream->node, bytes node->upstream). Writes to the node are bounded by
// NODE_WRITE_TIMEOUT and either direction ending ends the relay: a node that stops reading (hung,
// SIGSTOPped, half-open) would otherwise park the task — and the upstream connection, pin and
// priority session it holds — until TCP gives up, ~15 min later. The relay also ends once the
// upstream's IP is blacklisted (hot reload), so the node reconnects to an allowed peer.
pub(crate) async fn splice(down: TcpStream, upc: TcpStream) -> (u64, u64) {
    let r = splice_with_idle(down, upc, None).await;
    (r.to_node, r.to_peer)
}

// What a relay carried, and which side ended it.
pub(crate) struct Relayed {
    pub(crate) to_node: u64,
    pub(crate) to_peer: u64,
    // the upstream ended it (closed, failed, went silent, was blacklisted) — not the node leaving
    // or no longer reading
    pub(crate) upstream_ended: bool,
    // a bootstrap relay cut because its state server sent below BOOTSTRAP_MIN_RATE
    pub(crate) too_slow: bool,
}

// A state server can serve the abci_state fast and then trickle the EVM KVs: 2026-11-15, one
// sent them at 0.26 MB/s for 10+ minutes (~2 h to finish) and never went silent, so the idle cut
// never fired; the next peer served 24 MB/s. A bootstrap relay whose upstream delivers less than
// BOOTSTRAP_MIN_RATE over BOOTSTRAP_RATE_WINDOW of time spent waiting on the upstream is cut, so
// the node reconnects and the gateway picks another state server.
//
// Only time spent reading the upstream counts: a node that stops reading while it loads the
// abci_state (57-145 s) blocks the relay in its write to the node, and the upstream's bytes are
// waiting in the socket when it resumes, so a pausing node never makes its upstream look slow.
// Past MIN_COMPLETE_BOOTSTRAP_BYTES the floor drops to BOOTSTRAP_TAIL_MIN_RATE: that size is only
// ~90% of a bootstrap, so the rest of the EVM KVs may still be coming, or the bootstrap is done and
// the connection carries the live stream (~1.3-1.9 MB/s on 2026-11-15). The lower floor still cuts
// a server trickling the last of the EVM KVs (the one above sent 0.26 MB/s), and cutting a slow
// live tail only sends the node to a vetted live session.
pub(crate) const BOOTSTRAP_MIN_RATE: u64 = 1_000_000;
pub(crate) const BOOTSTRAP_TAIL_MIN_RATE: u64 = 400_000;
// Past this the connection is certainly the live stream: 1.2x the whole bootstrap, the margin the
// old 7 GB had over the 5.8 GB bootstrap of 2026-11-15. Pacing stops, so hours of live blocks are
// never held to a bootstrap floor.
pub(crate) const BOOTSTRAP_PACE_UNTIL: u64 =
    (crate::protocol::MAINNET_BOOTSTRAP_BYTES / 5 * 6) as u64;
#[cfg(not(test))]
pub(crate) const BOOTSTRAP_RATE_WINDOW: Duration = Duration::from_secs(120);
#[cfg(test)]
pub(crate) const BOOTSTRAP_RATE_WINDOW: Duration = Duration::from_millis(400);

pub(crate) struct BootstrapPace {
    total: u64,
    waited: Duration,
    bytes: u64,
}

impl BootstrapPace {
    // `already`: bytes of the bootstrap delivered before this relay (the selection prefetch)
    pub(crate) fn new(already: u64) -> Self {
        Self {
            total: already,
            waited: Duration::ZERO,
            bytes: 0,
        }
    }

    // One upstream read of `n` bytes that took `waited`; false = the upstream is too slow, cut it.
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    pub(crate) fn on_read(&mut self, n: usize, waited: Duration) -> bool {
        self.total += n as u64;
        if self.total >= BOOTSTRAP_PACE_UNTIL {
            return true;
        }
        self.waited += waited;
        self.bytes += n as u64;
        if self.waited < BOOTSTRAP_RATE_WINDOW {
            return true;
        }
        let ok = self.bytes as f64 >= self.floor() as f64 * self.waited.as_secs_f64();
        self.waited = Duration::ZERO;
        self.bytes = 0;
        ok
    }

    pub(crate) fn total(&self) -> u64 {
        self.total
    }

    // bytes/s the upstream must deliver at this point of the bootstrap
    pub(crate) fn floor(&self) -> u64 {
        if self.total >= crate::protocol::MIN_COMPLETE_BOOTSTRAP_BYTES as u64 {
            BOOTSTRAP_TAIL_MIN_RATE
        } else {
            BOOTSTRAP_MIN_RATE
        }
    }
}

// splice, also ending once the upstream has sent nothing for `upstream_idle` — for 4001 relays,
// whose bootstrap transfer and live blocks flow continuously, so silence means a stalled peer
// (side ports carry sporadic gossip and get no such limit).
pub(crate) async fn splice_with_idle(
    down: TcpStream,
    upc: TcpStream,
    upstream_idle: Option<Duration>,
) -> Relayed {
    relay(down, upc, upstream_idle, None).await
}

// splice_with_idle for a bootstrap connection whose writes to the node began at `since`: its
// writes may stall for BOOTSTRAP_NODE_WRITE_TIMEOUT during its first BOOTSTRAP_SLOW_WINDOW, and
// with a `pace` an upstream below its floor is cut (see both). No pace = the last-resort relay
// that keeps a slow server (only the idle cut applies).
pub(crate) async fn splice_bootstrap(
    down: TcpStream,
    upc: TcpStream,
    upstream_idle: Option<Duration>,
    since: Instant,
    pace: Option<BootstrapPace>,
) -> Relayed {
    relay(down, upc, upstream_idle, Some((since, pace))).await
}

async fn relay(
    down: TcpStream,
    upc: TcpStream,
    upstream_idle: Option<Duration>,
    bootstrap: Option<(Instant, Option<BootstrapPace>)>,
) -> Relayed {
    let (bootstrap_since, mut pace) = match bootstrap {
        Some((since, pace)) => (Some(since), pace),
        None => (None, None),
    };
    let too_slow = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let up_ip = upc
        .peer_addr()
        .map(|a| a.ip().to_string())
        .unwrap_or_default();
    let (mut dr, mut dw) = down.into_split();
    let (mut ur, mut uw) = upc.into_split();
    let to_node = Arc::new(AtomicU64::new(0));
    // aborted on drop: a caller that cancels this future (e.g. a proxy failover) must not leave
    // the upstream->node copy running and writing the old peer's bytes into the node
    let mut h = AbortOnDrop({
        let to_node = to_node.clone();
        let too_slow = too_slow.clone();
        let peer_ip = up_ip.clone();
        tokio::spawn(async move {
            let mut buf = vec![0u8; 256 * 1024];
            // true when the upstream side ended the copy, false when the node stopped taking it
            loop {
                let read_started = Instant::now();
                let read = ur.read(&mut buf);
                let n = match upstream_idle {
                    Some(idle) => match timeout(idle, read).await {
                        Ok(r) => r,
                        Err(_) => break true,
                    },
                    None => read.await,
                };
                let n = match n {
                    Ok(0) | Err(_) => break true,
                    Ok(n) => n,
                };
                if let Some(pace) = pace.as_mut() {
                    if !pace.on_read(n, read_started.elapsed()) {
                        gwlog!(
                            "[gw] bootstrap via {} below {} KB/s after {} MB; cutting it",
                            peer_ip,
                            pace.floor() / 1_000,
                            pace.total() / 1_000_000
                        );
                        too_slow.store(true, Ordering::Release);
                        break true;
                    }
                }
                let write_timeout = bootstrap_since.map_or(NODE_WRITE_TIMEOUT, |since| {
                    bootstrap_write_timeout(since, Instant::now())
                });
                match timeout(write_timeout, dw.write_all(&buf[..n])).await {
                    Ok(Ok(())) => {}
                    _ => break false,
                }
                to_node.fetch_add(n as u64, Ordering::Relaxed);
            }
        })
    });
    let (to_peer, upstream_ended) = tokio::select! {
        r = copy_node_to_upstream(&mut dr, &mut uw, RELAY_UPSTREAM_WRITE_TIMEOUT) => r,
        r = &mut h.0 => (0, r.unwrap_or(false)),
        _ = crate::blacklist::wait_blacklisted(&up_ip) => (0, true),
    };
    drop(h);
    Relayed {
        to_node: to_node.load(Ordering::Relaxed),
        to_peer,
        upstream_ended,
        too_slow: too_slow.load(Ordering::Acquire),
    }
}

// How long a write to an upstream may stall before the session treats the upstream as gone: it
// has stopped draining its socket while the node still has requests and acks for it. The push
// session and the proxy act on it fast; the plain relays (side ports, bootstrap) exist to attribute
// a dead upstream and never hang, so they allow brief backpressure.
pub(crate) const UPSTREAM_WRITE_TIMEOUT: Duration = Duration::from_secs(5);
pub(crate) const RELAY_UPSTREAM_WRITE_TIMEOUT: Duration = Duration::from_secs(30);

// The node -> upstream half of a relay: (bytes copied, whether the upstream ended it). The node
// closing or failing a read ends it as the node's doing; a failed or stalled write to the upstream
// as the upstream's — tokio::io::copy can't tell the two apart, and has no write bound.
pub(crate) async fn copy_node_to_upstream(
    dr: &mut OwnedReadHalf,
    uw: &mut tokio::net::tcp::OwnedWriteHalf,
    write_timeout: Duration,
) -> (u64, bool) {
    let mut buf = vec![0u8; 65536];
    let mut copied = 0u64;
    loop {
        let n = match dr.read(&mut buf).await {
            Ok(0) | Err(_) => return (copied, false),
            Ok(n) => n,
        };
        match timeout(write_timeout, uw.write_all(&buf[..n])).await {
            Ok(Ok(())) => copied += n as u64,
            _ => return (copied, true),
        }
    }
}

// A spawned task that is aborted when its owner is dropped (a plain JoinHandle detaches).
pub(crate) struct AbortOnDrop<T>(pub(crate) tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

// Block-push serving (push mode, heavy channel): the active peer connection is transparent for the
// node's outbound and the active peer's control / abci_state / RPC frames. Only the active peer
// feeds the node: merging blocks from other peers by round alone cannot prove proposer/fork
// correctness, and a wrong block can poison the node even when the active peer is healthy.
pub(super) const PUSH_MERGE_QUEUE_FRAMES: usize = 256;

// Generous: the node normally drains 4001 continuously; only a stuck/half-open node hits this.
pub(crate) const NODE_WRITE_TIMEOUT: Duration = Duration::from_secs(30);

// A node that has received the abci_state stops reading while it loads it, before it reads the
// EVM KVs that follow (2026-11-09, a fresh node on a 16-core Linode: 57 s for a 1.37 GB state).
// Its socket fills and the relay's writes stall all that time; cut at NODE_WRITE_TIMEOUT, the
// node saw "Evm Kvs read error: early eof" and started its bootstrap over. So writes on a
// bootstrap connection may stall BOOTSTRAP_NODE_WRITE_TIMEOUT during its first
// BOOTSTRAP_SLOW_WINDOW (a whole bootstrap takes a few minutes); after that a hung node is
// dropped at NODE_WRITE_TIMEOUT, as on every other connection. 300 s: a wipe-and-restart on the
// same Linode measured 145 s in the EVM KVs phase, leaving 180 s only 35 s of headroom.
pub(crate) const BOOTSTRAP_NODE_WRITE_TIMEOUT: Duration = Duration::from_secs(300);
pub(crate) const BOOTSTRAP_SLOW_WINDOW: Duration = Duration::from_secs(15 * 60);

// The bound on one node write of a bootstrap connection opened at `since`.
pub(crate) fn bootstrap_write_timeout(since: Instant, now: Instant) -> Duration {
    if now.saturating_duration_since(since) < BOOTSTRAP_SLOW_WINDOW {
        BOOTSTRAP_NODE_WRITE_TIMEOUT
    } else {
        NODE_WRITE_TIMEOUT
    }
}

// An upstream greeting reply is a few bytes sent right away; hl-node itself gives up ~5s after
// greeting, so a longer wait only serves a dead connection.
pub(super) const PUSH_GREETING_WAIT: Duration = Duration::from_secs(4);

// Guards on the ACTIVE stream's own block rounds, independent of the network tip (which can be
// unknown, = 0):
// - a block more than MAX_ACTIVE_ROUND_JUMP above the stream's previous block is a decode artifact
//   or a hostile peer. Forwarding it would set the forward gate's last_forwarded past every real
//   round, after which all real blocks are dropped as duplicates while the session stays up.
//   20k rounds is ~23 min, well above any legitimate gap within one stream.
// - a stream that keeps sending frames (control / mempool / no-round data) but no higher block
//   round for ACTIVE_BLOCK_STALL is stalled: the per-read IDLE timeout never fires on it, and
//   hl-node's own read deadline doesn't either, so without this the node would never reconnect.
pub(crate) const MAX_ACTIVE_ROUND_JUMP: u32 = 20_000;

pub(crate) const ACTIVE_BLOCK_STALL: Duration = Duration::from_secs(30);

// Frames queued toward one node are bounded in BYTES, not count: a peer sending maximum-size
// frames would otherwise park PUSH_MERGE_QUEUE_FRAMES x MAX_LIVE_FRAME in memory per session. Each
// queued frame holds permits for its size until the writer has sent it to the node.
pub(crate) const NODE_QUEUE_BYTES: usize = 64 << 20;

pub(crate) type QueuedFrame = (Vec<u8>, OwnedSemaphorePermit);

pub(crate) fn node_queue_budget() -> Arc<Semaphore> {
    Arc::new(Semaphore::new(NODE_QUEUE_BYTES))
}

// Wait for budget for `frame`, then queue it. Err = the session's writer is gone.
#[cfg_attr(feature = "hotpath", hotpath::measure)]
pub(crate) async fn queue_frame(
    tx: &mpsc::Sender<QueuedFrame>,
    budget: &Arc<Semaphore>,
    frame: Vec<u8>,
) -> Result<(), ()> {
    let n = frame.len().clamp(1, NODE_QUEUE_BYTES) as u32;
    let permit = budget.clone().acquire_many_owned(n).await.map_err(|_| ())?;
    tx.send((frame, permit)).await.map_err(|_| ())
}

// The node-bound queue of one push session: frames plus their byte budget, sent like an mpsc
// Sender (send(frame) waits for budget, then for a queue slot).
#[derive(Clone)]
pub(crate) struct NodeQueue {
    tx: mpsc::Sender<QueuedFrame>,
    budget: Arc<Semaphore>,
}

impl NodeQueue {
    pub(crate) fn new(frames: usize) -> (Self, mpsc::Receiver<QueuedFrame>) {
        let (tx, rx) = mpsc::channel(frames);
        (
            NodeQueue {
                tx,
                budget: node_queue_budget(),
            },
            rx,
        )
    }

    pub(crate) async fn send(&self, frame: Vec<u8>) -> Result<(), ()> {
        queue_frame(&self.tx, &self.budget, frame).await
    }

    // frames waiting for the node to take them
    pub(crate) fn backlog(&self) -> usize {
        self.tx.max_capacity() - self.tx.capacity()
    }

    // The node isn't draining its queue (by frames or bytes): it, not the upstream, is then what
    // holds the active stream back.
    pub(crate) fn backed_up(&self) -> bool {
        self.backlog() > NODE_BACKLOG_EXEMPT_FRAMES
            || NODE_QUEUE_BYTES - self.budget.available_permits() > NODE_BACKLOG_EXEMPT_BYTES
    }
}

// A stream's own highest round over the last FRESHEST_STALE, so a reference round can be compared
// with what this stream had at the moment that reference was taken. A polled reference (4002
// height, every 2 s) steps forward in ~30-round jumps while a stream advances smoothly: compared
// with the stream's round NOW, a stream at a constant lag would look 0-30 rounds less behind just
// before a poll and the full lag just after, and that sawtooth both fakes a "widening" lag (the
// stalled-behind cut) and resets the 100-round guard's timer between polls.
#[derive(Default)]
pub(crate) struct OwnRounds(std::collections::VecDeque<(Instant, u32)>);

impl OwnRounds {
    pub(crate) fn record(&mut self, now: Instant, round: u32) {
        if self.0.back().is_none_or(|(_, r)| round > *r) {
            self.0.push_back((now, round));
        }
        // keep one sample older than the window: the round as of any counted reference
        while self.0.len() > 1
            && self
                .0
                .get(1)
                .is_some_and(|(t, _)| now.saturating_duration_since(*t) > FRESHEST_STALE)
        {
            self.0.pop_front();
        }
    }

    // The highest round recorded at or before `t`; before every sample, the oldest one (which can
    // only understate a lag, never invent one). 0 with no sample.
    pub(crate) fn at(&self, t: Instant) -> u32 {
        self.0
            .iter()
            .rev()
            .find(|(at, _)| *at <= t)
            .or(self.0.front())
            .map_or(0, |(_, r)| *r)
    }

    // How far this stream trailed `freshest` at the moment its reference round was taken.
    pub(crate) fn behind(&self, freshest: Option<(u32, Instant)>) -> Option<(u32, u32)> {
        freshest.map(|(f, at)| {
            let own = self.at(at);
            (own, f.saturating_sub(own))
        })
    }
}

pub(crate) struct BlockProgress {
    pub(crate) last_round: u32,
    at: Instant,
    // since when this stream has trailed the gateway's freshest round (see lagging)
    lag_since: Option<Instant>,
    own: OwnRounds,
}

impl BlockProgress {
    pub(crate) fn new(last_round: u32, now: Instant) -> Self {
        let mut own = OwnRounds::default();
        if last_round != 0 {
            own.record(now, last_round);
        }
        BlockProgress {
            last_round,
            at: now,
            lag_since: None,
            own,
        }
    }

    // Record a decoded, plausible block round from the active stream.
    pub(crate) fn on_round(&mut self, rnd: u32, now: Instant) -> Result<(), String> {
        if self.last_round != 0 && rnd > self.last_round.saturating_add(MAX_ACTIVE_ROUND_JUMP) {
            return Err(format!(
                "active block round jump round={rnd} prev={} max_jump={MAX_ACTIVE_ROUND_JUMP}",
                self.last_round
            ));
        }
        if rnd > self.last_round {
            self.last_round = rnd;
            self.at = now;
            self.own.record(now, rnd);
        }
        Ok(())
    }

    // Rounds this stream has trailed `freshest` by, once it has stayed more than its lag_rounds
    // behind for its whole grace period; a stream that catches up (or a reference that went
    // stale) clears the timer. While the node isn't draining its queue (`node_backed_up`), the
    // node is what holds the stream back, so that time doesn't count against the upstream either.
    //
    // Judged against this stream's round as of the reference (see OwnRounds), and the grace runs
    // in reference time: only newer reference rounds can confirm the lag, so a reference that
    // stopped rising (its peers silent, or a network pause) never cuts a stream that has since
    // caught up with it.
    pub(crate) fn lagging(
        &mut self,
        freshest: &FreshestRound,
        own_peer: &str,
        node_backed_up: bool,
    ) -> Option<u32> {
        let reference = freshest.get_at(own_peer);
        let behind = self.own.behind(reference).map_or(0, |(_, b)| b);
        let Some((_, at)) = reference
            .filter(|_| self.last_round != 0 && !node_backed_up && behind > freshest.lag_rounds)
        else {
            self.lag_since = None;
            return None;
        };
        let since = *self.lag_since.get_or_insert(at);
        (at.saturating_duration_since(since) >= freshest.grace).then_some(behind)
    }

    // The node isn't draining its queue, so the stream can't be read: that time doesn't count
    // toward a stall either.
    pub(crate) fn hold(&mut self, now: Instant) {
        self.at = now;
    }

    // Armed only once a block round has been seen, so a wire-format change that breaks
    // block_round (reported by no_block_rounds_alarm) doesn't tear every session down.
    pub(crate) fn stalled(&self, now: Instant) -> bool {
        self.last_round != 0 && now.duration_since(self.at) > ACTIVE_BLOCK_STALL
    }
}

// One stalled-behind check of a stream whose own round is `own_now`: judged against the stream's
// round as of the freshest reference (OwnRounds), with the grace in reference time (see
// BlockProgress::lagging), so neither a polled reference's steps nor a frozen reference can cut it.
pub(super) fn check_stalled_behind(
    stalled: &mut StalledBehind,
    own_rounds: &mut OwnRounds,
    own_now: u32,
    freshest: &FreshestRound,
    own_peer: &str,
    node_backed_up: bool,
    now: Instant,
) -> Option<u32> {
    own_rounds.record(now, own_now);
    let reference = freshest.get_at(own_peer);
    match (own_rounds.behind(reference), reference) {
        (Some((own_then, behind)), Some((_, at))) => stalled.check(
            own_then,
            Some(own_then.saturating_add(behind)),
            node_backed_up,
            at,
        ),
        _ => stalled.check(own_now, None, node_backed_up, now),
    }
}

// The active stream stopped, or nearly, while the gateway's other streams advance (see
// STALL_LAG_ROUNDS). Judged on a timer from the stream's own highest round, since a silent stream
// gives BlockProgress no block to judge it on.
pub(super) struct StalledBehind {
    rounds: u32,
    grace: Duration,
    widen: u32,
    // when the stream got `rounds` behind, and how far behind it was then
    since: Option<(Instant, u32)>,
}

impl StalledBehind {
    pub(super) fn new(rounds: u32, grace: Duration, widen: u32) -> Self {
        StalledBehind {
            rounds,
            grace,
            widen,
            since: None,
        }
    }

    // Rounds the stream trails `freshest` by, once it has stayed `rounds` behind for the grace and
    // fallen another `widen` behind meanwhile. No round of its own yet, no freshest round, or a
    // node not draining its queue (the node then holds the stream back) clears the timer.
    pub(super) fn check(
        &mut self,
        own_round: u32,
        freshest: Option<u32>,
        node_backed_up: bool,
        now: Instant,
    ) -> Option<u32> {
        let behind = freshest.map_or(0, |f| f.saturating_sub(own_round));
        if own_round == 0 || node_backed_up || behind < self.rounds {
            self.since = None;
            return None;
        }
        let (at, start) = *self.since.get_or_insert((now, behind));
        (now.saturating_duration_since(at) >= self.grace
            && behind >= start.saturating_add(self.widen))
        .then_some(behind)
    }
}

// The freshest block round this gateway's upstream streams have reached: a reference far fresher
// than peerd's probe tip (minutes old). Every live push session, the shared live stream and the pace references
// feed it, each with rounds that passed its own plausibility and jump gates. It is the highest
// round streams from at least TWO different peers have reached, so no single peer — faulty or
// hostile, sending rounds far ahead, even over several streams — can move it: the worst one bad
// peer can do is go unnoticed, never make every honest session look like it lags. Nor can rounds
// far past peerd's network tip count. A session whose upstream stays lag_rounds behind it for
// grace is on a lagging peer.
pub(crate) struct FreshestRound {
    // per feeding stream: its upstream peer, its highest round and when that last rose
    streams: Mutex<HashMap<u64, (String, u32, Instant)>>,
    next_id: AtomicU64,
    // peerd's network tip (0 = unknown): a round more than FRESHEST_TIP_SLACK past it, or any
    // while it is unknown, isn't taken (the guard goes quiet rather than trust streams alone)
    net_tip: Arc<AtomicU32>,
    pub(crate) lag_rounds: u32,
    pub(crate) grace: Duration,
    // a stream whose round hasn't risen for this long no longer counts (it stopped or stalled)
    stale: Duration,
}

// ~7s at mainnet's ~14.8 rounds/s, sustained for 5s: healthy streams sit within a few rounds of
// the freshest one (soak: 0-5, with rare brief dips up to ~90 that this clears), so a slow peer
// goes in ~12s instead of the minutes it was left feeding a node before this guard existed
pub(crate) const PEER_LAG_ROUNDS: u32 = 100;
pub(crate) const PEER_LAG_GRACE: Duration = Duration::from_secs(5);
pub(crate) const FRESHEST_STALE: Duration = Duration::from_secs(30);
// The faster cut for an active stream that stops (or nearly stops) while the others advance: it
// trails the freshest round by STALL_LAG_ROUNDS (~3 s) and, over the STALL_LAG_GRACE that follows,
// falls a further STALL_LAG_WIDEN behind. The 10 s idle timeout and the 100-round/5 s guard above
// took 12-16 s for these (soak 10-30: a stand-in went silent, another trickled 210 rounds behind);
// this takes ~6 s. On recorded streams of 8 healthy peers (5.2 peer-hours) it fired only on two
// real stalls (304 and 548 rounds behind); no healthy stream ever trailed by more than 26 rounds.
// A stream that sits behind at full pace isn't widening, so it stays the 100-round guard's.
pub(super) const STALL_LAG_ROUNDS: u32 = 45;
pub(super) const STALL_LAG_GRACE: Duration = Duration::from_secs(3);
pub(super) const STALL_LAG_WIDEN: u32 = 30;
// how often serve_push checks for it: the stream's own reads can't, a silent one has none
pub(super) const STALL_CHECK_EVERY: Duration = Duration::from_millis(250);
// Frames queued for a node that is not draining them (~2s of blocks): the node, not its upstream,
// is then what holds the stream back, so the lag guard doesn't blame the peer.
const NODE_BACKLOG_EXEMPT_FRAMES: usize = 32;
// ... or this many bytes (frames near MAX_LIVE_FRAME exhaust the byte budget long before 32 frames)
const NODE_BACKLOG_EXEMPT_BYTES: usize = 8 << 20;
// peerd's tip trails the real one by its probe cycle (minutes, a few thousand rounds); this much
// room above it is ~20 min of rounds, far tighter than the plausibility ceiling
const FRESHEST_TIP_SLACK: u32 = MAX_ACTIVE_ROUND_JUMP;

impl FreshestRound {
    pub(crate) fn new(
        lag_rounds: u32,
        grace: Duration,
        stale: Duration,
        net_tip: Arc<AtomicU32>,
    ) -> Self {
        Self {
            streams: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(0),
            net_tip,
            lag_rounds,
            grace,
            stale,
        }
    }

    // A new stream's handle, for a stream from `peer`; its entry goes when the handle is dropped
    // (the stream ended).
    pub(crate) fn feed(self: &Arc<Self>, peer: &str) -> FreshestFeed {
        FreshestFeed {
            freshest: self.clone(),
            id: self.next_id.fetch_add(1, Ordering::Relaxed),
            peer: peer.to_string(),
            own: Arc::new(AtomicU32::new(0)),
        }
    }

    fn offer(&self, id: u64, peer: &str, round: u32, now: Instant) {
        let tip = self.net_tip.load(Ordering::Acquire);
        if tip == 0 || round > tip.saturating_add(FRESHEST_TIP_SLACK) {
            return;
        }
        let mut streams = lock(&self.streams);
        streams.retain(|_, (_, _, at)| now.saturating_duration_since(*at) <= self.stale);
        let e = streams
            .entry(id)
            .or_insert_with(|| (peer.to_string(), round, now));
        if round > e.1 {
            (e.1, e.2) = (round, now);
        }
    }

    #[cfg(test)]
    pub(crate) fn peers_for_test(&self) -> Vec<String> {
        let mut v: Vec<String> = lock(&self.streams).values().map(|e| e.0.clone()).collect();
        v.sort();
        v.dedup();
        v
    }

    // The lowest first round a newly selected peer may start at: the freshest round less the lag
    // the guard allows (0 = none known). A fresh 4001 stream starts at its peer's own tip, so one
    // starting below this would be cut by the guard a few seconds into the session, costing the
    // node a reconnect for nothing. Counted only from entries young enough to still count once the
    // guard's grace has run, so it never holds a peer to a round the guard would have dropped.
    pub(crate) fn select_floor(&self) -> u32 {
        self.get_within(self.stale.saturating_sub(self.grace))
            .map_or(0, |f| f.saturating_sub(self.lag_rounds))
    }

    // The highest round streams from at least two different peers have reached; None with fewer.
    // Judged against the tip as it is now: entries taken under an earlier, higher tip, or any while
    // the tip is unknown, don't count.
    pub(crate) fn get(&self) -> Option<u32> {
        self.get_within(self.stale)
    }

    // The reference a stream from `own_peer` is judged against: the highest round two OTHER
    // peers have reached, with when it was taken (when its entry rose to it), so the stream is
    // judged against its own round as of then (OwnRounds). Its own entries never count: with one
    // other peer left, its own feed would be the second "peer" and a stream lagging at a steady
    // pace would be its own reference and never be cut. With fewer than two other peers: None
    // (the guards pause; the pace references log a WARN when they can't keep two).
    pub(crate) fn get_at(&self, own_peer: &str) -> Option<(u32, Instant)> {
        self.get_within_at(self.stale, Some(own_peer))
    }

    // get(), counting only entries whose round rose within `max_age`
    fn get_within(&self, max_age: Duration) -> Option<u32> {
        self.get_within_at(max_age, None).map(|(r, _)| r)
    }

    fn get_within_at(&self, max_age: Duration, exclude: Option<&str>) -> Option<(u32, Instant)> {
        let tip = self.net_tip.load(Ordering::Acquire);
        if tip == 0 {
            return None;
        }
        let ceiling = tip.saturating_add(FRESHEST_TIP_SLACK);
        let now = Instant::now();
        let mut per_peer: HashMap<&str, (u32, Instant)> = HashMap::new();
        let streams = lock(&self.streams);
        for (peer, round, at) in streams.values() {
            if exclude == Some(peer.as_str()) {
                continue;
            }
            if now.saturating_duration_since(*at) <= max_age && *round <= ceiling {
                let best = per_peer.entry(peer.as_str()).or_insert((*round, *at));
                if (*round, *at) > *best {
                    *best = (*round, *at);
                }
            }
        }
        let mut rounds: Vec<(u32, Instant)> = per_peer.into_values().collect();
        rounds.sort_unstable_by(|a, b| b.cmp(a));
        rounds.get(1).copied()
    }
}

// One stream's entry in the gateway's FreshestRound.
pub(crate) struct FreshestFeed {
    freshest: Arc<FreshestRound>,
    id: u64,
    peer: String,
    // the stream's own highest round offered, whatever FreshestRound took of it
    own: Arc<AtomicU32>,
}

impl FreshestFeed {
    // A round that passed the stream's own gates.
    pub(crate) fn offer(&self, round: u32) {
        self.offer_at(round, Instant::now());
    }

    // a round the peer had at `at` (a polled height: halfway through the query's round trip)
    pub(crate) fn offer_at(&self, round: u32, at: Instant) {
        self.own.fetch_max(round, Ordering::AcqRel);
        self.freshest.offer(self.id, &self.peer, round, at);
    }

    // The stream's own highest round, readable after the feed moved into its reader.
    pub(super) fn own_round(&self) -> Arc<AtomicU32> {
        self.own.clone()
    }

    pub(crate) fn peer(&self) -> &str {
        &self.peer
    }

    pub(crate) fn freshest(&self) -> &FreshestRound {
        &self.freshest
    }
}

impl Drop for FreshestFeed {
    fn drop(&mut self) {
        lock(&self.freshest.streams).remove(&self.id);
    }
}

pub(crate) struct PushConfig {
    pub(crate) hosts: Arc<Vec<String>>,
    pub(crate) active_idx: usize,
    pub(crate) prefetched_greeting: Option<Vec<u8>>,
    pub(crate) prefetched_frames: Vec<Vec<u8>>,
    pub(crate) initial_last_forwarded: u32,
    pub(crate) live_floor: Arc<AtomicU32>,
    // best-known network round tip (0 = unknown); makes the round-plausibility ceiling
    // tip-relative instead of a fixed constant
    pub(crate) net_round_tip: Arc<AtomicU32>,
    // proxy only: (failover generation, value at session start). When the proxy fails over, the
    // session ends so the node reconnects to the new active with 4001 and 4002 on the same peer.
    pub(crate) superseded: Option<(Arc<AtomicU64>, u64)>,
    // the caller's own reason to end the session (e.g. returning to a priority peer): resolves
    // with the exit reason; polled with the session's other ends so it shuts down cleanly
    pub(crate) end_when: Option<Pin<Box<dyn Future<Output = String> + Send>>>,
    // the gateway's freshest round (None: no lag-vs-other-streams guard, e.g. the proxy)
    pub(crate) freshest: Option<Arc<FreshestRound>>,
}

// Resolves once the proxy's failover generation moves past the session's; never without one.
pub(super) async fn wait_superseded(superseded: Option<(Arc<AtomicU64>, u64)>) {
    let Some((generation, at_start)) = superseded else {
        return std::future::pending().await;
    };
    while generation.load(Ordering::Relaxed) == at_start {
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

// serve_push exit reasons that are the NODE's doing (it left, or stopped reading) or a proxy
// failover; anything else is the active upstream's fault and should rotate it out.
// The exit reason of a session ended to move its node back to a priority peer (the pool peer it
// leaves did nothing wrong).
pub(crate) const RETURNING_TO_PRIORITY: &str = "returning to a priority peer";
// ...and of one ended because the node's catch-up stopped converging (the node's doing, not the
// upstream's; see gateway::select::wait_catchup_stuck)
pub(crate) const NODE_CATCHUP_STUCK: &str = "node catch-up not converging";

pub(crate) fn push_exit_is_upstream_fault(reason: &str) -> bool {
    !(reason.starts_with("node outbound ended")
        // serve_failover's node reader
        || reason.starts_with("node outbound read failed")
        // internal ends (a panicked task, the session's own channel or logger): nobody's fault
        || reason.starts_with("node outbound task join error")
        || reason.starts_with("active task join error")
        || reason.starts_with("active lag logger")
        || reason.starts_with("event channel closed")
        || reason.starts_with("node write")
        || reason.starts_with("node greeting write")
        || reason.starts_with("active superseded")
        || reason.starts_with(RETURNING_TO_PRIORITY)
        // the shared live stream: idle with no node left, or a node's session it ended
        || reason.starts_with(super::hub::HUB_IDLE_REASON)
        || reason.starts_with(super::hub::HUB_ENDED)
        || reason.starts_with(NODE_CATCHUP_STUCK))
}

// Per-session accounting of what the active stream forwarded and what the round gates dropped
// (W2a). A healthy single-peer stream never repeats a block round, so in steady state every drop
// is either a cache cold-start backlog frame (floor) or a frame block_round misreads as a block —
// for example a split_client_blocks mempool piece. Those are the numbers to check on swap day
// before trusting --push with QuickNode's mempool stream.
#[derive(Default)]
pub(crate) struct PushStats {
    pub(crate) control_fwd: AtomicU64,
    pub(crate) blocks_fwd: AtomicU64,
    // type-1 frames with no decodable round: forwarded untouched; non-zero = non-block data
    // (likely split mempool) is flowing
    pub(crate) data_noround_fwd: AtomicU64,
    pub(crate) bytes_fwd: AtomicU64,
    pub(crate) drop_floor: AtomicU64,
    pub(crate) drop_gate: AtomicU64,
    drop_samples: AtomicU64,
}

const PUSH_DROP_SAMPLES: u64 = 5;

impl PushStats {
    pub(crate) fn summary(&self) -> String {
        let blocks = self.blocks_fwd.load(Ordering::Relaxed);
        let noround = self.data_noround_fwd.load(Ordering::Relaxed);
        format!(
            "ctl={} blocks={blocks} data_noround={noround} bytes={} drop_floor={} drop_dup={}{}",
            self.control_fwd.load(Ordering::Relaxed),
            self.bytes_fwd.load(Ordering::Relaxed),
            self.drop_floor.load(Ordering::Relaxed),
            self.drop_gate.load(Ordering::Relaxed),
            no_block_rounds_alarm(blocks, noround),
        )
    }

    fn forwarded(&self, frame: &[u8], kind: FrameKindSeen) {
        let c = match kind {
            FrameKindSeen::Control => &self.control_fwd,
            FrameKindSeen::Block => &self.blocks_fwd,
            FrameKindSeen::DataNoRound => &self.data_noround_fwd,
        };
        c.fetch_add(1, Ordering::Relaxed);
        self.bytes_fwd
            .fetch_add(frame.len() as u64, Ordering::Relaxed);
    }

    // Count a drop and log the first few per session with enough of the frame to classify it
    // later (W2b): length, round, last forwarded/floor, and the first payload bytes.
    fn dropped(&self, why: &str, frame: &[u8], round: u32, last: u32, floor: u32) {
        match why {
            "floor" => &self.drop_floor,
            _ => &self.drop_gate,
        }
        .fetch_add(1, Ordering::Relaxed);
        if self.drop_samples.fetch_add(1, Ordering::Relaxed) < PUSH_DROP_SAMPLES {
            let head: String = frame
                .iter()
                .skip(5)
                .take(24)
                .map(|b| format!("{b:02x}"))
                .collect();
            gwlog!(
                "[gw] push drop sample reason={why} len={} round={round} last_forwarded={last} floor={floor} payload_head={head}",
                frame.len().saturating_sub(5)
            );
        }
    }
}

// Plenty of data frames but not one decodable block round means block_round no longer matches
// the wire format (it happened once: HL moved the round between 2026-07 and 2026-10). Every
// round-based guard (vetting, lag, floor) is blind until the decoder is fixed.
fn no_block_rounds_alarm(blocks: u64, noround: u64) -> &'static str {
    if blocks == 0 && noround >= 100 {
        " ALERT=no_block_rounds_decoded(wire format change?)"
    } else {
        ""
    }
}

#[derive(Clone, Copy)]
enum FrameKindSeen {
    Control,
    Block,
    DataNoRound,
}

#[allow(clippy::too_many_arguments)]
pub(super) fn spawn_active_pump(
    act_r: OwnedReadHalf,
    tx: NodeQueue,
    forward_gate: Arc<tokio::sync::Mutex<RoundForwardGate>>,
    live_floor: Arc<AtomicU32>,
    net_round_tip: Arc<AtomicU32>,
    active_round: Arc<AtomicU32>,
    freshest: Option<FreshestFeed>,
    stats: Arc<PushStats>,
) -> tokio::task::JoinHandle<std::io::Result<()>> {
    tokio::spawn(async move {
        pump_merge(
            act_r,
            tx,
            forward_gate,
            live_floor,
            net_round_tip,
            active_round,
            freshest,
            &stats,
        )
        .await
    })
}

pub(crate) async fn serve_push(node: TcpStream, active_conn: TcpStream, cfg: PushConfig) -> String {
    let forward_gate = Arc::new(tokio::sync::Mutex::new(
        RoundForwardGate::with_last_forwarded(16_384, cfg.initial_last_forwarded),
    ));
    // Each queued item is a complete block/control frame, bounded by count AND bytes
    // (NODE_QUEUE_BYTES): a slow node writer backpressures the upstream reader instead of letting
    // queued frames grow to GBs.
    let (tx, mut rx) = NodeQueue::new(PUSH_MERGE_QUEUE_FRAMES);
    let (node_r, mut node_w) = node.into_split();
    let (mut act_r, act_w) = active_conn.into_split();
    let active_round = Arc::new(AtomicU32::new(cfg.initial_last_forwarded));
    let stats = Arc::new(PushStats::default());
    // this session's entry in the gateway's freshest round (the lag guard)
    let feed = cfg
        .freshest
        .as_ref()
        .map(|f| f.feed(&cfg.hosts[cfg.active_idx]));
    // The node's first read on 4001 is the peer's greeting ("abci_stream recv greeting", max 1000
    // bytes): forward the active peer's greeting frame before any block, or the node reads a
    // block's length as the greeting length and bails ("tcp read bytes over limit").
    if let Some(greet) = cfg.prefetched_greeting {
        match timeout(NODE_WRITE_TIMEOUT, node_w.write_all(&greet)).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => return format!("node greeting write failed: {e}"),
            Err(_) => return "node greeting write failed: timeout".to_string(),
        }
    } else {
        // Bounded: the node->peer task that would notice the node leaving only starts after this,
        // so an upstream that accepts TCP but never answers would otherwise park the session (and
        // both sockets) forever, one more per node reconnect.
        let greet = match read_live_frame_with_timeout(&mut act_r, PUSH_GREETING_WAIT, 1000).await {
            Ok(g) => g,
            Err(e) => return format!("active greeting read failed: {e}"),
        };
        if response_is_peer_full(&greet) {
            return "active peer full".to_string();
        }
        match timeout(NODE_WRITE_TIMEOUT, node_w.write_all(&greet)).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => return format!("node greeting write failed: {e}"),
            Err(_) => return "node greeting write failed: timeout".to_string(),
        }
    }
    // node -> active peer (transparent: RPC requests + acks). Bounded write: a half-broken peer
    // that still sends blocks but stops draining node outbound would otherwise park write_all
    // forever, silently dropping acks/RPC. A write stall means the active is unusable — exit so
    // the session tears down and the node re-elects a fresh active.
    // spawned tasks are aborted on drop too, so cancelling this future can't leave them running
    let mut up = AbortOnDrop({
        let mut node_r = node_r;
        let mut act_w = act_w;
        tokio::spawn(async move {
            let mut buf = vec![0u8; 65536];
            loop {
                match node_r.read(&mut buf).await {
                    Ok(0) | Err(_) => break "node outbound ended".to_string(),
                    Ok(n) => {
                        match timeout(UPSTREAM_WRITE_TIMEOUT, act_w.write_all(&buf[..n])).await {
                            Ok(Ok(())) => {}
                            Ok(Err(e)) => break format!("node outbound write failed: {e}"),
                            Err(_) => break "node outbound write timeout".to_string(),
                        }
                    }
                }
            }
        })
    });
    for frame in cfg.prefetched_frames {
        if let Err(e) = process_live_frame(
            frame,
            &tx,
            &forward_gate,
            &cfg.live_floor,
            &cfg.net_round_tip,
            &active_round,
            feed.as_ref(),
            &stats,
        )
        .await
        {
            // `up` is already running; don't leave the node->active copy behind on this early exit
            return format!("prefetched frame processing failed: {e}");
        }
    }
    // Spawned only once the session is past every early return above: a detached JoinHandle keeps
    // the task running, so an early exit here would leak a forever-logging task per failed session.
    let mut lag_log = AbortOnDrop({
        let active_peer = cfg
            .hosts
            .get(cfg.active_idx)
            .cloned()
            .unwrap_or_else(|| "<unknown>".to_string());
        let active_round = active_round.clone();
        let net_round_tip = cfg.net_round_tip.clone();
        let freshest = cfg.freshest.clone();
        let queue = tx.clone();
        let stats = stats.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(60)).await;
                let local_round = active_round.load(Ordering::Acquire);
                let peers_max_round = net_round_tip.load(Ordering::Acquire);
                let delta = i64::from(peers_max_round) - i64::from(local_round);
                let lag = delta.max(0);
                let freshest = freshest.as_ref().and_then(|f| f.get()).unwrap_or(0);
                gwlog!(
                    "[gw] active peer round lag active_peer={active_peer} local_round={local_round} peers_max_round={peers_max_round} delta={delta} lag={lag} max_lag={ACTIVE_ROUND_MAX_LAG} freshest={freshest} behind_freshest={} node_backlog={} {}",
                    freshest.saturating_sub(local_round),
                    queue.backlog(),
                    stats.summary()
                );
            }
        })
    });
    // the active stream's own round, for the stalled-behind check (only with a lag guard)
    let own_round = feed.as_ref().map(FreshestFeed::own_round);
    // active peer -> node: the transparent backbone (forwards non-block frames + blocks). If the
    // active stream stalls or dies the session is torn down so the node reconnects and a fresh
    // active is elected — a mid-session replacement peer would start at its own tip and hand the
    // node a block whose parent it never saw (invalid parent round).
    let mut active_task = AbortOnDrop(spawn_active_pump(
        act_r,
        tx.clone(),
        forward_gate.clone(),
        cfg.live_floor.clone(),
        cfg.net_round_tip.clone(),
        active_round.clone(),
        feed,
        stats.clone(),
    ));
    fn active_exit_reason(joined: Result<std::io::Result<()>, tokio::task::JoinError>) -> String {
        match joined {
            Ok(Ok(())) => "active stream ended".to_string(),
            Ok(Err(e)) => format!("active stream error: {e}"),
            Err(e) => format!("active task join error: {e}"),
        }
    }
    let superseded = wait_superseded(cfg.superseded);
    tokio::pin!(superseded);
    let end_signal = cfg.end_when;
    let end_when = async move {
        match end_signal {
            Some(end) => end.await,
            None => std::future::pending().await,
        }
    };
    tokio::pin!(end_when);
    let active_host = cfg.hosts.get(cfg.active_idx).cloned().unwrap_or_default();
    let blacklisted = crate::blacklist::wait_blacklisted(&active_host);
    tokio::pin!(blacklisted);
    let mut stall_check = tokio::time::interval(STALL_CHECK_EVERY);
    stall_check.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut stalled_behind = StalledBehind::new(STALL_LAG_ROUNDS, STALL_LAG_GRACE, STALL_LAG_WIDEN);
    let mut own_rounds = OwnRounds::default();
    let exit_reason = loop {
        tokio::select! {
            _ = &mut superseded => break "active superseded by failover".to_string(),
            _ = &mut blacklisted => break "active peer blacklisted".to_string(),
            reason = &mut end_when => break reason,
            _ = stall_check.tick(), if own_round.is_some() => {
                let (Some(own), Some(freshest)) = (&own_round, &cfg.freshest) else { continue };
                if let Some(behind) = check_stalled_behind(
                    &mut stalled_behind,
                    &mut own_rounds,
                    own.load(Ordering::Acquire),
                    freshest,
                    &active_host,
                    tx.backed_up(),
                    Instant::now(),
                ) {
                    break format!("active peer stalled behind the freshest stream by {behind} rounds");
                }
            }
            maybe = rx.recv() => match maybe {
                // Bounded like the node -> peer direction: a half-open node (no RST) would
                // otherwise park write_all until the kernel gives up (~15 min), holding the
                // active pin and the priority session the whole time.
                // the frame's budget permit is released when this arm ends, after the write
                Some((buf, _permit)) => match timeout(NODE_WRITE_TIMEOUT, node_w.write_all(&buf)).await {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => break format!("node write failed: {e}"),
                    Err(_) => break "node write timeout".to_string(),
                },
                // Unreachable in practice: serve_push itself keeps its own tx alive, so the
                // channel never reports closed. Kept as a safe fallback that surfaces the
                // active pump's real exit reason.
                None => break active_exit_reason((&mut active_task.0).await),
            },
            joined = &mut up.0 => break match joined {
                Ok(reason) => reason,
                Err(e) => format!("node outbound task join error: {e}"),
            },
            joined = &mut active_task.0 => break active_exit_reason(joined),
            joined = &mut lag_log.0 => break match joined {
                Ok(()) => "active lag logger ended".to_string(),
                Err(e) => format!("active lag logger task join error: {e}"),
            },
        }
    };
    drop((up, active_task, lag_log));
    format!("{exit_reason} stats=[{}]", stats.summary())
}

// The active peer's stream for serve_push: block frames (type=1 with a round) pass the round
// gates (plausibility, progress/jump, tip lag, node floor, dedup); control / abci_state / RPC
// frames are forwarded as-is.
#[allow(clippy::too_many_arguments)]
async fn pump_merge(
    mut r: tokio::net::tcp::OwnedReadHalf,
    tx: NodeQueue,
    forward_gate: Arc<tokio::sync::Mutex<RoundForwardGate>>,
    live_floor: Arc<AtomicU32>,
    net_round_tip: Arc<AtomicU32>,
    active_round: Arc<AtomicU32>,
    freshest: Option<FreshestFeed>,
    stats: &PushStats,
) -> std::io::Result<()> {
    // Live blocks arrive continuously (~4-15/s on mainnet). Keep this below hl-node's own abci
    // read deadline so a stalled active tears the session down early and the node reconnects
    // immediately instead of waiting out its own timeout.
    const IDLE: Duration = Duration::from_secs(10);
    let mut progress = BlockProgress::new(active_round.load(Ordering::Acquire), Instant::now());
    loop {
        // a node not draining its queue blocks the reads below: not the upstream stalling
        if tx.backed_up() {
            progress.hold(Instant::now());
        }
        if progress.stalled(Instant::now()) {
            return Err(std::io::Error::other(format!(
                "no block progress for {}s (last round {})",
                ACTIVE_BLOCK_STALL.as_secs(),
                progress.last_round
            )));
        }
        let mut hdr = [0u8; 5];
        match timeout(IDLE, r.read_exact(&mut hdr)).await {
            Ok(res) => res?,
            Err(_) => return Err(std::io::Error::other("idle timeout")),
        };
        let len = u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]) as usize;
        let typ = hdr[4];
        if len > MAX_LIVE_FRAME {
            // Legit frames on a live (send_abci:false) channel are ~200KB (greeting + blocks): an
            // oversized length is a broken/hostile stream — never allocate a peer-controlled
            // multi-GB buffer, end the session instead.
            return Err(std::io::Error::other("oversized frame from active peer"));
        }
        // Read the payload straight into a ready-to-send frame (header + payload): forwarding is
        // the common case, and rebuilding the frame from a separate payload Vec would cost an
        // extra allocation + full copy per live block.
        let mut frame = vec![0u8; 5 + len];
        frame[..5].copy_from_slice(&hdr);
        match timeout(IDLE, r.read_exact(&mut frame[5..])).await {
            Ok(res) => res?,
            Err(_) => return Err(std::io::Error::other("idle timeout (payload)")),
        };
        let kind = if typ != 1 {
            FrameKindSeen::Control
        } else if let Some(rnd) = block_round(&frame[5..]) {
            let net_tip = net_round_tip.load(Ordering::Acquire);
            if !is_plausible_mainnet_round(rnd, net_tip) {
                return Err(std::io::Error::other(format!(
                    "implausible active block round {rnd}"
                )));
            }
            progress
                .on_round(rnd, Instant::now())
                .map_err(std::io::Error::other)?;
            active_round.fetch_max(rnd, Ordering::AcqRel);
            if let Some(feed) = &freshest {
                feed.offer(rnd);
                if let Some(behind) = progress.lagging(feed.freshest(), feed.peer(), tx.backed_up())
                {
                    return Err(std::io::Error::other(format!(
                        "active peer lags the freshest stream by {behind} rounds"
                    )));
                }
            }
            if let Some(lag) = round_lag_from_tip(rnd, net_tip, ACTIVE_ROUND_MAX_LAG) {
                return Err(std::io::Error::other(format!(
                    "active block round lagged round={rnd} net_tip={net_tip} lag={lag} max_lag={ACTIVE_ROUND_MAX_LAG}"
                )));
            }
            let floor = live_floor.load(Ordering::Acquire);
            if rnd <= floor {
                let last = active_round.load(Ordering::Acquire);
                stats.dropped("floor", &frame, rnd, last, floor);
                continue;
            }
            let mut gate = forward_gate.lock().await;
            let last = gate.last_forwarded();
            if !gate.should_forward(rnd, true) {
                stats.dropped("dup", &frame, rnd, last, floor);
                continue;
            }
            FrameKindSeen::Block
        } else {
            FrameKindSeen::DataNoRound
        };
        stats.forwarded(&frame, kind);
        if tx.send(frame).await.is_err() {
            return Ok(());
        }
    }
}

// One frame the active peer sent during selection (prefetched), through the same gates as
// pump_merge's live stream.
#[allow(clippy::too_many_arguments)]
pub(super) async fn process_live_frame(
    frame: Vec<u8>,
    tx: &NodeQueue,
    forward_gate: &Arc<tokio::sync::Mutex<RoundForwardGate>>,
    live_floor: &Arc<AtomicU32>,
    net_round_tip: &Arc<AtomicU32>,
    active_round: &Arc<AtomicU32>,
    freshest: Option<&FreshestFeed>,
    stats: &PushStats,
) -> std::io::Result<()> {
    if frame.len() < 5 {
        return Err(std::io::Error::other("short prefetched frame"));
    }
    let len = u32::from_be_bytes([frame[0], frame[1], frame[2], frame[3]]) as usize;
    let typ = frame[4];
    if len != frame.len().saturating_sub(5) {
        return Err(std::io::Error::other("mis-sized prefetched frame"));
    }
    let kind = if typ != 1 {
        FrameKindSeen::Control
    } else if let Some(rnd) = block_round(&frame[5..]) {
        let net_tip = net_round_tip.load(Ordering::Acquire);
        if !is_plausible_mainnet_round(rnd, net_tip) {
            return Err(std::io::Error::other(format!(
                "implausible active block round {rnd}"
            )));
        }
        // the same jump guard pump_merge's BlockProgress applies to the live stream, checked
        // before the round is recorded so a refused jump never becomes the session's baseline
        let prev = active_round.load(Ordering::Acquire);
        if prev != 0 && rnd > prev.saturating_add(MAX_ACTIVE_ROUND_JUMP) {
            return Err(std::io::Error::other(format!(
                "active block round jump round={rnd} prev={prev} max_jump={MAX_ACTIVE_ROUND_JUMP}"
            )));
        }
        active_round.fetch_max(rnd, Ordering::AcqRel);
        if let Some(freshest) = freshest {
            freshest.offer(rnd);
        }
        if let Some(lag) = round_lag_from_tip(rnd, net_tip, ACTIVE_ROUND_MAX_LAG) {
            return Err(std::io::Error::other(format!(
                "active block round lagged round={rnd} net_tip={net_tip} lag={lag} max_lag={ACTIVE_ROUND_MAX_LAG}"
            )));
        }
        let floor = live_floor.load(Ordering::Acquire);
        if rnd <= floor {
            let last = active_round.load(Ordering::Acquire);
            stats.dropped("floor", &frame, rnd, last, floor);
            return Ok(());
        }
        let mut gate = forward_gate.lock().await;
        let last = gate.last_forwarded();
        if !gate.should_forward(rnd, true) {
            stats.dropped("dup", &frame, rnd, last, floor);
            return Ok(());
        }
        FrameKindSeen::Block
    } else {
        FrameKindSeen::DataNoRound
    };
    stats.forwarded(&frame, kind);
    tx.send(frame)
        .await
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::BrokenPipe, "node writer closed"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    // The selection floor counts only streams that will still count after the guard's grace: one
    // whose round last rose 26 s ago (of a 30 s stale window, 5 s grace) holds no peer to it.
    #[test]
    fn the_select_floor_ignores_streams_about_to_go_stale() {
        let tip = Arc::new(AtomicU32::new(1_000_000));
        let f = FreshestRound::new(100, Duration::from_secs(5), Duration::from_secs(30), tip);
        let now = Instant::now();
        let old = now - Duration::from_secs(26);
        f.offer(1, "a", 1_000_500, old);
        f.offer(2, "b", 1_000_500, old);
        assert_eq!(f.get(), Some(1_000_500), "the guard still counts them");
        assert_eq!(f.select_floor(), 0, "selection does not");
        f.offer(3, "c", 1_000_400, now);
        f.offer(4, "d", 1_000_400, now);
        assert_eq!(f.select_floor(), 1_000_300);
    }

    // A 4001 relay whose upstream goes silent ends (the node reconnects elsewhere), while one
    // whose upstream keeps sending is never cut by the idle limit.
    #[tokio::test]
    async fn relay_ends_when_the_upstream_goes_silent() {
        async fn relay(upstream_sends_every: Option<Duration>) -> (Instant, (u64, u64)) {
            let up_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let up_addr = up_l.local_addr().unwrap();
            tokio::spawn(async move {
                let (mut s, _) = up_l.accept().await.unwrap();
                s.write_all(b"first").await.unwrap();
                match upstream_sends_every {
                    Some(every) => loop {
                        tokio::time::sleep(every).await;
                        if s.write_all(b"x").await.is_err() {
                            break;
                        }
                    },
                    None => tokio::time::sleep(Duration::from_secs(10)).await,
                }
            });
            let node_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let node_addr = node_l.local_addr().unwrap();
            tokio::spawn(async move {
                let mut c = TcpStream::connect(node_addr).await.unwrap();
                let mut buf = [0u8; 64];
                while c.read(&mut buf).await.is_ok_and(|n| n > 0) {}
            });
            let (down, _) = node_l.accept().await.unwrap();
            let upc = TcpStream::connect(up_addr).await.unwrap();
            let t0 = Instant::now();
            let r = timeout(
                Duration::from_millis(1500),
                splice_with_idle(down, upc, Some(Duration::from_millis(300))),
            )
            .await;
            if let Ok(r) = &r {
                assert!(r.upstream_ended, "a silent upstream ended the relay");
            }
            (
                t0,
                r.map(|r| (r.to_node, r.to_peer)).unwrap_or((u64::MAX, 0)),
            )
        }
        let (t0, (to_node, _)) = relay(None).await;
        assert_eq!(to_node, 5, "relayed the first bytes, then ended on silence");
        // and says who ended it: the silent upstream, versus a node that left
        let (up_l, node_l) = (
            TcpListener::bind("127.0.0.1:0").await.unwrap(),
            TcpListener::bind("127.0.0.1:0").await.unwrap(),
        );
        let (up_addr, node_addr) = (up_l.local_addr().unwrap(), node_l.local_addr().unwrap());
        tokio::spawn(async move {
            let (_s, _) = up_l.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(5)).await;
        });
        tokio::spawn(async move {
            let c = TcpStream::connect(node_addr).await.unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;
            drop(c);
        });
        let (down, _) = node_l.accept().await.unwrap();
        let upc = TcpStream::connect(up_addr).await.unwrap();
        let r = splice_with_idle(down, upc, Some(Duration::from_secs(2))).await;
        assert!(!r.upstream_ended, "the node left first");
        assert!(t0.elapsed() < Duration::from_millis(1200));
        // steady traffic (every 100ms, under the 300ms limit) keeps the relay up past 1.5s
        let (_, (to_node, _)) = relay(Some(Duration::from_millis(100))).await;
        assert_eq!(to_node, u64::MAX, "still relaying when the test stopped it");
    }

    #[test]
    fn a_bootstrap_connection_tolerates_a_loading_node_only_at_first() {
        let t0 = Instant::now();
        assert_eq!(
            bootstrap_write_timeout(t0, t0),
            BOOTSTRAP_NODE_WRITE_TIMEOUT
        );
        let late = t0 + BOOTSTRAP_SLOW_WINDOW - Duration::from_secs(1);
        assert_eq!(
            bootstrap_write_timeout(t0, late),
            BOOTSTRAP_NODE_WRITE_TIMEOUT
        );
        let after = t0 + BOOTSTRAP_SLOW_WINDOW;
        assert_eq!(bootstrap_write_timeout(t0, after), NODE_WRITE_TIMEOUT);
        // longer than the 145 s EVM KVs phase measured on a fresh Linode after a wipe
        assert!(BOOTSTRAP_NODE_WRITE_TIMEOUT > Duration::from_secs(145));
        assert!(BOOTSTRAP_NODE_WRITE_TIMEOUT < BOOTSTRAP_SLOW_WINDOW);
    }

    #[test]
    fn bootstrap_pace_cuts_only_a_slow_upstream_before_the_live_stream() {
        let w = BOOTSTRAP_RATE_WINDOW;
        let floor = |d: Duration| (BOOTSTRAP_MIN_RATE as f64 * d.as_secs_f64()) as usize;
        // at the floor over a whole window: kept
        let mut p = BootstrapPace::new(0);
        assert!(p.on_read(floor(w), w));
        // below it: cut once a window of read waiting has passed, not before
        let mut p = BootstrapPace::new(0);
        assert!(p.on_read(floor(w) / 4, w / 2));
        assert!(!p.on_read(floor(w) / 4, w / 2));
        // the window restarts after a check
        assert!(p.on_read(floor(w), w));
        // past MIN_COMPLETE_BOOTSTRAP_BYTES the lower tail floor applies: a live-rate stream
        // (above it, below the bootstrap floor) is kept, a trickle is still cut
        let big = crate::protocol::MIN_COMPLETE_BOOTSTRAP_BYTES as u64;
        let tail = |d: Duration| (BOOTSTRAP_TAIL_MIN_RATE as f64 * d.as_secs_f64()) as usize;
        let mut p = BootstrapPace::new(big);
        assert_eq!(p.floor(), BOOTSTRAP_TAIL_MIN_RATE);
        assert!(p.on_read(tail(w) * 2, w));
        assert!(!p.on_read(tail(w) / 2, w));
        assert!(!BootstrapPace::new(big).on_read(1, w * 10));
        // the prefetch counts toward that size
        let mut p = BootstrapPace::new(big - 10);
        assert_eq!(p.floor(), BOOTSTRAP_MIN_RATE);
        assert!(p.on_read(10, Duration::ZERO));
        assert_eq!((p.total(), p.floor()), (big, BOOTSTRAP_TAIL_MIN_RATE));
        // past BOOTSTRAP_PACE_UNTIL nothing is cut any more
        assert!(BootstrapPace::new(BOOTSTRAP_PACE_UNTIL).on_read(1, w * 10));
    }

    async fn tcp_pair() -> (TcpStream, TcpStream) {
        let l = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let c = TcpStream::connect(l.local_addr().unwrap()).await.unwrap();
        (c, l.accept().await.unwrap().0)
    }

    #[tokio::test]
    async fn a_trickling_state_server_is_cut_as_too_slow() {
        let (mut node, node_gw) = tcp_pair().await;
        let (mut up_peer, up_gw) = tcp_pair().await;
        // ~50 KB/s, far below the floor, but never silent long enough for the idle cut
        tokio::spawn(async move {
            while up_peer.write_all(&[7u8; 1024]).await.is_ok() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        });
        tokio::spawn(async move {
            let mut buf = [0u8; 65536];
            while matches!(node.read(&mut buf).await, Ok(n) if n > 0) {}
        });
        let r = timeout(
            Duration::from_secs(5),
            splice_bootstrap(
                node_gw,
                up_gw,
                Some(Duration::from_secs(60)),
                Instant::now(),
                Some(BootstrapPace::new(0)),
            ),
        )
        .await
        .expect("a trickling upstream was not cut");
        assert!(r.too_slow && r.upstream_ended);
    }

    // A state server sends `chunk` bytes every 20 ms into a bootstrap relay that has already
    // delivered `already` bytes. Some(how long until it was cut as too slow), or None when it
    // was still being relayed after 3 s.
    async fn trickle_cut_after(already: u64, chunk: usize) -> Option<Duration> {
        let (mut node, node_gw) = tcp_pair().await;
        let (mut up_peer, up_gw) = tcp_pair().await;
        tokio::spawn(async move {
            let block = vec![7u8; chunk];
            while up_peer.write_all(&block).await.is_ok() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        });
        tokio::spawn(async move {
            let mut buf = [0u8; 65536];
            while matches!(node.read(&mut buf).await, Ok(n) if n > 0) {}
        });
        let started = Instant::now();
        let r = timeout(
            Duration::from_secs(3),
            splice_bootstrap(
                node_gw,
                up_gw,
                Some(Duration::from_secs(60)),
                started,
                Some(BootstrapPace::new(already)),
            ),
        )
        .await
        .ok()?;
        assert!(r.too_slow && r.upstream_ended);
        Some(started.elapsed())
    }

    #[tokio::test]
    async fn a_server_trickling_the_end_of_the_bootstrap_is_cut() {
        let whole = crate::protocol::MAINNET_BOOTSTRAP_BYTES as u64;
        // ~600 KB/s four fifths of the way through: the EVM KVs are still coming, so the
        // bootstrap floor applies, not the tail floor
        let inside = trickle_cut_after(whole * 8 / 10, 12_000).await;
        // ~100 KB/s just past the end: pacing is still on there
        let past = trickle_cut_after(whole + 100_000_000, 2_000).await;
        assert!(
            inside.is_some(),
            "a 600 KB/s server inside the EVM KVs was kept"
        );
        assert!(
            past.is_some(),
            "a 100 KB/s server past the bootstrap was kept"
        );
    }

    #[tokio::test]
    async fn a_node_pausing_to_load_state_does_not_make_its_upstream_slow() {
        let (mut node, node_gw) = tcp_pair().await;
        let (mut up_peer, up_gw) = tcp_pair().await;
        tokio::spawn(async move { while up_peer.write_all(&[7u8; 65536]).await.is_ok() {} });
        // the node stops reading for several rate windows (loading the abci_state), then drains
        tokio::spawn(async move {
            tokio::time::sleep(BOOTSTRAP_RATE_WINDOW * 4).await;
            let mut buf = [0u8; 65536];
            while matches!(node.read(&mut buf).await, Ok(n) if n > 0) {}
        });
        tokio::select! {
            r = splice_bootstrap(node_gw, up_gw, Some(Duration::from_secs(60)), Instant::now(), Some(BootstrapPace::new(0))) => {
                panic!("relay ended: too_slow={} upstream_ended={}", r.too_slow, r.upstream_ended)
            }
            _ = tokio::time::sleep(BOOTSTRAP_RATE_WINDOW * 8) => {}
        }
    }

    #[tokio::test]
    async fn cancelled_splice_stops_relaying_the_old_upstream() {
        // a node connection and an upstream connection, each as a connected TCP pair
        async fn pair() -> (TcpStream, TcpStream) {
            let l = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
            let c = TcpStream::connect(l.local_addr().unwrap()).await.unwrap();
            (c, l.accept().await.unwrap().0)
        }
        let (mut node, node_gw) = pair().await;
        let (mut up_peer, up_gw) = pair().await;
        // the old upstream keeps streaming
        tokio::spawn(async move {
            while up_peer.write_all(&[7u8; 1024]).await.is_ok() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        });
        // a failover cancels the relay, as proxy_conn's select! does
        tokio::select! {
            _ = splice(node_gw, up_gw) => panic!("splice ended on its own"),
            _ = tokio::time::sleep(Duration::from_millis(200)) => {}
        }
        // the node must see the relay close, not keep receiving the old peer's bytes
        let mut buf = [0u8; 4096];
        let eof = timeout(Duration::from_secs(2), async {
            loop {
                match node.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {}
                }
            }
        })
        .await;
        assert!(
            eof.is_ok(),
            "upstream->node copy kept running after the splice was dropped"
        );
    }

    #[test]
    fn block_progress_detects_jumps_and_stalls() {
        let t0 = Instant::now();
        let mut p = BlockProgress::new(0, t0);
        // nothing seen yet: never stalled (a decoder break must not tear sessions down)
        assert!(!p.stalled(t0 + ACTIVE_BLOCK_STALL * 10));
        // the first round sets the baseline, whatever it is
        assert!(p.on_round(1_490_000_000, t0).is_ok());
        // normal progress, and repeats / lower rounds don't count as progress
        assert!(p
            .on_round(1_490_000_015, t0 + Duration::from_secs(1))
            .is_ok());
        assert!(p
            .on_round(1_490_000_010, t0 + Duration::from_secs(20))
            .is_ok());
        assert!(!p.stalled(t0 + Duration::from_secs(30)));
        assert!(
            p.stalled(t0 + Duration::from_secs(1) + ACTIVE_BLOCK_STALL + Duration::from_millis(1))
        );
        // a jump past MAX_ACTIVE_ROUND_JUMP is refused and does not move the baseline
        let err = p
            .on_round(
                1_490_000_015 + MAX_ACTIVE_ROUND_JUMP + 1,
                t0 + Duration::from_secs(2),
            )
            .unwrap_err();
        assert!(err.contains("round jump"), "{err}");
        assert_eq!(p.last_round, 1_490_000_015);
        assert!(p
            .on_round(
                1_490_000_015 + MAX_ACTIVE_ROUND_JUMP,
                t0 + Duration::from_secs(2)
            )
            .is_ok());
    }

    #[test]
    fn push_exit_reasons_are_classified() {
        for node_side in [
            "node outbound ended stats=[]",
            "node write failed: broken pipe",
            "node write timeout",
            "node greeting write failed: timeout",
            "active superseded by failover",
            "returning to a priority peer (1.2.3.4 is serving) stats=[]",
        ] {
            assert!(!push_exit_is_upstream_fault(node_side), "{node_side}");
        }
        for upstream in [
            "active stream error: idle timeout",
            "active stream error: no block progress for 30s (last round 1)",
            "active greeting read failed: deadline has elapsed",
            "active peer full",
            "node outbound write timeout",
            "active stream error: active peer lags the freshest stream by 300 rounds",
        ] {
            assert!(push_exit_is_upstream_fault(upstream), "{upstream}");
        }
    }

    fn make_live_block_frame(round: u32) -> Vec<u8> {
        let payload = crate::protocol::test_block_payload(round, 2);
        let mut frame = Vec::with_capacity(5 + payload.len());
        frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        frame.push(1);
        frame.extend_from_slice(&payload);
        frame
    }

    // A prefetched block far above the session's baseline is refused before it reaches the node,
    // like the live stream's round-jump guard.
    #[tokio::test]
    async fn prefetched_block_round_jump_is_refused() {
        const BASE: u32 = 1_496_000_000;
        let node_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let node_addr = node_l.local_addr().unwrap();
        let fake_node = tokio::spawn(async move {
            let mut c = TcpStream::connect(node_addr).await.unwrap();
            let mut buf = Vec::new();
            c.read_to_end(&mut buf).await.unwrap();
            buf
        });
        let (node_conn, _) = node_l.accept().await.unwrap();
        let peer_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = peer_l.local_addr().unwrap();
        tokio::spawn(async move {
            let (_s, _) = peer_l.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(5)).await;
        });
        let active_conn = TcpStream::connect(peer_addr).await.unwrap();
        let payload = crate::protocol::test_block_payload(BASE + MAX_ACTIVE_ROUND_JUMP + 1, 2);
        let mut block = (payload.len() as u32).to_be_bytes().to_vec();
        block.push(1);
        block.extend_from_slice(&payload);
        let reason = serve_push(
            node_conn,
            active_conn,
            PushConfig {
                hosts: Arc::new(vec!["127.0.0.1".into()]),
                active_idx: 0,
                prefetched_greeting: Some(vec![0, 0, 0, 1, 0, 7]),
                prefetched_frames: vec![block],
                initial_last_forwarded: BASE,
                live_floor: Arc::new(AtomicU32::new(0)),
                net_round_tip: Arc::new(AtomicU32::new(0)),
                superseded: None,
                end_when: None,
                freshest: None,
            },
        )
        .await;
        assert!(reason.contains("active block round jump"), "{reason}");
        // the node got the greeting only
        assert_eq!(fake_node.await.unwrap(), [0, 0, 0, 1, 0, 7]);
    }

    // peerd's tip in these tests (the rounds offered sit just above it, as live rounds do)
    const TIP: u32 = 1_496_000_000;

    fn freshest(stale: Duration) -> Arc<FreshestRound> {
        Arc::new(FreshestRound::new(
            150,
            Duration::from_secs(15),
            stale,
            Arc::new(AtomicU32::new(TIP)),
        ))
    }

    #[test]
    fn the_freshest_round_needs_two_streams_to_agree() {
        let f = freshest(Duration::from_millis(100));
        let (a, b, c) = (f.feed("a"), f.feed("b"), f.feed("c"));
        a.offer(1_496_000_100);
        assert_eq!(f.get(), None, "one stream alone sets nothing");
        b.offer(1_496_000_090);
        assert_eq!(f.get(), Some(1_496_000_090), "the round both have reached");
        // a stream far ahead of the others — a faulty or hostile peer — can't move it
        c.offer(1_496_015_000);
        assert_eq!(f.get(), Some(1_496_000_100));
        b.offer(1_496_000_050); // an older round doesn't lower a stream's mark
        assert_eq!(f.get(), Some(1_496_000_100));
        // a stream that ends drops out
        drop(c);
        assert_eq!(f.get(), Some(1_496_000_090));
        // streams whose rounds stopped rising drop out too
        std::thread::sleep(Duration::from_millis(150));
        assert_eq!(f.get(), None);
        a.offer(1_496_000_101);
        b.offer(1_496_000_101);
        assert_eq!(f.get(), Some(1_496_000_101));
    }

    // The grace runs in reference time: each check below follows a new reference round.
    #[test]
    fn a_stream_lagging_the_freshest_round_is_flagged_only_after_the_grace() {
        let f = freshest(Duration::from_secs(30));
        let (r1, r2) = (f.feed("r1"), f.feed("r2"));
        let refs = |round: u32, t: Instant| {
            r1.offer_at(round, t);
            r2.offer_at(round, t);
        };
        let t0 = Instant::now();
        let mut p = BlockProgress::new(0, t0);
        let s = Duration::from_secs(1);
        refs(1_496_001_000, t0);
        // no round of its own yet: nothing to judge
        assert_eq!(p.lagging(&f, "self", false), None);
        p.on_round(1_496_000_900, t0).unwrap();
        // 100 behind: within the allowance
        assert_eq!(p.lagging(&f, "self", false), None);
        p.on_round(1_496_000_800, t0).unwrap(); // lower rounds don't move it back
        refs(1_496_001_200, t0); // now 300 behind
        assert_eq!(p.lagging(&f, "self", false), None, "the grace starts now");
        refs(1_496_001_201, t0 + 14 * s);
        assert_eq!(p.lagging(&f, "self", false), None);
        refs(1_496_001_202, t0 + 15 * s);
        assert_eq!(p.lagging(&f, "self", false), Some(302));
        // catching up clears the timer: a later relapse gets the full grace again
        p.on_round(1_496_001_150, t0 + 16 * s).unwrap();
        refs(1_496_001_203, t0 + 16 * s);
        assert_eq!(p.lagging(&f, "self", false), None);
        refs(1_496_001_400, t0 + 17 * s);
        assert_eq!(p.lagging(&f, "self", false), None);
        refs(1_496_001_401, t0 + 31 * s);
        assert_eq!(p.lagging(&f, "self", false), None);
        refs(1_496_001_402, t0 + 32 * s);
        assert_eq!(p.lagging(&f, "self", false), Some(252));
        // a node that isn't draining its queue is what holds the stream back: no blame, and the
        // grace starts over once it drains
        assert_eq!(p.lagging(&f, "self", true), None);
        refs(1_496_001_403, t0 + 41 * s);
        assert_eq!(p.lagging(&f, "self", false), None);
        refs(1_496_001_404, t0 + 56 * s);
        assert_eq!(p.lagging(&f, "self", false), Some(254));
        // a stream at the freshest round never lags
        let mut alone = BlockProgress::new(0, t0);
        alone.on_round(1_496_001_404, t0 + 56 * s).unwrap();
        assert_eq!(alone.lagging(&f, "self", false), None);
    }

    // A reference that stops rising (its peers silent, or a network pause) can't confirm a lag:
    // a stream 200 behind it that then catches up is never cut on the old reading.
    #[test]
    fn a_frozen_reference_never_cuts_a_stream_that_caught_up() {
        let f = freshest(Duration::from_secs(30));
        let (r1, r2) = (f.feed("r1"), f.feed("r2"));
        let t0 = Instant::now();
        let r = 1_496_001_000;
        r1.offer_at(r, t0);
        r2.offer_at(r, t0);
        let mut p = BlockProgress::new(0, t0);
        p.on_round(r - 200, t0).unwrap();
        assert_eq!(
            p.lagging(&f, "self", false),
            None,
            "200 behind: the grace starts"
        );
        p.on_round(r, t0 + Duration::from_secs(3)).unwrap();
        // the same reference round again is no new reading
        r1.offer_at(r, t0 + Duration::from_secs(20));
        for _ in 0..10 {
            assert_eq!(p.lagging(&f, "self", false), None);
        }
    }

    // A stream's own feed never serves as its reference: with one other peer left, a stream
    // lagging at a steady pace isn't judged against itself (the guard pauses rather than vouch
    // for it); once two other peers report, it is cut.
    #[test]
    fn a_stream_is_never_its_own_reference() {
        let f = freshest(Duration::from_secs(30));
        let (own, ext1) = (f.feed("self"), f.feed("ext1"));
        let t0 = Instant::now();
        let mut p = BlockProgress::new(0, t0);
        let step = |i: u32| (t0 + Duration::from_secs(i.into()), TIP + 15 * i);
        for i in 0..40 {
            let (t, r) = step(i);
            own.offer_at(r, t);
            p.on_round(r, t).unwrap();
            ext1.offer_at(r + 200, t);
            assert!(f.get_at("self").is_none(), "one other peer is no reference");
            assert_eq!(p.lagging(&f, "self", false), None);
        }
        // the old judgement, own feed counted, would have seen no lag at all
        assert_eq!(f.get(), Some(TIP + 15 * 39));
        let ext2 = f.feed("ext2");
        let mut cut = None;
        for i in 40..60 {
            let (t, r) = step(i);
            own.offer_at(r, t);
            p.on_round(r, t).unwrap();
            ext1.offer_at(r + 200, t);
            ext2.offer_at(r + 200, t);
            cut = cut.or(p.lagging(&f, "self", false));
        }
        assert_eq!(cut, Some(200), "200 behind two other peers for the grace");
    }

    #[test]
    fn one_hostile_peer_cannot_make_honest_sessions_look_lagging() {
        let f = freshest(Duration::from_secs(30));
        let (honest, other_honest) = (f.feed("honest"), f.feed("other-honest"));
        // one peer feeding two entries (say a live stream and a polled reference) is still one peer
        let (hostile, hostile_again) = (f.feed("hostile"), f.feed("hostile"));
        let t0 = Instant::now();
        let mut p = BlockProgress::new(0, t0);
        p.on_round(1_496_000_000, t0).unwrap();
        for secs in [0, 20, 60] {
            let t = t0 + Duration::from_secs(secs);
            honest.offer_at(1_496_000_000 + secs as u32, t);
            other_honest.offer_at(1_496_000_000 + secs as u32, t);
            hostile.offer_at(1_496_015_000 + secs as u32, t); // a plausible round far ahead
            hostile_again.offer_at(1_496_015_000 + secs as u32, t);
            assert_eq!(p.lagging(&f, "self", false), None);
        }
    }

    // A reference polled every 2 s (4002 heights) steps ~30 rounds at a time while the stream
    // advances one round per block. Judged against the stream's round as of each reference, a
    // stream at a constant lag stays at that lag: no false "widening" stall cut at 80 behind, no
    // guard timer reset between polls at 130 behind; a stream that stops is still caught.
    // Simulated time: one step per round, ~15 rounds/s.
    fn run_against_polled_reference(lag: u32, stops_after_secs: Option<u32>) -> (bool, bool) {
        let f = Arc::new(FreshestRound::new(
            PEER_LAG_ROUNDS,
            PEER_LAG_GRACE,
            FRESHEST_STALE,
            Arc::new(AtomicU32::new(TIP)),
        ));
        let (a, b) = (f.feed("ref-a"), f.feed("ref-b"));
        let t0 = Instant::now();
        let step = Duration::from_secs(1) / 15;
        let mut p = BlockProgress::new(0, t0);
        let mut own_rounds = OwnRounds::default();
        let mut stalled = StalledBehind::new(STALL_LAG_ROUNDS, STALL_LAG_GRACE, STALL_LAG_WIDEN);
        let (mut lag_cut, mut stall_cut) = (false, false);
        let mut own = 0u32;
        for i in 0..(15 * 40u32) {
            let t = t0 + step * i;
            let network = TIP + 500 + i;
            // two references polled 2 s apart, offset by 1 s
            if i % 30 == 0 {
                a.offer_at(network, t);
            }
            if i % 30 == 15 {
                b.offer_at(network, t);
            }
            if stops_after_secs.is_none_or(|secs| i < secs * 15) {
                own = network - lag;
                p.on_round(own, t).unwrap();
            }
            lag_cut |= p.lagging(&f, "self", false).is_some();
            stall_cut |=
                check_stalled_behind(&mut stalled, &mut own_rounds, own, &f, "self", false, t)
                    .is_some();
        }
        (lag_cut, stall_cut)
    }

    #[test]
    fn a_stream_at_a_constant_lag_holds_against_a_polled_reference() {
        assert_eq!(run_against_polled_reference(0, None), (false, false));
        assert_eq!(
            run_against_polled_reference(80, None),
            (false, false),
            "80 behind, full pace"
        );
        let (lag_cut, _) = run_against_polled_reference(130, None);
        assert!(lag_cut, "130 behind for 40 s is cut by the 100-round guard");
        let (_, stall_cut) = run_against_polled_reference(0, Some(10));
        assert!(stall_cut, "a stream that stops is cut");
    }

    // The production tuning: a dip like the worst a healthy priority peer showed in soak (87
    // rounds) never counts; past PEER_LAG_ROUNDS, a stream is flagged only after the whole grace.
    #[test]
    fn the_production_lag_tuning_clears_observed_healthy_dips() {
        let f = Arc::new(FreshestRound::new(
            PEER_LAG_ROUNDS,
            PEER_LAG_GRACE,
            FRESHEST_STALE,
            Arc::new(AtomicU32::new(TIP)),
        ));
        let (a, b) = (f.feed("a"), f.feed("b"));
        let t0 = Instant::now();
        let mut p = BlockProgress::new(0, t0);
        p.on_round(TIP, t0).unwrap();
        let refs = |round: u32, t: Instant| {
            a.offer_at(round, t);
            b.offer_at(round, t);
        };
        refs(TIP + 87, t0);
        assert_eq!(p.lagging(&f, "self", false), None);
        refs(TIP + 88, t0 + Duration::from_secs(60));
        assert_eq!(p.lagging(&f, "self", false), None);
        let behind = PEER_LAG_ROUNDS + 1;
        let t1 = t0 + Duration::from_secs(61);
        refs(TIP + behind, t1);
        assert_eq!(p.lagging(&f, "self", false), None, "the grace starts now");
        refs(
            TIP + behind + 1,
            t1 + PEER_LAG_GRACE - Duration::from_millis(1),
        );
        assert_eq!(p.lagging(&f, "self", false), None);
        refs(TIP + behind + 2, t1 + PEER_LAG_GRACE);
        assert_eq!(p.lagging(&f, "self", false), Some(behind + 2));
    }

    // Rounds far past peerd's network tip — or any while that tip is unknown — don't count, so
    // even two colluding peers can't push the freshest round arbitrarily far ahead.
    #[test]
    fn the_freshest_round_stays_near_the_network_tip() {
        let tip = Arc::new(AtomicU32::new(0));
        let f = Arc::new(FreshestRound::new(
            150,
            Duration::from_secs(15),
            Duration::from_secs(30),
            tip.clone(),
        ));
        let (a, b) = (f.feed("a"), f.feed("b"));
        a.offer(TIP);
        b.offer(TIP);
        assert_eq!(f.get(), None, "tip unknown: nothing taken");
        tip.store(TIP, Ordering::Release);
        a.offer(TIP + FRESHEST_TIP_SLACK + 1);
        b.offer(TIP + FRESHEST_TIP_SLACK + 1);
        assert_eq!(f.get(), None, "past the tip's slack: nothing taken");
        a.offer(TIP + 100);
        b.offer(TIP + 100);
        assert_eq!(f.get(), Some(TIP + 100));
        // the tip becoming unknown, or moving down, retires what was taken under it
        tip.store(0, Ordering::Release);
        assert_eq!(f.get(), None, "tip unknown again");
        tip.store(TIP - FRESHEST_TIP_SLACK, Ordering::Release);
        assert_eq!(f.get(), None, "taken above the lower tip's slack");
        tip.store(TIP, Ordering::Release);
        assert_eq!(f.get(), Some(TIP + 100));
    }

    // A node that doesn't drain its queue holds the active stream's reads back: that is no
    // upstream stall, and the stall timer starts over once the node drains.
    #[test]
    fn a_held_stream_does_not_stall() {
        let t0 = Instant::now();
        let mut p = BlockProgress::new(0, t0);
        p.on_round(TIP, t0).unwrap();
        p.hold(t0 + Duration::from_secs(25));
        assert!(!p.stalled(t0 + Duration::from_secs(50)));
        assert!(p.stalled(t0 + Duration::from_secs(56)));
    }

    // A stream that stops while the freshest round moves on is flagged once it has trailed by the
    // threshold for the grace AND fallen further behind meanwhile; a dip it recovers from, or a
    // stream that sits behind at full pace, is not.
    #[test]
    fn a_stream_stalled_behind_the_freshest_round_is_flagged_after_the_grace() {
        let t0 = Instant::now();
        let s = |ms: u64| t0 + Duration::from_millis(ms);
        let mut w = StalledBehind::new(STALL_LAG_ROUNDS, STALL_LAG_GRACE, STALL_LAG_WIDEN);
        // nothing of its own yet, or no freshest round: nothing to judge
        assert_eq!(w.check(0, Some(TIP + 500), false, t0), None);
        assert_eq!(w.check(TIP, None, false, t0), None);
        // stopped at TIP while the others move ~15 rounds/s
        assert_eq!(
            w.check(TIP, Some(TIP + 45), false, s(0)),
            None,
            "the grace starts"
        );
        assert_eq!(w.check(TIP, Some(TIP + 88), false, s(2_900)), None);
        assert_eq!(w.check(TIP, Some(TIP + 90), false, s(3_000)), Some(90));
        // a dip it recovers from: back under the threshold clears the timer
        let mut dip = StalledBehind::new(STALL_LAG_ROUNDS, STALL_LAG_GRACE, STALL_LAG_WIDEN);
        assert_eq!(dip.check(TIP, Some(TIP + 50), false, s(0)), None);
        assert_eq!(dip.check(TIP + 30, Some(TIP + 70), false, s(2_000)), None);
        // 45 behind again from 3.0 s: a fresh grace
        assert_eq!(dip.check(TIP + 30, Some(TIP + 75), false, s(3_000)), None);
        assert_eq!(dip.check(TIP + 30, Some(TIP + 104), false, s(5_900)), None);
        // the grace has run, but it hasn't fallen 30 further: still waits
        assert_eq!(dip.check(TIP + 30, Some(TIP + 100), false, s(6_000)), None);
        assert_eq!(
            dip.check(TIP + 30, Some(TIP + 105), false, s(6_100)),
            Some(75)
        );
        // sitting 60 behind at full pace never widens
        let mut steady = StalledBehind::new(STALL_LAG_ROUNDS, STALL_LAG_GRACE, STALL_LAG_WIDEN);
        for k in 0..100u32 {
            let r = TIP + 15 * k;
            assert_eq!(
                steady.check(r, Some(r + 60), false, s(1_000 * u64::from(k))),
                None
            );
        }
        // a node that isn't draining its queue holds the stream back: the timer starts over
        let mut held = StalledBehind::new(STALL_LAG_ROUNDS, STALL_LAG_GRACE, STALL_LAG_WIDEN);
        assert_eq!(held.check(TIP, Some(TIP + 50), false, s(0)), None);
        assert_eq!(held.check(TIP, Some(TIP + 100), true, s(3_000)), None);
        assert_eq!(held.check(TIP, Some(TIP + 110), false, s(3_500)), None);
        assert_eq!(held.check(TIP, Some(TIP + 150), false, s(6_400)), None);
        assert_eq!(held.check(TIP, Some(TIP + 150), false, s(6_500)), Some(150));
    }

    // A session whose upstream goes silent while the gateway's other streams keep moving ends on
    // the stalled-behind check well before the 10 s idle timeout, as an upstream fault.
    #[tokio::test]
    async fn push_session_ends_soon_when_its_upstream_goes_silent_while_others_advance() {
        const R: u32 = 1_496_000_000;
        let node_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let node_addr = node_l.local_addr().unwrap();
        tokio::spawn(async move {
            let mut c = TcpStream::connect(node_addr).await.unwrap();
            let mut buf = vec![0u8; 1 << 16];
            while c.read(&mut buf).await.is_ok_and(|n| n > 0) {}
        });
        let (node_conn, _) = node_l.accept().await.unwrap();
        // the upstream sends a few blocks at R, then nothing (connection kept open)
        let peer_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = peer_l.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut s, _) = peer_l.accept().await.unwrap();
            s.write_all(&[0, 0, 0, 1, 0, 7]).await.unwrap();
            for r in R..R + 5 {
                s.write_all(&make_live_block_frame(r)).await.unwrap();
            }
            tokio::time::sleep(Duration::from_secs(60)).await;
            drop(s);
        });
        let active_conn = TcpStream::connect(peer_addr).await.unwrap();
        let freshest = Arc::new(FreshestRound::new(
            PEER_LAG_ROUNDS,
            PEER_LAG_GRACE,
            FRESHEST_STALE,
            Arc::new(AtomicU32::new(R)),
        ));
        // two other streams of the gateway move on from R at ~50 rounds/s
        let feeder = {
            let (a, b) = (freshest.feed("a"), freshest.feed("b"));
            tokio::spawn(async move {
                let mut r = R + 5;
                loop {
                    a.offer(r);
                    b.offer(r);
                    r += 1;
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
        };
        let t0 = Instant::now();
        let reason = timeout(
            Duration::from_secs(8),
            serve_push(
                node_conn,
                active_conn,
                PushConfig {
                    hosts: Arc::new(vec!["127.0.0.1".into()]),
                    active_idx: 0,
                    prefetched_greeting: None,
                    prefetched_frames: Vec::new(),
                    initial_last_forwarded: 0,
                    live_floor: Arc::new(AtomicU32::new(0)),
                    net_round_tip: Arc::new(AtomicU32::new(0)),
                    superseded: None,
                    end_when: None,
                    freshest: Some(freshest),
                },
            ),
        )
        .await
        .expect("the silent session ends before the idle timeout");
        feeder.abort();
        assert!(
            reason.starts_with("active peer stalled behind the freshest stream"),
            "{reason}"
        );
        assert!(t0.elapsed() < Duration::from_secs(6), "{:?}", t0.elapsed());
        assert!(push_exit_is_upstream_fault(&reason));
    }

    // A session whose upstream keeps trailing the gateway's freshest stream (another session, the
    // pace references) ends as an upstream fault, so the node reconnects to a peer that keeps up.
    #[tokio::test]
    async fn push_session_ends_when_its_upstream_lags_the_freshest_stream() {
        const R: u32 = 1_496_000_000;
        let node_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let node_addr = node_l.local_addr().unwrap();
        tokio::spawn(async move {
            let mut c = TcpStream::connect(node_addr).await.unwrap();
            let mut buf = vec![0u8; 1 << 16];
            while c.read(&mut buf).await.is_ok_and(|n| n > 0) {}
        });
        let (node_conn, _) = node_l.accept().await.unwrap();
        // the slow upstream: one block every 50ms, starting at R
        let peer_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = peer_l.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut s, _) = peer_l.accept().await.unwrap();
            s.write_all(&[0, 0, 0, 1, 0, 7]).await.unwrap();
            let mut r = R;
            while s.write_all(&make_live_block_frame(r)).await.is_ok() {
                r += 1;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        });
        let active_conn = TcpStream::connect(peer_addr).await.unwrap();
        // two other streams of the gateway are 1000 rounds ahead and keep moving
        let freshest = Arc::new(FreshestRound::new(
            150,
            Duration::from_millis(300),
            Duration::from_secs(30),
            Arc::new(AtomicU32::new(R)),
        ));
        let feeder = {
            let (a, b) = (freshest.feed("a"), freshest.feed("b"));
            tokio::spawn(async move {
                let mut r = R + 1000;
                loop {
                    a.offer(r);
                    b.offer(r);
                    r += 1;
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
        };
        let reason = timeout(
            Duration::from_secs(5),
            serve_push(
                node_conn,
                active_conn,
                PushConfig {
                    hosts: Arc::new(vec!["127.0.0.1".into()]),
                    active_idx: 0,
                    prefetched_greeting: None,
                    prefetched_frames: Vec::new(),
                    initial_last_forwarded: 0,
                    live_floor: Arc::new(AtomicU32::new(0)),
                    net_round_tip: Arc::new(AtomicU32::new(0)),
                    superseded: None,
                    end_when: None,
                    freshest: Some(freshest),
                },
            ),
        )
        .await
        .expect("the lagging session ends");
        feeder.abort();
        assert!(
            reason.starts_with("active stream error: active peer lags the freshest stream"),
            "{reason}"
        );
        assert!(push_exit_is_upstream_fault(&reason));
    }

    // The caller's own end signal (returning to a priority peer) ends the session through the
    // normal exit path: the node sees EOF, the reason is the caller's.
    #[tokio::test]
    async fn push_session_ends_on_the_callers_signal() {
        let node_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let node_addr = node_l.local_addr().unwrap();
        let fake_node = tokio::spawn(async move {
            let mut c = TcpStream::connect(node_addr).await.unwrap();
            let mut buf = Vec::new();
            c.read_to_end(&mut buf).await.unwrap();
            buf
        });
        let (node_conn, _) = node_l.accept().await.unwrap();
        let peer_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = peer_l.local_addr().unwrap();
        let peer = tokio::spawn(async move {
            let (mut s, _) = peer_l.accept().await.unwrap();
            s.write_all(&[0, 0, 0, 1, 0, 7]).await.unwrap();
            let mut b = [0u8; 64];
            while s.read(&mut b).await.is_ok_and(|n| n > 0) {}
        });
        let active_conn = TcpStream::connect(peer_addr).await.unwrap();
        let reason = timeout(
            Duration::from_secs(3),
            serve_push(
                node_conn,
                active_conn,
                PushConfig {
                    hosts: Arc::new(vec!["127.0.0.1".into()]),
                    active_idx: 0,
                    prefetched_greeting: None,
                    prefetched_frames: Vec::new(),
                    initial_last_forwarded: 0,
                    live_floor: Arc::new(AtomicU32::new(0)),
                    net_round_tip: Arc::new(AtomicU32::new(0)),
                    superseded: None,
                    end_when: Some(Box::pin(async {
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        format!("{RETURNING_TO_PRIORITY} (test)")
                    })),
                    freshest: None,
                },
            ),
        )
        .await
        .expect("ends on the signal");
        assert!(reason.starts_with(RETURNING_TO_PRIORITY), "{reason}");
        assert_eq!(fake_node.await.unwrap(), [0, 0, 0, 1, 0, 7]);
        timeout(Duration::from_secs(2), peer)
            .await
            .expect("upstream connection closed")
            .unwrap();
    }

    // The node -> upstream half tells who ended it: the node closing is the node's doing, an
    // upstream that stops reading (its write stalls) is the upstream's.
    #[tokio::test]
    async fn node_to_upstream_copy_says_who_ended_it() {
        async fn pair() -> (TcpStream, TcpStream) {
            let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let a = TcpStream::connect(l.local_addr().unwrap()).await.unwrap();
            let (b, _) = l.accept().await.unwrap();
            (a, b)
        }
        let (mut node, gw_down) = pair().await;
        let (gw_up, mut upstream) = pair().await;
        node.write_all(b"abc").await.unwrap();
        drop(node);
        let (mut dr, _dw) = gw_down.into_split();
        let (_ur, mut uw) = gw_up.into_split();
        let r = copy_node_to_upstream(&mut dr, &mut uw, Duration::from_millis(200)).await;
        assert_eq!(r, (3, false));
        let mut got = [0u8; 3];
        upstream.read_exact(&mut got).await.unwrap();

        let (mut node, gw_down) = pair().await;
        let (gw_up, _upstream_never_reads) = pair().await;
        let writer = tokio::spawn(async move {
            let chunk = vec![0u8; 1 << 20];
            while node.write_all(&chunk).await.is_ok() {}
        });
        let (mut dr, _dw) = gw_down.into_split();
        let (_ur, mut uw) = gw_up.into_split();
        let (_, upstream_ended) = timeout(
            Duration::from_secs(10),
            copy_node_to_upstream(&mut dr, &mut uw, Duration::from_millis(200)),
        )
        .await
        .expect("a stalled upstream write ends the copy");
        assert!(upstream_ended);
        writer.abort();
    }

    // An active peer blacklisted mid-session ends the session (the node reconnects elsewhere),
    // though the peer itself is healthy and still connected.
    #[tokio::test]
    async fn push_session_ends_when_active_is_blacklisted() {
        let _g = crate::blacklist::TEST_LOCK.lock().await;
        let node_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let node_addr = node_l.local_addr().unwrap();
        let fake_node = tokio::spawn(async move {
            let mut c = TcpStream::connect(node_addr).await.unwrap();
            let mut buf = Vec::new();
            c.read_to_end(&mut buf).await.unwrap();
            buf
        });
        let (node_conn, _) = node_l.accept().await.unwrap();
        let peer_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = peer_l.local_addr().unwrap();
        let peer = tokio::spawn(async move {
            let (mut s, _) = peer_l.accept().await.unwrap();
            s.write_all(&[0, 0, 0, 1, 0, 7]).await.unwrap();
            // stays connected and silent until the gateway hangs up
            let mut b = [0u8; 64];
            while s.read(&mut b).await.is_ok_and(|n| n > 0) {}
        });
        let active_conn = TcpStream::connect(peer_addr).await.unwrap();
        crate::blacklist::install(&["198.51.100.40"]);
        let reason = timeout(
            Duration::from_secs(5),
            serve_push(
                node_conn,
                active_conn,
                PushConfig {
                    // the session's active host as the gateway knows it
                    hosts: Arc::new(vec!["198.51.100.40".into()]),
                    active_idx: 0,
                    prefetched_greeting: None,
                    prefetched_frames: Vec::new(),
                    initial_last_forwarded: 0,
                    live_floor: Arc::new(AtomicU32::new(0)),
                    net_round_tip: Arc::new(AtomicU32::new(0)),
                    superseded: None,
                    end_when: None,
                    freshest: None,
                },
            ),
        )
        .await
        .expect("session ends promptly");
        crate::blacklist::install(&[]);
        assert!(reason.starts_with("active peer blacklisted"), "{reason}");
        // the node got the greeting, then EOF
        assert_eq!(fake_node.await.unwrap(), [0, 0, 0, 1, 0, 7]);
        timeout(Duration::from_secs(2), peer)
            .await
            .expect("upstream connection closed")
            .unwrap();
    }

    // Regression for the sample-420 soak alert: an active-peer death must tear the whole 4001
    // session down (node sees EOF and reconnects) — never hot-swap to another pool peer, whose
    // stream would start at its own tip and hand the node a block with an unseen parent round.
    #[tokio::test]
    async fn push_active_death_tears_session_down() {
        let node_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let node_addr = node_l.local_addr().unwrap();
        let fake_node = tokio::spawn(async move {
            let mut c = TcpStream::connect(node_addr).await.unwrap();
            let mut hdr = [0u8; 5];
            c.read_exact(&mut hdr).await.unwrap();
            let len = u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]) as usize;
            let mut payload = vec![0u8; len];
            c.read_exact(&mut payload).await.unwrap();
            // after the greeting the next read must be EOF (session torn down), not a frame
            // injected from a replacement peer
            let mut b = [0u8; 1];
            c.read(&mut b).await.unwrap()
        });
        let (node_conn, _) = node_l.accept().await.unwrap();

        let peer_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = peer_l.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut s, _) = peer_l.accept().await.unwrap();
            // greeting frame (len=1, type=0), then die
            s.write_all(&[0, 0, 0, 1, 0, 7]).await.unwrap();
        });
        let active_conn = TcpStream::connect(peer_addr).await.unwrap();

        let reason = serve_push(
            node_conn,
            active_conn,
            PushConfig {
                hosts: Arc::new(vec!["127.0.0.1".into(), "127.0.0.1".into()]),
                active_idx: 0,
                prefetched_greeting: None,
                prefetched_frames: Vec::new(),
                initial_last_forwarded: 0,
                live_floor: Arc::new(AtomicU32::new(0)),
                net_round_tip: Arc::new(AtomicU32::new(0)),
                superseded: None,
                end_when: None,
                freshest: None,
            },
        )
        .await;
        assert!(
            reason.starts_with("active stream error"),
            "unexpected exit reason: {reason}"
        );
        assert_eq!(
            fake_node.await.unwrap(),
            0,
            "node must see EOF, not injected frames"
        );
    }

    // W2a: the session reports what it forwarded and what the round gates dropped, so a split
    // mempool frame misread as a stale block shows up as drop_dup instead of vanishing silently.
    #[test]
    fn alarm_fires_only_when_frames_flow_without_block_rounds() {
        assert!(no_block_rounds_alarm(0, 99).is_empty());
        assert!(no_block_rounds_alarm(0, 100).contains("ALERT"));
        assert!(no_block_rounds_alarm(1, 5000).is_empty());
    }

    #[tokio::test]
    async fn push_session_counts_forwarded_and_dropped_frames() {
        let node_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let node_addr = node_l.local_addr().unwrap();
        let fake_node = tokio::spawn(async move {
            let mut c = TcpStream::connect(node_addr).await.unwrap();
            let mut got = Vec::new();
            let _ = c.read_to_end(&mut got).await;
            got
        });
        let (node_conn, _) = node_l.accept().await.unwrap();

        let round = 1_400_000_000;
        let block = make_live_block_frame(round);
        let noround = vec![0, 0, 0, 3, 1, 0xde, 0xad, 0xbf];
        let control = vec![0, 0, 0, 2, 0, 9, 9];
        let mut sent = vec![0, 0, 0, 1, 0, 7];
        sent.extend_from_slice(&block);
        sent.extend_from_slice(&noround);
        sent.extend_from_slice(&block); // same round again: dropped by the gate
        sent.extend_from_slice(&control);
        let upstream = sent.clone();
        let peer_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = peer_l.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut s, _) = peer_l.accept().await.unwrap();
            s.write_all(&upstream).await.unwrap();
            // stay open long enough for the queue to drain; serve_push does not flush queued
            // frames once the active stream has ended (the session is over either way)
            tokio::time::sleep(Duration::from_millis(300)).await;
        });
        let active_conn = TcpStream::connect(peer_addr).await.unwrap();

        let reason = serve_push(
            node_conn,
            active_conn,
            PushConfig {
                hosts: Arc::new(vec!["127.0.0.1".into()]),
                active_idx: 0,
                prefetched_greeting: None,
                prefetched_frames: Vec::new(),
                initial_last_forwarded: 0,
                live_floor: Arc::new(AtomicU32::new(0)),
                net_round_tip: Arc::new(AtomicU32::new(0)),
                superseded: None,
                end_when: None,
                freshest: None,
            },
        )
        .await;
        assert!(
            reason.contains("ctl=1 blocks=1 data_noround=1")
                && reason.contains("drop_floor=0 drop_dup=1"),
            "unexpected stats: {reason}"
        );
        let got = fake_node.await.unwrap();
        let mut want = vec![0, 0, 0, 1, 0, 7];
        want.extend_from_slice(&block);
        want.extend_from_slice(&noround);
        want.extend_from_slice(&control);
        assert_eq!(
            got, want,
            "everything but the duplicate block must reach the node, in order"
        );
    }

    #[tokio::test]
    async fn push_lagged_active_peer_tears_session_down() {
        let node_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let node_addr = node_l.local_addr().unwrap();
        let fake_node = tokio::spawn(async move {
            let mut c = TcpStream::connect(node_addr).await.unwrap();
            let mut hdr = [0u8; 5];
            c.read_exact(&mut hdr).await.unwrap();
            let len = u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]) as usize;
            let mut payload = vec![0u8; len];
            c.read_exact(&mut payload).await.unwrap();
            let mut b = [0u8; 1];
            c.read(&mut b).await.unwrap()
        });
        let (node_conn, _) = node_l.accept().await.unwrap();

        let lagged_round = 1_356_000_000;
        let net_tip = lagged_round + ACTIVE_ROUND_MAX_LAG + 1;
        let peer_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = peer_l.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut s, _) = peer_l.accept().await.unwrap();
            s.write_all(&[0, 0, 0, 1, 0, 7]).await.unwrap();
            s.write_all(&make_live_block_frame(lagged_round))
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_secs(2)).await;
        });
        let active_conn = TcpStream::connect(peer_addr).await.unwrap();

        let reason = serve_push(
            node_conn,
            active_conn,
            PushConfig {
                hosts: Arc::new(vec!["127.0.0.1".into()]),
                active_idx: 0,
                prefetched_greeting: None,
                prefetched_frames: Vec::new(),
                initial_last_forwarded: 0,
                live_floor: Arc::new(AtomicU32::new(0)),
                net_round_tip: Arc::new(AtomicU32::new(net_tip)),
                superseded: None,
                end_when: None,
                freshest: None,
            },
        )
        .await;
        assert!(
            reason.contains("active block round lagged"),
            "unexpected exit reason: {reason}"
        );
        assert_eq!(
            fake_node.await.unwrap(),
            0,
            "node must see EOF instead of a lagged block"
        );
    }
}
