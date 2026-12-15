//! Exercise the Chain interface against a running multiprocess node.
//!
//! Usage: cargo run --example chain [-- <path-to-node.sock>]
//!
//! Defaults to /data1/node.sock.
//!
//! The mempool junk section skips inputs known to crash the node unless
//! ALLOW_NODE_CRASH is set: to 1 for all of them, or to part of a case name.

use std::rc::Rc;
use std::time::Duration;

use bitcoin_capnp_types::{
    chain_capnp::{block_info, chain, chain_notifications, unstable_chain},
    common_capnp::expected,
    init_capnp::init,
    proxy_capnp::thread_map,
};
use bitcoin_primitives::Transaction;
use capnp_rpc::{RpcSystem, rpc_twoparty_capnp::Side, twoparty::VatNetwork};
use encoding::decode_from_slice;
use tokio::net::UnixStream;
use tokio::sync::mpsc;
use tokio::task::LocalSet;
use tokio_util::compat::{TokioAsyncReadCompatExt, TokioAsyncWriteCompatExt};

type Error = Box<dyn std::error::Error>;

/// Display a uint256 the way Bitcoin Core does (byte-reversed hex).
fn display_hash(bytes: &[u8]) -> String {
    bytes.iter().rev().map(|b| format!("{b:02x}")).collect()
}

async fn connect(path: &str) -> Result<init::Client, Error> {
    println!("Connecting to {path}");
    let stream = UnixStream::connect(path).await?;
    let (reader, writer) = stream.into_split();
    let network = VatNetwork::new(
        futures::io::BufReader::new(reader.compat()),
        futures::io::BufWriter::new(writer.compat_write()),
        Side::Client,
        Default::default(),
    );
    let mut rpc_system = RpcSystem::new(Box::new(network), None);
    let init: init::Client = rpc_system.bootstrap(Side::Server);
    tokio::task::spawn_local(rpc_system);

    println!("Constructing Init and allocating a server thread pool");
    let resp = init.construct_request().send().promise.await?;
    let thread_map: thread_map::Client = resp.get()?.get_thread_map()?;
    let mut req = thread_map.make_pool_request();
    req.get().set_count(4);
    req.send().promise.await?;
    Ok(init)
}

async fn run(path: &str) -> Result<(), Error> {
    let init = connect(path).await?;

    println!("Requesting a Chain client with makeChain");
    let resp = init.make_chain_request().send().promise.await?;
    let stable: chain::Client = resp.get()?.get_result()?;

    println!("Requesting an UnstableChain client with makeUnstableChain");
    let resp = init.make_unstable_chain_request().send().promise.await?;
    let chain: unstable_chain::Client = resp.get()?.get_result()?;

    get_methods(&chain).await?;
    traverse(&stable, &chain).await?;
    notifications(&chain).await?;
    mempool_junk(&chain).await?;

    println!("\nDone");
    Ok(())
}

/// Call each of the get* methods on UnstableChain.
async fn get_methods(chain: &unstable_chain::Client) -> Result<(), Error> {
    println!("\n#### get* methods");

    println!("\n== getHeight");
    let resp = chain.get_height_request().send().promise.await?;
    let results = resp.get()?;
    let height = results.get_has_result().then(|| results.get_result());
    match height {
        Some(height) => println!("Tip height: {height}"),
        None => println!("Node has no tip yet"),
    }

    println!("\n== getBlockHash");
    let mut heights = vec![0];
    if let Some(height) = height {
        heights.push(height);
    }
    for h in heights {
        let mut req = chain.get_block_hash_request();
        req.get().set_height(h);
        let resp = req.send().promise.await?;
        println!(
            "Block hash at height {h}: {}",
            display_hash(resp.get()?.get_result()?)
        );
    }

    println!("\n== getPruneHeight");
    let resp = chain.get_prune_height_request().send().promise.await?;
    let results = resp.get()?;
    if results.get_has_result() {
        println!("Prune height: {}", results.get_result());
    } else {
        println!("Node is not pruned (no prune height)");
    }

    println!("\n== getPackageLimits");
    let resp = chain.get_package_limits_request().send().promise.await?;
    let results = resp.get()?;
    println!(
        "Ancestor limit: {}, descendant limit: {}",
        results.get_ancestors(),
        results.get_descendants()
    );

    // Disabled: for a txid that is not in the mempool, the node leaves the
    // ancestorsize and ancestorfees outputs unset, so uninitialized memory is
    // returned over IPC (CTxMemPool::GetTransactionAncestry only writes them
    // when the transaction is found).
    // println!("\n== getTransactionAncestry");
    // // An unknown txid is reported with zero ancestry rather than an error.
    // let txid = [0u8; 32];
    // println!("Querying ancestry of txid {}", display_hash(&txid));
    // let mut req = chain.get_transaction_ancestry_request();
    // req.get().set_txid(&txid);
    // let resp = req.send().promise.await?;
    // let results = resp.get()?;
    // println!(
    //     "Ancestors: {}, cluster count: {}, ancestor size: {}, ancestor fees: {}",
    //     results.get_ancestors(),
    //     results.get_cluster_count(),
    //     results.get_ancestorsize(),
    //     results.get_ancestorfees()
    // );

    println!("\n== getFeeRateEstimate");
    for (target, conservative) in [(1, false), (6, false), (6, true), (144, false)] {
        let mut req = chain.get_fee_rate_estimate_request();
        req.get().set_num_blocks(target);
        req.get().set_conservative(conservative);
        let resp = req.send().promise.await?;
        let mode = if conservative {
            "conservative"
        } else {
            "economical"
        };
        match resp.get()?.get_result()?.which()? {
            expected::Which::Value(estimation) => {
                let estimation = estimation?;
                let feerate = estimation.get_feerate()?;
                println!(
                    "Target {target} ({mode}): {} sat per {} vB, returned target {}, estimator {}",
                    feerate.get_fee(),
                    feerate.get_size(),
                    estimation.get_returned_target(),
                    estimation.get_feerate_estimator()
                );
            }
            expected::Which::Error(error) => {
                let error = error?;
                println!(
                    "Target {target} ({mode}): no estimate: {}",
                    error.get_reason()?.to_str()?
                );
            }
        }
    }

    println!("\n== Node status");
    let resp = chain
        .is_initial_block_download_request()
        .send()
        .promise
        .await?;
    println!("isInitialBlockDownload: {}", resp.get()?.get_result());
    let resp = chain.is_ready_to_broadcast_request().send().promise.await?;
    println!("isReadyToBroadcast: {}", resp.get()?.get_result());
    let resp = chain.shutdown_requested_request().send().promise.await?;
    println!("shutdownRequested: {}", resp.get()?.get_result());
    let resp = chain
        .has_assumed_valid_chain_request()
        .send()
        .promise
        .await?;
    println!("hasAssumedValidChain: {}", resp.get()?.get_result());
    let resp = chain.have_pruned_request().send().promise.await?;
    println!("havePruned: {}", resp.get()?.get_result());

    println!("\n== guessVerificationProgress");
    let mut hashes = vec![(0, block_hash(chain, 0).await?)];
    if let Some(height) = height {
        hashes.push((height, block_hash(chain, height).await?));
    }
    for (h, hash) in &hashes {
        let mut req = chain.guess_verification_progress_request();
        req.get().set_block_hash(hash);
        let resp = req.send().promise.await?;
        println!(
            "Progress at height {h}: {:.4}%",
            resp.get()?.get_result() * 100.0
        );
    }

    println!("\n== Relay fee rates");
    let resp = chain.mempool_min_fee_request().send().promise.await?;
    println!(
        "mempoolMinFee: {}",
        display_fee_rate(resp.get()?.get_result()?)
    );
    let resp = chain.relay_min_fee_request().send().promise.await?;
    println!(
        "relayMinFee: {}",
        display_fee_rate(resp.get()?.get_result()?)
    );
    let resp = chain.relay_incremental_fee_request().send().promise.await?;
    println!(
        "relayIncrementalFee: {}",
        display_fee_rate(resp.get()?.get_result()?)
    );
    let resp = chain.relay_dust_fee_request().send().promise.await?;
    println!(
        "relayDustFee: {}",
        display_fee_rate(resp.get()?.get_result()?)
    );
    let resp = chain
        .maximum_fee_estimation_target_blocks_request()
        .send()
        .promise
        .await?;
    println!(
        "maximumFeeEstimationTargetBlocks: {}",
        resp.get()?.get_result()
    );

    println!("\n== Block filters (hasBlockFilterIndex, blockFilterMatchesAny)");
    let mut req = chain.has_block_filter_index_request();
    req.get().set_filter_type(BASIC_FILTER);
    let resp = req.send().promise.await?;
    println!("Basic filter index available: {}", resp.get()?.get_result());
    // Without -blockfilterindex the node cannot answer, and reports no
    // result rather than a match or non-match.
    let (h, hash) = hashes.last().unwrap();
    println!("Matching an arbitrary script against the filter for block {h}");
    let mut req = chain.block_filter_matches_any_request();
    req.get().set_filter_type(BASIC_FILTER);
    req.get().set_block_hash(hash);
    {
        let mut set = req.get().init_filter_set(1);
        // OP_RETURN, which never appears in a basic filter.
        set.set(0, &[0x6a]);
    }
    let resp = req.send().promise.await?;
    let results = resp.get()?;
    if results.get_has_result() {
        println!("Filter matches: {}", results.get_result());
    } else {
        println!("No result: the node has no index for this filter type");
    }

    println!("\n== rpcEnableDeprecated");
    for method in ["settxfee", "nonexistent"] {
        let mut req = chain.rpc_enable_deprecated_request();
        req.get().set_method(method);
        let resp = req.send().promise.await?;
        println!("{method}: {}", resp.get()?.get_result());
    }

    // Settings values are JSON-encoded UniValues.
    println!("\n== getSetting");
    for name in ["ipcbind", "server", "prune", "datadir"] {
        let mut req = chain.get_setting_request();
        req.get().set_name(name);
        let resp = req.send().promise.await?;
        println!("{name} = {}", resp.get()?.get_result()?.to_str()?);
    }

    println!("\n== getSettingsList");
    for name in ["ipcbind", "debug"] {
        let mut req = chain.get_settings_list_request();
        req.get().set_name(name);
        let resp = req.send().promise.await?;
        let values = resp
            .get()?
            .get_result()?
            .iter()
            .map(|v| Ok(v?.to_string()?))
            .collect::<Result<Vec<_>, Error>>()?;
        println!("{name} = {values:?}");
    }

    println!("\n== getRwSetting");
    for name in ["wallet", "_warning_"] {
        let mut req = chain.get_rw_setting_request();
        req.get().set_name(name);
        let resp = req.send().promise.await?;
        println!("{name} = {}", resp.get()?.get_result()?.to_str()?);
    }

    Ok(())
}

/// BlockFilterType::BASIC
const BASIC_FILTER: u8 = 0;

/// Display a serialized CFeeRate, which is its fee (int64) and size (int32).
fn display_fee_rate(bytes: &[u8]) -> String {
    if bytes.len() != 12 {
        return format!("unexpected {}-byte fee rate", bytes.len());
    }
    let fee = i64::from_le_bytes(bytes[0..8].try_into().unwrap());
    let size = i32::from_le_bytes(bytes[8..12].try_into().unwrap());
    format!(
        "{} sat/kvB ({fee} sat / {size} vB)",
        fee * 1000 / i64::from(size)
    )
}

/// Read the transaction count that follows the 80-byte header in a serialized
/// block.
fn tx_count(block: &[u8]) -> u64 {
    let rest = &block[80..];
    match rest[0] {
        0xfd => u16::from_le_bytes(rest[1..3].try_into().unwrap()).into(),
        0xfe => u32::from_le_bytes(rest[1..5].try_into().unwrap()).into(),
        0xff => u64::from_le_bytes(rest[1..9].try_into().unwrap()),
        n => n.into(),
    }
}

async fn tip_height(chain: &unstable_chain::Client) -> Result<i32, Error> {
    let resp = chain.get_height_request().send().promise.await?;
    let results = resp.get()?;
    if !results.get_has_result() {
        return Err("node has no tip".into());
    }
    Ok(results.get_result())
}

async fn block_hash(chain: &unstable_chain::Client, height: i32) -> Result<Vec<u8>, Error> {
    let mut req = chain.get_block_hash_request();
    req.get().set_height(height);
    let resp = req.send().promise.await?;
    Ok(resp.get()?.get_result()?.to_vec())
}

/// Walk and query the active chain the way a client following the chain would.
async fn traverse(stable: &chain::Client, chain: &unstable_chain::Client) -> Result<(), Error> {
    println!("\n#### Chain traversal");

    // The node may still be syncing, so anchor everything to the tip hash read
    // here rather than re-reading the height.
    println!("\n== Locate the tip (getHeight + getBlockHash)");
    let tip = tip_height(chain).await?;
    let tip_hash = block_hash(chain, tip).await?;
    println!("Tip is height {tip}, hash {}", display_hash(&tip_hash));

    println!("\n== Walk down 5 blocks from the tip (findBlock, following prevHash)");
    let mut hash = tip_hash.clone();
    for _ in 0..5 {
        let mut req = stable.find_block_request();
        req.get().set_hash(&hash);
        {
            let mut want = req.get().init_block();
            want.set_want_height(true);
            want.set_want_time(true);
            want.set_want_max_time(true);
            want.set_want_mtp_time(true);
            want.set_want_in_active_chain(true);
            want.set_want_data(true);
        }
        let resp = req.send().promise.await?;
        let results = resp.get()?;
        if !results.get_result() {
            return Err(format!("findBlock did not find {}", display_hash(&hash)).into());
        }
        let block = results.get_block()?;
        let data = block.get_data()?;
        println!(
            "Height {}: {} | time {} | max time {} | mtp {} | active {} | {} bytes, {} txs",
            block.get_height(),
            display_hash(&hash),
            block.get_time(),
            block.get_max_time(),
            block.get_mtp_time(),
            block.get_in_active_chain(),
            data.len(),
            tx_count(data)
        );
        // The previous block hash is bytes 4..36 of the header.
        hash = data[4..36].to_vec();
    }

    println!("\n== Walk forward 5 blocks from tip-10 (findBlock with nested nextBlock)");
    let start_height = tip - 10;
    let start_hash = block_hash(chain, start_height).await?;
    let mut req = stable.find_block_request();
    req.get().set_hash(&start_hash);
    {
        // Each nextBlock level asks for the block after the previous one.
        let mut want = req.get().init_block();
        want.set_want_height(true);
        want.set_want_hash(true);
        for _ in 0..5 {
            want = want.init_next_block();
            want.set_want_height(true);
            want.set_want_hash(true);
        }
    }
    let resp = req.send().promise.await?;
    let mut block = resp.get()?.get_block()?;
    loop {
        println!(
            "Height {}: {}",
            block.get_height(),
            display_hash(block.get_hash()?)
        );
        if !block.has_next_block() {
            break;
        }
        block = block.get_next_block()?;
    }

    let back = 1000.min(tip);
    let ancestor_height = tip - back;
    println!("\n== Find the ancestor {back} blocks below the tip (findAncestorByHeight)");
    let mut req = stable.find_ancestor_by_height_request();
    req.get().set_block_hash(&tip_hash);
    req.get().set_ancestor_height(ancestor_height);
    {
        let mut want = req.get().init_ancestor();
        want.set_want_hash(true);
        want.set_want_time(true);
        want.set_want_locator(true);
    }
    let resp = req.send().promise.await?;
    let results = resp.get()?;
    let ancestor = results.get_ancestor()?;
    let ancestor_hash = ancestor.get_hash()?.to_vec();
    let ancestor_time = ancestor.get_time();
    let ancestor_locator = ancestor.get_locator()?.to_vec();
    println!(
        "Found: {} | height {ancestor_height}: {} | time {ancestor_time}",
        results.get_result(),
        display_hash(&ancestor_hash)
    );
    let expected = block_hash(chain, ancestor_height).await?;
    println!(
        "Matches getBlockHash({ancestor_height}): {}",
        expected == ancestor_hash
    );

    println!("\n== Check that block is an ancestor of the tip (findAncestorByHash)");
    let mut req = stable.find_ancestor_by_hash_request();
    req.get().set_block_hash(&tip_hash);
    req.get().set_ancestor_hash(&ancestor_hash);
    req.get().init_ancestor().set_want_height(true);
    let resp = req.send().promise.await?;
    let results = resp.get()?;
    println!(
        "Is ancestor: {} | reported height {}",
        results.get_result(),
        results.get_ancestor()?.get_height()
    );

    println!("\n== Check the tip is not an ancestor of that block (findAncestorByHash)");
    let mut req = stable.find_ancestor_by_hash_request();
    req.get().set_block_hash(&ancestor_hash);
    req.get().set_ancestor_hash(&tip_hash);
    let resp = req.send().promise.await?;
    println!("Is ancestor: {}", resp.get()?.get_result());

    println!("\n== Find the common ancestor of the tip and that block (findCommonAncestor)");
    let mut req = stable.find_common_ancestor_request();
    req.get().set_block_hash1(&tip_hash);
    req.get().set_block_hash2(&ancestor_hash);
    req.get().init_ancestor().set_want_height(true);
    req.get().init_block1().set_want_height(true);
    req.get().init_block2().set_want_height(true);
    let resp = req.send().promise.await?;
    let results = resp.get()?;
    println!(
        "Found: {} | common ancestor height {} | block1 height {} | block2 height {}",
        results.get_result(),
        results.get_ancestor()?.get_height(),
        results.get_block1()?.get_height(),
        results.get_block2()?.get_height()
    );

    println!("\n== Find the fork point of that block's locator (findLocatorFork)");
    let mut req = chain.find_locator_fork_request();
    req.get().set_locator(&ancestor_locator);
    let resp = req.send().promise.await?;
    let results = resp.get()?;
    if results.get_has_result() {
        println!(
            "Locator forks from the active chain at height {}",
            results.get_result()
        );
    } else {
        println!("Locator has no fork point in the active chain");
    }

    println!("\n== Find the first block at or after a time (findFirstBlockWithTimeAndHeight)");
    let mut req = stable.find_first_block_with_time_and_height_request();
    req.get().set_min_time(ancestor_time);
    req.get().set_min_height(0);
    {
        let mut want = req.get().init_block();
        want.set_want_height(true);
        want.set_want_hash(true);
        want.set_want_time(true);
    }
    let resp = req.send().promise.await?;
    let results = resp.get()?;
    let block = results.get_block()?;
    println!(
        "Found: {} | first block with time >= {ancestor_time} is height {}: {} (time {})",
        results.get_result(),
        block.get_height(),
        display_hash(block.get_hash()?),
        block.get_time()
    );

    println!("\n== Look up an unknown block hash (findBlock)");
    let mut req = stable.find_block_request();
    req.get().set_hash(&[0xffu8; 32]);
    req.get().init_block().set_want_height(true);
    let resp = req.send().promise.await?;
    let results = resp.get()?;
    println!(
        "Found: {} | block.found {}",
        results.get_result(),
        results.get_block()?.get_found()
    );

    println!("\n== Check block data availability (haveBlockOnDisk, hasBlocks)");
    for height in [0, ancestor_height, tip] {
        let mut req = chain.have_block_on_disk_request();
        req.get().set_height(height);
        let resp = req.send().promise.await?;
        println!("Block {height} on disk: {}", resp.get()?.get_result());
    }
    let mut req = chain.has_blocks_request();
    req.get().set_block_hash(&tip_hash);
    req.get().set_min_height(ancestor_height);
    req.get().set_has_max_height(false);
    let resp = req.send().promise.await?;
    println!(
        "All blocks from {ancestor_height} to the tip available: {}",
        resp.get()?.get_result()
    );

    Ok(())
}

/// Notification kinds forwarded from the logger to the main task.
#[derive(Debug, PartialEq)]
enum Event {
    BlockConnected(i32),
    TransactionAdded,
    Destroyed,
    Other,
}

/// `ChainNotifications` server that prints every notification and forwards a
/// summary to the main task so it can decide when to stop.
struct NotificationLogger {
    label: &'static str,
    events: mpsc::UnboundedSender<Event>,
}

impl NotificationLogger {
    fn new(label: &'static str) -> (Self, mpsc::UnboundedReceiver<Event>) {
        let (events, rx) = mpsc::unbounded_channel();
        (Self { label, events }, rx)
    }

    fn emit(&self, event: Event) {
        let _ = self.events.send(event);
    }

    fn describe_tx(&self, raw: &[u8]) -> String {
        match decode_from_slice::<Transaction>(raw) {
            Ok(tx) => format!("txid {:x} ({} bytes)", tx.compute_txid(), raw.len()),
            Err(e) => format!("undecodable tx ({} bytes): {e:?}", raw.len()),
        }
    }

    fn describe_block(block: block_info::Reader) -> Result<String, capnp::Error> {
        let prev = if block.has_prev_hash() {
            display_hash(block.get_prev_hash()?)
        } else {
            "none".to_owned()
        };
        let data = if block.has_data() {
            let data = block.get_data()?;
            format!("{} bytes, {} txs", data.len(), tx_count(data))
        } else {
            "no data".to_owned()
        };
        Ok(format!(
            "height {} {} | prev {prev} | file {} pos {} | max time {} | {data} | undo data {}",
            block.get_height(),
            display_hash(block.get_hash()?),
            block.get_file_number(),
            block.get_data_pos(),
            block.get_chain_time_max(),
            block.has_undo_data()
        ))
    }
}

impl chain_notifications::Server for NotificationLogger {
    async fn destroy(
        self: Rc<Self>,
        _params: chain_notifications::DestroyParams,
        _results: chain_notifications::DestroyResults,
    ) -> Result<(), capnp::Error> {
        println!("  [{}] destroy", self.label);
        self.emit(Event::Destroyed);
        Ok(())
    }

    async fn transaction_added_to_mempool(
        self: Rc<Self>,
        params: chain_notifications::TransactionAddedToMempoolParams,
        _results: chain_notifications::TransactionAddedToMempoolResults,
    ) -> Result<(), capnp::Error> {
        let tx = params.get()?.get_tx()?;
        println!(
            "  [{}] transactionAddedToMempool: {}",
            self.label,
            self.describe_tx(tx)
        );
        self.emit(Event::TransactionAdded);
        Ok(())
    }

    async fn transaction_removed_from_mempool(
        self: Rc<Self>,
        params: chain_notifications::TransactionRemovedFromMempoolParams,
        _results: chain_notifications::TransactionRemovedFromMempoolResults,
    ) -> Result<(), capnp::Error> {
        let params = params.get()?;
        // MemPoolRemovalReason in Bitcoin Core's kernel/mempool_removal_reason.h
        let reason = match params.get_reason() {
            0 => "expiry",
            1 => "size limit",
            2 => "reorg",
            3 => "block",
            4 => "conflict",
            5 => "replaced",
            _ => "unknown",
        };
        println!(
            "  [{}] transactionRemovedFromMempool ({reason}): {}",
            self.label,
            self.describe_tx(params.get_tx()?)
        );
        self.emit(Event::Other);
        Ok(())
    }

    async fn block_connected(
        self: Rc<Self>,
        params: chain_notifications::BlockConnectedParams,
        _results: chain_notifications::BlockConnectedResults,
    ) -> Result<(), capnp::Error> {
        let params = params.get()?;
        let role = params.get_role()?;
        let block = params.get_block()?;
        println!(
            "  [{}] blockConnected (validated {}, historical {}): {}",
            self.label,
            role.get_validated(),
            role.get_historical(),
            Self::describe_block(block)?
        );
        self.emit(Event::BlockConnected(block.get_height()));
        Ok(())
    }

    async fn block_disconnected(
        self: Rc<Self>,
        params: chain_notifications::BlockDisconnectedParams,
        _results: chain_notifications::BlockDisconnectedResults,
    ) -> Result<(), capnp::Error> {
        let block = params.get()?.get_block()?;
        println!(
            "  [{}] blockDisconnected: {}",
            self.label,
            Self::describe_block(block)?
        );
        self.emit(Event::Other);
        Ok(())
    }

    async fn updated_block_tip(
        self: Rc<Self>,
        _params: chain_notifications::UpdatedBlockTipParams,
        _results: chain_notifications::UpdatedBlockTipResults,
    ) -> Result<(), capnp::Error> {
        println!("  [{}] updatedBlockTip", self.label);
        self.emit(Event::Other);
        Ok(())
    }

    async fn chain_state_flushed(
        self: Rc<Self>,
        params: chain_notifications::ChainStateFlushedParams,
        _results: chain_notifications::ChainStateFlushedResults,
    ) -> Result<(), capnp::Error> {
        let params = params.get()?;
        let role = params.get_role()?;
        // A serialized CBlockLocator is a 4-byte version, a compact size count
        // and the hashes, starting with the flushed tip.
        let locator = params.get_locator()?;
        let tip = locator
            .get(5..37)
            .map(display_hash)
            .unwrap_or_else(|| "none".to_owned());
        println!(
            "  [{}] chainStateFlushed (validated {}, historical {}): locator tip {tip}",
            self.label,
            role.get_validated(),
            role.get_historical()
        );
        self.emit(Event::Other);
        Ok(())
    }
}

/// Register for notifications, follow the chain for a few blocks, then shut
/// down cleanly.
async fn notifications(chain: &unstable_chain::Client) -> Result<(), Error> {
    println!("\n#### Notifications");

    println!("\n== Replay the current mempool (requestMempoolTransactions)");
    let (logger, mut mempool_rx) = NotificationLogger::new("mempool");
    let mut req = chain.request_mempool_transactions_request();
    req.get()
        .set_notifications(capnp_rpc::new_client::<chain_notifications::Client, _>(
            logger,
        ));
    req.send().promise.await?;
    // The call returns after every transactionAddedToMempool call it made has
    // completed, so everything is already in the channel.
    let mut replayed = 0;
    while let Ok(event) = mempool_rx.try_recv() {
        if event == Event::TransactionAdded {
            replayed += 1;
        }
    }
    println!("Replayed {replayed} mempool transactions");

    println!("\n== Register a notification handler (handleNotifications)");
    let (logger, mut rx) = NotificationLogger::new("live");
    let mut req = chain.handle_notifications_request();
    req.get()
        .set_notifications(capnp_rpc::new_client::<chain_notifications::Client, _>(
            logger,
        ));
    let resp = req.send().promise.await?;
    let handler = resp.get()?.get_result()?;
    println!("Registered");

    println!("\n== Wait for a blockConnected notification (up to 2 minutes)");
    let mut other = 0;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
    loop {
        match tokio::time::timeout_at(deadline, rx.recv()).await {
            Ok(Some(Event::BlockConnected(height))) => {
                println!("Saw blockConnected at height {height}, plus {other} other notifications");
                break;
            }
            Ok(Some(_)) => other += 1,
            Ok(None) => return Err("notification channel closed".into()),
            Err(_) => {
                println!("Timed out; is the node still syncing or receiving blocks?");
                break;
            }
        }
    }

    println!(
        "\n== Sync with the notification queue if the tip moved (waitForNotificationsIfTipChanged)"
    );
    let tip = tip_height(chain).await?;
    let tip_hash = block_hash(chain, tip).await?;
    println!("Passing current tip {tip} {}", display_hash(&tip_hash));
    let mut req = chain.wait_for_notifications_if_tip_changed_request();
    req.get().set_old_tip(&tip_hash);
    req.send().promise.await?;
    println!("Returned (immediately if the tip was still {tip})");

    println!("\n== Unregister the handler (Handler.disconnect)");
    handler.disconnect_request().send().promise.await?;
    println!("Disconnected");

    // Notifications are queued and delivered asynchronously. Draining the
    // queue before closing the connection avoids the node calling into a
    // client that has gone away.
    println!("\n== Drain pending notifications (waitForNotifications)");
    chain
        .wait_for_notifications_request()
        .send()
        .promise
        .await?;
    let mut later = 0;
    while let Ok(event) = rx.try_recv() {
        if event != Event::Destroyed {
            later += 1;
        }
    }
    println!("{later} more notifications were delivered after the wait loop ended");

    println!("\n== Confirm nothing arrives after disconnecting (2 second wait)");
    match tokio::time::timeout(Duration::from_secs(2), rx.recv()).await {
        Ok(Some(event)) => println!("Unexpected notification after disconnect: {event:?}"),
        Ok(None) => println!("Notification server released; no more notifications"),
        Err(_) => println!("No notifications received"),
    }

    println!("\n== Release the handler (Handler.destroy)");
    handler.destroy_request().send().promise.await?;
    println!("Destroyed");

    Ok(())
}

/// A structurally valid transaction spending a nonexistent output, so it can
/// never be accepted or relayed.
fn unfunded_tx() -> Vec<u8> {
    let mut tx = Vec::new();
    tx.extend_from_slice(&2u32.to_le_bytes()); // version
    tx.push(1); // input count
    tx.extend_from_slice(&[0x11; 32]); // prevout txid
    tx.extend_from_slice(&0u32.to_le_bytes()); // prevout index
    tx.push(0); // empty scriptSig
    tx.extend_from_slice(&0xffff_ffffu32.to_le_bytes()); // sequence
    tx.push(1); // output count
    tx.extend_from_slice(&1000i64.to_le_bytes()); // value
    tx.extend_from_slice(&[1, 0x6a]); // OP_RETURN scriptPubKey
    tx.extend_from_slice(&0u32.to_le_bytes()); // locktime
    tx
}

/// Serialize a CFeeRate from its fee and size fields.
fn fee_rate(fee: i64, size: i32) -> Vec<u8> {
    let mut bytes = fee.to_le_bytes().to_vec();
    bytes.extend_from_slice(&size.to_le_bytes());
    bytes
}

/// Serialize a COutPoint.
fn outpoint(txid_byte: u8, index: u32) -> Vec<u8> {
    let mut bytes = vec![txid_byte; 32];
    bytes.extend_from_slice(&index.to_le_bytes());
    bytes
}

/// Run one junk call, print its outcome, and check the node still answers.
/// Returns an error if the node has gone away, so later cases are skipped.
async fn junk_case<F>(chain: &unstable_chain::Client, name: &str, call: F) -> Result<(), Error>
where
    F: std::future::Future<Output = Result<String, Error>>,
{
    println!("{name}");
    match call.await {
        Ok(outcome) => println!("  -> {outcome}"),
        Err(e) => println!("  -> error: {e}"),
    }
    let alive = tokio::time::timeout(
        Duration::from_secs(5),
        chain.get_height_request().send().promise,
    )
    .await;
    match alive {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(e)) => Err(format!("node unreachable after {name:?}: {e}").into()),
        Err(_) => Err(format!("node stopped answering after {name:?}").into()),
    }
}

async fn is_in_mempool(chain: &unstable_chain::Client, txid: &[u8]) -> Result<String, Error> {
    let mut req = chain.is_in_mempool_request();
    req.get().set_txid(txid);
    let resp = req.send().promise.await?;
    Ok(format!("isInMempool = {}", resp.get()?.get_result()))
}

async fn has_descendants(chain: &unstable_chain::Client, txid: &[u8]) -> Result<String, Error> {
    let mut req = chain.has_descendants_in_mempool_request();
    req.get().set_txid(txid);
    let resp = req.send().promise.await?;
    Ok(format!(
        "hasDescendantsInMempool = {}",
        resp.get()?.get_result()
    ))
}

async fn is_rbf_opt_in(chain: &unstable_chain::Client, tx: &[u8]) -> Result<String, Error> {
    let mut req = chain.is_r_b_f_opt_in_request();
    req.get().set_tx(tx);
    let resp = req.send().promise.await?;
    // RBFTransactionState: 0 unknown, 1 replaceable (BIP125), 2 final
    Ok(format!("isRBFOptIn = {}", resp.get()?.get_result()))
}

async fn check_chain_limits(chain: &unstable_chain::Client, tx: &[u8]) -> Result<String, Error> {
    let mut req = chain.check_chain_limits_request();
    req.get().set_tx(tx);
    let resp = req.send().promise.await?;
    let result = resp.get()?.get_result()?;
    if result.has_error() {
        let message = result.get_error()?.get_original()?.to_string()?;
        Ok(format!("checkChainLimits error: {message:?}"))
    } else {
        Ok("checkChainLimits ok".to_owned())
    }
}

async fn individual_bump_fees(
    chain: &unstable_chain::Client,
    outpoints: &[Vec<u8>],
    feerate: &[u8],
) -> Result<String, Error> {
    let mut req = chain.calculate_individual_bump_fees_request();
    {
        let mut list = req.get().init_outpoints(outpoints.len() as u32);
        for (i, o) in outpoints.iter().enumerate() {
            list.set(i as u32, o);
        }
    }
    req.get().set_target_feerate(feerate);
    let resp = req.send().promise.await?;
    let fees = resp
        .get()?
        .get_result()?
        .iter()
        .map(|pair| Ok((pair.get_key()?.len(), pair.get_value())))
        .collect::<Result<Vec<_>, Error>>()?;
    Ok(format!(
        "calculateIndividualBumpFees = {fees:?} (outpoint length, fee)"
    ))
}

async fn combined_bump_fee(
    chain: &unstable_chain::Client,
    outpoints: &[Vec<u8>],
    feerate: &[u8],
) -> Result<String, Error> {
    let mut req = chain.calculate_combined_bump_fee_request();
    {
        let mut list = req.get().init_outpoints(outpoints.len() as u32);
        for (i, o) in outpoints.iter().enumerate() {
            list.set(i as u32, o);
        }
    }
    req.get().set_target_feerate(feerate);
    let resp = req.send().promise.await?;
    let results = resp.get()?;
    Ok(format!(
        "calculateCombinedBumpFee = {:?}",
        results.get_has_result().then(|| results.get_result())
    ))
}

async fn find_coins(
    chain: &unstable_chain::Client,
    coins: &[(Vec<u8>, Vec<u8>)],
) -> Result<String, Error> {
    let mut req = chain.find_coins_request();
    {
        let mut list = req.get().init_coins(coins.len() as u32);
        for (i, (key, value)) in coins.iter().enumerate() {
            let mut pair = list.reborrow().get(i as u32);
            pair.set_key(&key[..])?;
            pair.set_value(&value[..])?;
        }
    }
    let resp = req.send().promise.await?;
    let coins = resp
        .get()?
        .get_coins()?
        .iter()
        .map(|pair| Ok((pair.get_key()?.len(), pair.get_value()?.to_vec())))
        .collect::<Result<Vec<_>, Error>>()?;
    Ok(format!("findCoins = {coins:?} (outpoint length, coin)"))
}

async fn broadcast(
    chain: &unstable_chain::Client,
    tx: &[u8],
    max_tx_fee_rate: &[u8],
    method: u8,
) -> Result<String, Error> {
    let mut req = chain.broadcast_transaction_request();
    req.get().set_tx(tx);
    req.get().set_max_tx_fee(0);
    req.get().set_max_tx_fee_rate(max_tx_fee_rate);
    req.get().set_broadcast_method(method);
    let resp = req.send().promise.await?;
    let results = resp.get()?;
    Ok(format!(
        "broadcastTransaction = {}, error {:?}",
        results.get_result(),
        results.get_error()?.to_str()?
    ))
}

/// Call the mempool methods with malformed or nonsensical arguments.
///
/// broadcastTransaction is only called with method 1 (MEMPOOL_NO_BROADCAST)
/// or an invalid method, and with transactions that cannot be valid, so
/// nothing is ever relayed.
async fn mempool_junk(chain: &unstable_chain::Client) -> Result<(), Error> {
    println!("\n#### Mempool methods with junk arguments");

    let tx = unfunded_tx();
    let mut tx_trailing = tx.clone();
    tx_trailing.extend_from_slice(&[0xde, 0xad, 0xbe, 0xef]);
    // Claims 2^32-1 inputs, then ends.
    let tx_huge_count = [2, 0, 0, 0, 0xfe, 0xff, 0xff, 0xff, 0xff];

    println!("\n== isInMempool / hasDescendantsInMempool with odd txids");
    junk_case(
        chain,
        "isInMempool(all zero txid)",
        is_in_mempool(chain, &[0; 32]),
    )
    .await?;
    junk_case(
        chain,
        "isInMempool(all 0xff txid)",
        is_in_mempool(chain, &[0xff; 32]),
    )
    .await?;
    junk_case(
        chain,
        "hasDescendantsInMempool(all zero txid)",
        has_descendants(chain, &[0; 32]),
    )
    .await?;

    junk_case(
        chain,
        "isInMempool(31-byte txid)",
        is_in_mempool(chain, &[0; 31]),
    )
    .await?;
    junk_case(chain, "isInMempool(empty txid)", is_in_mempool(chain, &[])).await?;
    junk_case(
        chain,
        "hasDescendantsInMempool(33-byte txid)",
        has_descendants(chain, &[0; 33]),
    )
    .await?;

    println!("\n== isRBFOptIn / checkChainLimits with junk transactions");
    junk_case(chain, "isRBFOptIn(unfunded tx)", is_rbf_opt_in(chain, &tx)).await?;
    junk_case(
        chain,
        "isRBFOptIn(unfunded tx + 4 trailing bytes)",
        is_rbf_opt_in(chain, &tx_trailing),
    )
    .await?;
    junk_case(chain, "isRBFOptIn(empty)", is_rbf_opt_in(chain, &[])).await?;
    junk_case(
        chain,
        "isRBFOptIn(10 x 0xff)",
        is_rbf_opt_in(chain, &[0xff; 10]),
    )
    .await?;
    junk_case(
        chain,
        "isRBFOptIn(input count 2^32-1, no data)",
        is_rbf_opt_in(chain, &tx_huge_count),
    )
    .await?;
    junk_case(
        chain,
        "checkChainLimits(unfunded tx)",
        check_chain_limits(chain, &tx),
    )
    .await?;

    junk_case(
        chain,
        "checkChainLimits(10 x 0xff)",
        check_chain_limits(chain, &[0xff; 10]),
    )
    .await?;

    println!("\n== calculate*BumpFee(s) with junk outpoints and fee rates");
    let normal_rate = fee_rate(10_000, 1000);
    junk_case(
        chain,
        "calculateIndividualBumpFees([], 10 sat/vB)",
        individual_bump_fees(chain, &[], &normal_rate),
    )
    .await?;
    junk_case(
        chain,
        "calculateIndividualBumpFees([unknown outpoint], 10 sat/vB)",
        individual_bump_fees(chain, &[outpoint(0x22, 0)], &normal_rate),
    )
    .await?;
    junk_case(
        chain,
        "calculateIndividualBumpFees([same outpoint twice], 10 sat/vB)",
        individual_bump_fees(chain, &[outpoint(0x22, 0), outpoint(0x22, 0)], &normal_rate),
    )
    .await?;
    junk_case(
        chain,
        "calculateIndividualBumpFees([10-byte outpoint], 10 sat/vB)",
        individual_bump_fees(chain, &[vec![0x22; 10]], &normal_rate),
    )
    .await?;
    junk_case(
        chain,
        "calculateIndividualBumpFees([outpoint + trailing bytes], 10 sat/vB)",
        individual_bump_fees(
            chain,
            &[[outpoint(0x22, 0), vec![1, 2, 3]].concat()],
            &normal_rate,
        ),
    )
    .await?;
    junk_case(
        chain,
        "calculateIndividualBumpFees([unknown outpoint], empty fee rate)",
        individual_bump_fees(chain, &[outpoint(0x22, 0)], &[]),
    )
    .await?;
    junk_case(
        chain,
        "calculateIndividualBumpFees([unknown outpoint], size 0 fee rate)",
        individual_bump_fees(chain, &[outpoint(0x22, 0)], &fee_rate(1000, 0)),
    )
    .await?;
    junk_case(
        chain,
        "calculateIndividualBumpFees([unknown outpoint], negative fee rate)",
        individual_bump_fees(chain, &[outpoint(0x22, 0)], &fee_rate(-1000, 1000)),
    )
    .await?;
    junk_case(
        chain,
        "calculateCombinedBumpFee([], 10 sat/vB)",
        combined_bump_fee(chain, &[], &normal_rate),
    )
    .await?;
    junk_case(
        chain,
        "calculateCombinedBumpFee([unknown outpoint], size 0 fee rate)",
        combined_bump_fee(chain, &[outpoint(0x22, 0)], &fee_rate(1000, 0)),
    )
    .await?;
    junk_case(
        chain,
        "calculateCombinedBumpFee([unknown outpoint], i64::MAX fee rate)",
        combined_bump_fee(chain, &[outpoint(0x22, 0)], &fee_rate(i64::MAX, 1)),
    )
    .await?;

    println!("\n== findCoins with junk outpoints and coins");
    junk_case(chain, "findCoins([])", find_coins(chain, &[])).await?;
    junk_case(
        chain,
        "findCoins([(unknown outpoint, empty coin)])",
        find_coins(chain, &[(outpoint(0x33, 0), vec![])]),
    )
    .await?;
    junk_case(
        chain,
        "findCoins([(unknown outpoint, junk coin)])",
        find_coins(chain, &[(outpoint(0x33, 0), vec![0xff; 8])]),
    )
    .await?;
    junk_case(
        chain,
        "findCoins([(10-byte outpoint, empty coin)])",
        find_coins(chain, &[(vec![0x33; 10], vec![])]),
    )
    .await?;
    junk_case(
        chain,
        "findCoins([same outpoint twice])",
        find_coins(
            chain,
            &[(outpoint(0x33, 0), vec![]), (outpoint(0x33, 0), vec![])],
        ),
    )
    .await?;

    // A well-formed Coin: height 0, not coinbase, 0 sat, OP_RETURN script.
    let coin = vec![0x00, 0x00, 0x07, 0x6a];
    junk_case(
        chain,
        "findCoins([(unknown outpoint, well-formed coin)])",
        find_coins(chain, &[(outpoint(0x33, 0), coin)]),
    )
    .await?;

    println!("\n== broadcastTransaction with junk (method 1 = MEMPOOL_NO_BROADCAST)");
    let zero_rate = fee_rate(0, 1000);
    junk_case(
        chain,
        "broadcastTransaction(unfunded tx, method 1)",
        broadcast(chain, &tx, &zero_rate, 1),
    )
    .await?;
    junk_case(
        chain,
        "broadcastTransaction(unfunded tx, empty max fee rate, method 1)",
        broadcast(chain, &tx, &[], 1),
    )
    .await?;
    junk_case(
        chain,
        "broadcastTransaction(unfunded tx, size 0 max fee rate, method 1)",
        broadcast(chain, &tx, &fee_rate(1000, 0), 1),
    )
    .await?;
    // Not a TxBroadcast value. Neither switch in BroadcastTransaction handles
    // it, so nothing is submitted or relayed.
    junk_case(
        chain,
        "broadcastTransaction(unfunded tx, method 255)",
        broadcast(chain, &tx, &zero_rate, 255),
    )
    .await?;

    // An empty transaction for a CTransactionRef parameter is read as a null
    // pointer, which checkChainLimits and broadcastTransaction dereference.
    println!("\n== Inputs expected to crash the node");
    // ALLOW_NODE_CRASH=1 runs every case (stopping at the first crash); any
    // other value runs only the cases whose names contain it.
    let filter = std::env::var("ALLOW_NODE_CRASH").ok();
    let wanted = |name: &str| match filter.as_deref() {
        None => false,
        Some("1") => true,
        Some(f) => name.contains(f),
    };
    if filter.is_none() {
        println!("Skipped; set ALLOW_NODE_CRASH=1 (or a case name) to run");
    }
    let name = "checkChainLimits(empty)";
    if wanted(name) {
        junk_case(chain, name, check_chain_limits(chain, &[])).await?;
    }
    let name = "broadcastTransaction(empty tx, method 1)";
    if wanted(name) {
        junk_case(chain, name, broadcast(chain, &[], &fee_rate(0, 1000), 1)).await?;
    }

    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    let path = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "/data1/node.sock".to_owned());
    LocalSet::new().run_until(run(&path)).await
}
