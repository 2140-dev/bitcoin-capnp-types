use bitcoin_capnp_types::{
    chain_capnp::{chain_notifications, unstable_chain},
    handler_capnp::handler,
    init_capnp::init,
    mining_capnp,
    proxy_capnp::{thread, thread_map},
};
use bitcoin_primitives::hex;
use capnp_rpc::{RpcSystem, rpc_twoparty_capnp::Side};
use encoding::encode_to_vec;
use std::rc::Rc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::task::LocalSet;

mod util;

use serde_json::{Value, json};
use util::bitcoin_core::{
    connect_unix_stream, destroy_template, make_block_template, make_chain, make_rpc,
    mempool_tx_count, unix_socket_path, with_chain_client, with_init_client, with_mining_client,
    with_rpc_client,
};
use util::bitcoin_core_wallet::{
    bitcoin_test_wallet, create_mempool_self_transfer, ensure_wallet_loaded_and_funded,
    mine_blocks_to_new_address, rpc_call,
};
use util::block::{block_solution, block_with_pow};

struct SubmitOutcome {
    accepted: bool,
    reason: String,
    debug: String,
}

async fn submit_block(mining: &mining_capnp::mining::Client, block: &[u8]) -> SubmitOutcome {
    let mut req = mining.submit_block_request();
    req.get().set_block(block);
    let resp = req.send().promise.await.unwrap();
    let results = resp.get().unwrap();
    SubmitOutcome {
        accepted: results.get_result(),
        reason: results.get_reason().unwrap().to_string().unwrap(),
        debug: results.get_debug().unwrap().to_string().unwrap(),
    }
}

async fn submit_solution(
    template: &mining_capnp::block_template::Client,
    solution: &util::block::BlockSolution,
) -> SubmitOutcome {
    let mut req = template.submit_solution_request();
    {
        let mut params = req.get();
        params.set_version(solution.version);
        params.set_timestamp(solution.timestamp);
        params.set_nonce(solution.nonce);
        params.set_coinbase(&solution.coinbase);
    }
    let resp = req.send().promise.await.unwrap();
    let results = resp.get().unwrap();
    SubmitOutcome {
        accepted: results.get_result(),
        reason: results.get_reason().unwrap().to_string().unwrap(),
        debug: results.get_debug().unwrap().to_string().unwrap(),
    }
}

async fn get_template_block(template: &mining_capnp::block_template::Client) -> Vec<u8> {
    let resp = template.get_block_request().send().promise.await.unwrap();
    resp.get().unwrap().get_result().unwrap().to_vec()
}

#[tokio::test]
#[serial_test::parallel]
async fn integration() {
    with_init_client(|client| async move {
        let echo_client_request = client.make_echo_request().send().promise.await.unwrap();
        let echo_client = echo_client_request.get().unwrap().get_result().unwrap();
        let mut echo_conf = echo_client.echo_request();
        echo_conf.get().set_echo("Hello world");
        let echo_response = echo_conf.send().promise.await.unwrap();
        let text = echo_response
            .get()
            .unwrap()
            .get_result()
            .unwrap()
            .to_string()
            .unwrap();
        assert_eq!("Hello world", text);
    })
    .await;
}

/// Test the RPC interface by calling `uptime`
#[tokio::test]
#[serial_test::parallel]
async fn rpc_query_uptime() {
    with_rpc_client(|_client, rpc| async move {
        let mut execute_rpc_request = rpc.execute_rpc_request();
        let j: Value = json!({
            "jsonrpc": "2.0",
            "id": "test",
            "method": "uptime",
            "params": [],
        });
        execute_rpc_request.get().set_request(j.to_string());
        let exec_rpc_response = execute_rpc_request.send().promise.await.unwrap();
        let result = exec_rpc_response
            .get()
            .unwrap()
            .get_result()
            .unwrap()
            .to_string()
            .unwrap();
        let v: Value = serde_json::from_str(&result)
            .map_err(|e| format!("failed to parse rpc response as JSON: {e}"))
            .unwrap();
        let uptime = v["result"].as_i64().unwrap();
        assert!(uptime >= 0, "Uptime must not be negative");
    })
    .await;
}

/// Invalid JSON in an executeRpc request must be rejected, and the connection
/// should keep working afterwards.
#[tokio::test]
#[serial_test::parallel]
async fn rpc_invalid_json_rejected() {
    with_rpc_client(|_client, rpc| async move {
        let mut invalid_request = rpc.execute_rpc_request();
        invalid_request.get().set_request("invalid json");
        invalid_request.get().set_uri("/");
        let err = match invalid_request.send().promise.await {
            Ok(_) => panic!("invalid JSON should be rejected by the server"),
            Err(e) => e,
        };
        assert!(
            err.to_string().contains("invalid JSON received over IPC"),
            "unexpected error: {err}"
        );

        // The connection still works after the failed call.
        let mut valid_request = rpc.execute_rpc_request();
        let j: Value = json!({
            "jsonrpc": "2.0",
            "id": "test",
            "method": "getblockcount",
            "params": [],
        });
        valid_request.get().set_request(j.to_string());
        valid_request.get().set_uri("/");
        let response = valid_request.send().promise.await.unwrap();
        let result = response
            .get()
            .unwrap()
            .get_result()
            .unwrap()
            .to_string()
            .unwrap();
        let v: Value = serde_json::from_str(&result).unwrap();
        assert!(
            v["result"].as_i64().is_some(),
            "getblockcount should return a number: {v}"
        );
    })
    .await;
}

/// Calling the deprecated makeMiningOld2 (@2) should return an error from the
/// server. Cap'n Proto requires sequential ordinals so this placeholder cannot
/// be removed, but the server intentionally rejects it.
#[tokio::test]
#[serial_test::parallel]
async fn make_mining_old2_rejected() {
    with_init_client(|client| async move {
        let result = client.make_mining_old2_request().send().promise.await;
        assert!(
            result.is_err(),
            "makeMiningOld2 should be rejected by the server"
        );
    })
    .await;
}

/// Check the four mining constants from the capnp schema.
#[test]
#[serial_test::parallel]
fn mining_constants() {
    assert_eq!(mining_capnp::MAX_MONEY, 2_100_000_000_000_000i64);
    const { assert!(mining_capnp::MAX_DOUBLE > 1e300) };
    assert_eq!(mining_capnp::DEFAULT_BLOCK_RESERVED_WEIGHT, 8_000u32);
    assert_eq!(
        mining_capnp::DEFAULT_COINBASE_OUTPUT_MAX_ADDITIONAL_SIGOPS,
        400u32
    );
}

/// isTestChain, isInitialBlockDownload, getTip.
#[tokio::test]
#[serial_test::parallel]
async fn mining_basic_queries() {
    with_mining_client(|_client, mining| async move {
        // isTestChain
        let resp = mining.is_test_chain_request().send().promise.await.unwrap();
        assert!(resp.get().unwrap().get_result(), "regtest is a test chain");

        // isInitialBlockDownload
        let resp = mining
            .is_initial_block_download_request()
            .send()
            .promise
            .await
            .unwrap();
        let _ibd = resp
            .get()
            .expect("isInitialBlockDownload response should decode")
            .get_result();

        // getTip
        let resp = mining.get_tip_request().send().promise.await.unwrap();
        let results = resp.get().unwrap();
        assert!(results.get_has_result(), "node should have a tip");
        let tip = results.get_result().unwrap();
        let tip_hash = tip.get_hash().unwrap();
        assert_eq!(tip_hash.len(), 32, "block hash must be 32 bytes");
        assert!(tip.get_height() >= 0, "height must be non-negative");
    })
    .await;
}

/// waitTipChanged with a short timeout.
#[tokio::test]
// Serialized because this assertion is sensitive to concurrent tip changes.
#[serial_test::serial]
async fn mining_wait_tip_changed() {
    with_mining_client(|_client, mining| async move {
        // Get the current tip first.
        let resp = mining.get_tip_request().send().promise.await.unwrap();
        let results = resp.get().unwrap();
        let tip = results.get_result().unwrap();
        let tip_hash: Vec<u8> = tip.get_hash().unwrap().to_vec();
        let tip_height: i32 = tip.get_height();

        // Wait with a short timeout; no new block should arrive.
        let mut req = mining.wait_tip_changed_request();
        req.get().set_current_tip(&tip_hash);
        req.get().set_timeout(500.0); // 500 ms
        let resp = req.send().promise.await.unwrap();
        let wait_result = resp.get().unwrap().get_result().unwrap();
        assert_eq!(wait_result.get_hash().unwrap().len(), 32);
        assert_eq!(wait_result.get_height(), tip_height);

        // No timeout. Pin a local task on the wait, then interrupt it.
        let mut req = mining.wait_tip_changed_request();
        req.get().set_current_tip(&tip_hash);
        let waiter = tokio::task::spawn_local(req.send().promise);

        // Give the waiter time to block before interrupting.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            !waiter.is_finished(),
            "waitTipChanged returned before interrupt"
        );
        mining
            .interrupt_request()
            .send()
            .promise
            .await
            .expect("interrupt should not fail");

        let joined = tokio::time::timeout(Duration::from_secs(10), waiter)
            .await
            .expect("interrupt should unblock waitTipChanged");
        assert!(
            joined.is_ok_and(|resp| resp.is_ok()),
            "interrupted waitTipChanged should return normally"
        );
    })
    .await;
}

/// createNewBlock + all BlockTemplate read methods: getBlockHeader, getBlock,
/// getTxFees, getTxSigops, getCoinbaseTx, getCoinbaseMerklePath.
#[tokio::test]
#[serial_test::parallel]
async fn mining_block_template_inspection() {
    with_mining_client(|_client, mining| async move {
        let template = make_block_template(&mining).await;

        // getBlockHeader
        let resp = template
            .get_block_header_request()
            .send()
            .promise
            .await
            .unwrap();
        let header = resp.get().unwrap().get_result().unwrap();
        assert_eq!(header.len(), 80, "block header must be 80 bytes");

        // getBlock
        let resp = template.get_block_request().send().promise.await.unwrap();
        let block = resp.get().unwrap().get_result().unwrap();
        assert!(block.len() > 80, "serialized block must be > 80 bytes");

        // getTxFees
        let resp = template.get_tx_fees_request().send().promise.await.unwrap();
        let _fees = resp
            .get()
            .expect("getTxFees response should decode")
            .get_result()
            .expect("getTxFees response should contain fees");

        // getTxSigops
        let resp = template
            .get_tx_sigops_request()
            .send()
            .promise
            .await
            .unwrap();
        let _sigops = resp
            .get()
            .expect("getTxSigops response should decode")
            .get_result()
            .expect("getTxSigops response should contain sigops");

        // getCoinbaseTx — inspect every CoinbaseTx field
        let resp = template
            .get_coinbase_tx_request()
            .send()
            .promise
            .await
            .unwrap();
        let coinbase = resp.get().unwrap().get_result().unwrap();
        let _version: u32 = coinbase.get_version();
        let _sequence: u32 = coinbase.get_sequence();
        let script_sig_prefix = coinbase.get_script_sig_prefix().unwrap();
        assert!(
            !script_sig_prefix.is_empty(),
            "scriptSigPrefix must contain at least the block height"
        );
        let _witness = coinbase
            .get_witness()
            .expect("coinbase witness should decode");
        let reward: i64 = coinbase.get_block_reward_remaining();
        assert!(reward > 0 && reward <= mining_capnp::MAX_MONEY);
        let _required_outputs = coinbase
            .get_required_outputs()
            .expect("coinbase required outputs should decode");
        let _lock_time: u32 = coinbase.get_lock_time();

        // getCoinbaseMerklePath
        let resp = template
            .get_coinbase_merkle_path_request()
            .send()
            .promise
            .await
            .unwrap();
        let _merkle_path = resp
            .get()
            .expect("getCoinbaseMerklePath response should decode")
            .get_result()
            .expect("getCoinbaseMerklePath response should contain a merkle path");

        destroy_template(&template).await;
    })
    .await;
}

/// waitNext (short timeout), waitNext interrupted by interruptWait, submitSolution (garbage), destroy.
#[tokio::test]
// Serialized because submitSolution behavior depends on current chain tip.
#[serial_test::serial]
async fn mining_block_template_lifecycle() {
    with_mining_client(|_client, mining| async move {
        let template = make_block_template(&mining).await;

        // waitNext — short timeout, no new transactions expected.
        let mut req = template.wait_next_request();
        {
            let mut opts = req.get().init_options();
            opts.set_timeout(100.0); // 100 ms
            opts.set_fee_threshold(mining_capnp::MAX_MONEY);
        }
        let resp = req.send().promise.await.unwrap();
        let results = resp.get().expect("waitNext response should decode");
        assert!(
            !results.has_result(),
            "waitNext should time out without a new template"
        );

        // waitNext — no timeout. Pin a local task on the wait, then interrupt it.
        let mut req = template.wait_next_request();
        req.get()
            .init_options()
            .set_fee_threshold(mining_capnp::MAX_MONEY);
        let waiter = tokio::task::spawn_local(req.send().promise);

        // Give the waiter time to block before interrupting.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            !waiter.is_finished(),
            "waitNext returned before interruptWait"
        );
        template
            .interrupt_wait_request()
            .send()
            .promise
            .await
            .expect("interruptWait should not fail");

        let joined = tokio::time::timeout(Duration::from_secs(10), waiter)
            .await
            .expect("interrupWait should unblock waitNext");
        assert!(
            joined.is_ok_and(|resp| resp.is_ok()),
            "interrupted waitNext should return normally"
        );

        // submitSolution — garbage coinbase should be rejected.
        // This mutates the template, so we do it right before destroy.
        let mut req = template.submit_solution_request();
        req.get().set_version(1);
        req.get().set_timestamp(0);
        req.get().set_nonce(0);
        req.get().set_coinbase(&[0u8; 64]);
        let resp = req.send().promise.await.unwrap();
        let submitted = resp.get().unwrap().get_result();
        assert!(!submitted, "garbage solution must not be accepted");

        destroy_template(&template).await;
    })
    .await;
}

/// submitSolution with insufficient PoW should return reason/debug details.
#[tokio::test]
#[serial_test::serial]
async fn mining_block_template_submit_solution_insufficient_pow() {
    with_mining_client(|_client, mining| async move {
        let template = make_block_template(&mining).await;

        let block = get_template_block(&template).await;
        let block = block_with_pow(&block, false);
        let solution = block_solution(&block);

        let outcome = submit_solution(&template, &solution).await;
        assert!(
            !outcome.accepted,
            "solution with insufficient PoW must not be accepted"
        );
        assert_eq!(outcome.reason, "high-hash");
        assert_eq!(outcome.debug, "proof of work failed");

        destroy_template(&template).await;
    })
    .await;
}

/// submitSolution with a solved template block should be accepted.
#[tokio::test]
#[serial_test::serial]
async fn mining_block_template_submit_solution_resolved_and_duplicate() {
    with_mining_client(|_client, mining| async move {
        let template = make_block_template(&mining).await;

        let block = get_template_block(&template).await;
        let block = block_with_pow(&block, true);
        let solution = block_solution(&block);

        let outcome = submit_solution(&template, &solution).await;
        assert!(
            outcome.accepted,
            "solved template solution must be accepted: reason={}, debug={}",
            outcome.reason, outcome.debug
        );
        assert_eq!(outcome.reason, "");
        assert_eq!(outcome.debug, "");

        let outcome = submit_solution(&template, &solution).await;
        assert!(!outcome.accepted, "duplicate solution must not be accepted");
        assert_eq!(outcome.reason, "duplicate");
        assert_eq!(outcome.debug, "");

        destroy_template(&template).await;
    })
    .await;
}

/// submitBlock with insufficient PoW should be rejected.
#[tokio::test]
#[serial_test::serial]
async fn mining_submit_block_insufficient_pow() {
    with_mining_client(|_client, mining| async move {
        let template = make_block_template(&mining).await;

        let block = get_template_block(&template).await;
        let block = block_with_pow(&block, false);

        let outcome = submit_block(&mining, &block).await;
        assert!(
            !outcome.accepted,
            "block with insufficient PoW must not be accepted"
        );
        assert_eq!(outcome.reason, "high-hash");
        assert_eq!(outcome.debug, "proof of work failed");

        destroy_template(&template).await;
    })
    .await;
}

/// submitBlock with invalid contents should be rejected even with sufficient PoW.
#[tokio::test]
#[serial_test::serial]
async fn mining_submit_block_invalid() {
    with_mining_client(|_client, mining| async move {
        let template = make_block_template(&mining).await;

        let block = get_template_block(&template).await;
        let mut block = block_with_pow(&block, true);
        // Corrupt the serialized block after solving its header. This keeps
        // the PoW valid while making the header's Merkle root stale.
        *block
            .last_mut()
            .expect("serialized block must not be empty") ^= 1;

        let outcome = submit_block(&mining, &block).await;
        assert!(
            !outcome.accepted,
            "invalid block with sufficient PoW must not be accepted"
        );
        assert_eq!(outcome.reason, "bad-txnmrklroot");
        assert_eq!(outcome.debug, "hashMerkleRoot mismatch");

        destroy_template(&template).await;
    })
    .await;
}

/// submitBlock with a solved template block should be accepted.
#[tokio::test]
#[serial_test::serial]
async fn mining_submit_block_resolved() {
    with_mining_client(|_client, mining| async move {
        let template = make_block_template(&mining).await;

        let block = get_template_block(&template).await;
        let block = block_with_pow(&block, true);

        let outcome = submit_block(&mining, &block).await;
        assert!(
            outcome.accepted,
            "solved template block must be accepted: reason={}, debug={}",
            outcome.reason, outcome.debug
        );
        assert_eq!(outcome.reason, "");
        assert_eq!(outcome.debug, "");

        destroy_template(&template).await;
    })
    .await;
}

/// submitBlock with a duplicate solved block should be rejected.
#[tokio::test]
#[serial_test::serial]
async fn mining_submit_block_duplicate() {
    with_mining_client(|_client, mining| async move {
        let template = make_block_template(&mining).await;

        let block = get_template_block(&template).await;
        let block = block_with_pow(&block, true);

        let outcome = submit_block(&mining, &block).await;
        assert!(
            outcome.accepted,
            "first solved block submission must be accepted: reason={}, debug={}",
            outcome.reason, outcome.debug
        );
        assert_eq!(outcome.reason, "");
        assert_eq!(outcome.debug, "");

        let outcome = submit_block(&mining, &block).await;
        assert!(!outcome.accepted, "duplicate block must not be accepted");
        assert_eq!(outcome.reason, "duplicate");
        assert_eq!(outcome.debug, "");

        destroy_template(&template).await;
    })
    .await;
}

/// getTransactionsByTxID and getTransactionsByWitnessID with empty lists and
/// with a non-existent txid/wtxid.
#[tokio::test]
// Serialized because this test may mine blocks to recover wallet funding.
#[serial_test::serial]
async fn mining_get_transactions() {
    with_mining_client(|client, mining| async move {
        let rpc = make_rpc(&client).await;
        let wallet = bitcoin_test_wallet();
        ensure_wallet_loaded_and_funded(&rpc, &wallet).await;

        let real_tx = create_mempool_self_transfer(&rpc, &wallet).await;
        let real_txid = real_tx.compute_txid().to_byte_array();
        let real_wtxid = real_tx.compute_wtxid().to_byte_array();
        let real_raw_tx = encode_to_vec(&real_tx);

        // getTransactionsByTxID — empty list should return empty list.
        let mut req = mining.get_transactions_by_tx_i_d_request();
        req.get().init_txids(0);
        let resp = req.send().promise.await.unwrap();
        let results = resp.get().unwrap().get_result().unwrap();
        assert_eq!(
            results.len(),
            0,
            "empty txid list should return empty results"
        );

        // getTransactionsByTxID — return real mempool tx and empty for unknown id.
        let fake_txid = [0x42u8; 32];
        let mut req = mining.get_transactions_by_tx_i_d_request();
        {
            let mut txids = req.get().init_txids(2);
            txids.set(0, &real_txid);
            txids.set(1, &fake_txid);
        }
        let resp = req.send().promise.await.unwrap();
        let results = resp.get().unwrap().get_result().unwrap();
        assert_eq!(
            results.len(),
            2,
            "should return one entry per requested txid, including misses"
        );
        assert_eq!(
            results.get(0).unwrap(),
            real_raw_tx.as_slice(),
            "known txid should return serialized transaction"
        );
        assert!(
            results.get(1).unwrap().is_empty(),
            "non-existent txid should return empty data"
        );

        // getTransactionsByWitnessID — empty list should return empty list.
        let mut req = mining.get_transactions_by_witness_i_d_request();
        req.get().init_wtxids(0);
        let resp = req.send().promise.await.unwrap();
        let results = resp.get().unwrap().get_result().unwrap();
        assert_eq!(
            results.len(),
            0,
            "empty wtxid list should return empty results"
        );

        // getTransactionsByWitnessID — return real mempool tx and empty for unknown id.
        let fake_wtxid = [0x43u8; 32];
        let mut req = mining.get_transactions_by_witness_i_d_request();
        {
            let mut wtxids = req.get().init_wtxids(2);
            wtxids.set(0, &real_wtxid);
            wtxids.set(1, &fake_wtxid);
        }
        let resp = req.send().promise.await.unwrap();
        let results = resp.get().unwrap().get_result().unwrap();
        assert_eq!(
            results.len(),
            2,
            "should return one entry per requested wtxid, including misses"
        );
        assert_eq!(
            results.get(0).unwrap(),
            real_raw_tx.as_slice(),
            "known wtxid should return serialized transaction"
        );
        assert!(
            results.get(1).unwrap().is_empty(),
            "non-existent wtxid should return empty data"
        );
    })
    .await;
}

/// checkBlock with a template block payload.
#[tokio::test]
#[serial_test::parallel]
async fn mining_check_block() {
    with_mining_client(|_client, mining| async move {
        let template = make_block_template(&mining).await;

        let block = get_template_block(&template).await;

        // checkBlock should either error or return a response.
        let mut req = mining.check_block_request();
        req.get().set_block(&block);
        {
            let mut opts = req.get().init_options();
            opts.set_check_merkle_root(true);
            opts.set_check_pow(false);
        }
        let result = req.send().promise.await;
        match result {
            Ok(resp) => {
                let results = resp.get().expect("checkBlock response should decode");
                let _valid = results.get_result();
                let _reason = results
                    .get_reason()
                    .expect("checkBlock response should contain reason");
                let _debug = results
                    .get_debug()
                    .expect("checkBlock response should contain debug");
            }
            Err(_) => {
                // Server may reject validation/deserialization.
            }
        }

        destroy_template(&template).await;
    })
    .await;
}

/// Exercise the `context.thread` dispatch path. Clients may want to use this if they know a call
/// will block for a long time, potentially indefinitely.
#[tokio::test]
#[serial_test::parallel]
async fn echo_with_explicit_thread() {
    let rpc_network = connect_unix_stream(unix_socket_path()).await;
    let mut rpc_system = RpcSystem::new(Box::new(rpc_network), None);
    LocalSet::new()
        .run_until(async move {
            let client: init::Client = rpc_system.bootstrap(Side::Server);
            tokio::task::spawn_local(rpc_system);

            let construct_resp = client
                .construct_request()
                .send()
                .promise
                .await
                .expect("could not create initial request");
            let thread_map: thread_map::Client =
                construct_resp.get().unwrap().get_thread_map().unwrap();
            let thread_resp = thread_map
                .make_thread_request()
                .send()
                .promise
                .await
                .unwrap();
            let thread: thread::Client = thread_resp.get().unwrap().get_result().unwrap();

            let mut make_echo = client.make_echo_request();
            make_echo
                .get()
                .get_context()
                .unwrap()
                .set_thread(thread.clone());
            let echo_resp = make_echo.send().promise.await.unwrap();
            let echo = echo_resp.get().unwrap().get_result().unwrap();

            let mut req = echo.echo_request();
            req.get().get_context().unwrap().set_thread(thread.clone());
            req.get().set_echo("thread-dispatched");
            let resp = req.send().promise.await.unwrap();
            let text = resp
                .get()
                .unwrap()
                .get_result()
                .unwrap()
                .to_string()
                .unwrap();
            assert_eq!("thread-dispatched", text);
        })
        .await;
}

/// Minimal coverage for wallet/mempool helpers added for future mempool tests.
#[tokio::test]
#[serial_test::serial]
async fn wallet_helpers_create_mempool_transaction() {
    let wallet = bitcoin_test_wallet();
    assert!(!wallet.is_empty(), "test wallet name must not be empty");

    with_rpc_client(|_init, rpc| async move {
        ensure_wallet_loaded_and_funded(&rpc, &wallet).await;
        let before = mempool_tx_count(&rpc).await;
        let _tx = create_mempool_self_transfer(&rpc, &wallet).await;
        let after = mempool_tx_count(&rpc).await;
        assert_eq!(
            after,
            before + 1,
            "self-transfer should add one mempool transaction"
        );
    })
    .await;
}

/// Events recorded by the test notification handler.
#[derive(Debug)]
#[allow(dead_code)]
enum ChainEvent {
    BlockConnected {
        height: i32,
        hash: Vec<u8>,
        has_undo_data: bool,
    },
    BlockDisconnected {
        height: i32,
        hash: Vec<u8>,
    },
    TransactionAdded(Vec<u8>),
    TransactionRemoved(Vec<u8>, i32),
    UpdatedBlockTip,
    ChainStateFlushed(Vec<u8>),
    Destroyed,
}

/// Minimal `Chain::Notifications` server that forwards events to a channel.
struct NotificationRecorder {
    tx: mpsc::UnboundedSender<ChainEvent>,
}

impl NotificationRecorder {
    fn record(&self, event: ChainEvent) {
        let _ = self.tx.send(event);
    }
}

impl chain_notifications::Server for NotificationRecorder {
    async fn destroy(
        self: Rc<Self>,
        _params: chain_notifications::DestroyParams,
        _results: chain_notifications::DestroyResults,
    ) -> Result<(), capnp::Error> {
        self.record(ChainEvent::Destroyed);
        Ok(())
    }

    async fn transaction_added_to_mempool(
        self: Rc<Self>,
        params: chain_notifications::TransactionAddedToMempoolParams,
        _results: chain_notifications::TransactionAddedToMempoolResults,
    ) -> Result<(), capnp::Error> {
        let tx = params.get()?.get_tx()?.to_vec();
        self.record(ChainEvent::TransactionAdded(tx));
        Ok(())
    }

    async fn transaction_removed_from_mempool(
        self: Rc<Self>,
        params: chain_notifications::TransactionRemovedFromMempoolParams,
        _results: chain_notifications::TransactionRemovedFromMempoolResults,
    ) -> Result<(), capnp::Error> {
        let params = params.get()?;
        self.record(ChainEvent::TransactionRemoved(
            params.get_tx()?.to_vec(),
            params.get_reason(),
        ));
        Ok(())
    }

    async fn block_connected(
        self: Rc<Self>,
        params: chain_notifications::BlockConnectedParams,
        _results: chain_notifications::BlockConnectedResults,
    ) -> Result<(), capnp::Error> {
        let block = params.get()?.get_block()?;
        self.record(ChainEvent::BlockConnected {
            height: block.get_height(),
            hash: block.get_hash()?.to_vec(),
            has_undo_data: block.has_undo_data(),
        });
        Ok(())
    }

    async fn block_disconnected(
        self: Rc<Self>,
        params: chain_notifications::BlockDisconnectedParams,
        _results: chain_notifications::BlockDisconnectedResults,
    ) -> Result<(), capnp::Error> {
        let block = params.get()?.get_block()?;
        self.record(ChainEvent::BlockDisconnected {
            height: block.get_height(),
            hash: block.get_hash()?.to_vec(),
        });
        Ok(())
    }

    async fn updated_block_tip(
        self: Rc<Self>,
        _params: chain_notifications::UpdatedBlockTipParams,
        _results: chain_notifications::UpdatedBlockTipResults,
    ) -> Result<(), capnp::Error> {
        self.record(ChainEvent::UpdatedBlockTip);
        Ok(())
    }

    async fn chain_state_flushed(
        self: Rc<Self>,
        params: chain_notifications::ChainStateFlushedParams,
        _results: chain_notifications::ChainStateFlushedResults,
    ) -> Result<(), capnp::Error> {
        let params = params.get()?;
        self.record(ChainEvent::ChainStateFlushed(
            params.get_locator()?.to_vec(),
        ));
        Ok(())
    }
}

/// Register a `ChainNotifications` handler and return the handler used to
/// disconnect it along with the stream of recorded events.
async fn register_notifications(
    chain: &unstable_chain::Client,
) -> (handler::Client, mpsc::UnboundedReceiver<ChainEvent>) {
    let (tx, rx) = mpsc::unbounded_channel();
    let notifications: chain_notifications::Client =
        capnp_rpc::new_client(NotificationRecorder { tx });

    let mut req = chain.handle_notifications_request();
    req.get().set_notifications(notifications);
    let resp = req.send().promise.await.unwrap();
    let handler = resp.get().unwrap().get_result().unwrap();
    (handler, rx)
}

/// Wait up to 30 seconds for an event matching `predicate`.
async fn wait_for_event<F>(
    rx: &mut mpsc::UnboundedReceiver<ChainEvent>,
    what: &str,
    predicate: F,
) -> ChainEvent
where
    F: Fn(&ChainEvent) -> bool,
{
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let event = tokio::time::timeout(remaining, rx.recv())
            .await
            .unwrap_or_else(|_| panic!("timed out waiting for {what}"))
            .expect("notification channel closed unexpectedly");
        if predicate(&event) {
            return event;
        }
    }
}

/// Disconnect a notification handler and wait for pending notifications to be
/// processed. Notifications are delivered asynchronously, so tearing down the
/// connection while any are still in flight makes the node call into a
/// disconnected IPC client and abort. `waitForNotifications` drains the
/// validation queue before the connection is closed.
async fn shutdown_notifications(chain: &unstable_chain::Client, handler: handler::Client) {
    handler
        .disconnect_request()
        .send()
        .promise
        .await
        .expect("disconnect should not fail");
    chain
        .wait_for_notifications_request()
        .send()
        .promise
        .await
        .expect("waitForNotifications should not fail");
}

/// Basic Chain queries: getHeight and getBlockHash.
#[tokio::test]
#[serial_test::parallel]
async fn chain_height_and_block_hash() {
    with_chain_client(|init, chain| async move {
        let rpc = make_rpc(&init).await;
        let resp = chain.get_height_request().send().promise.await.unwrap();
        let results = resp.get().unwrap();
        assert!(results.get_has_result(), "regtest chain should have a tip");
        let height = results.get_result();
        assert!(
            height >= 101,
            "bootstrap should have mined blocks, got {height}"
        );

        let expected = rpc_call(&rpc, "getblockcount", json!([]))
            .await
            .as_u64()
            .expect("getblockcount must return a number");
        assert_eq!(
            height, expected as i32,
            "getHeight should match getblockcount"
        );

        let mut req = chain.get_block_hash_request();
        req.get().set_height(height);
        let resp = req.send().promise.await.unwrap();
        let hash = resp.get().unwrap().get_result().unwrap();
        assert_eq!(hash.len(), 32, "block hash must be 32 bytes");

        let mut req = chain.get_block_hash_request();
        req.get().set_height(0);
        let resp = req.send().promise.await.unwrap();
        let genesis = resp.get().unwrap().get_result().unwrap();
        assert_eq!(genesis.len(), 32, "genesis block hash must be 32 bytes");
        assert_ne!(genesis, hash);
    })
    .await;
}

/// The stable Chain interface can look up a block by hash with findBlock.
#[tokio::test]
#[serial_test::parallel]
async fn chain_find_block() {
    with_init_client(|init| async move {
        let chain = make_chain(&init).await;
        let rpc = make_rpc(&init).await;

        let genesis_hash = rpc_call(&rpc, "getblockhash", json!([0])).await;
        let genesis_hash = genesis_hash
            .as_str()
            .expect("getblockhash must return a string");
        let mut hash = hex::decode_to_vec(genesis_hash).unwrap();
        hash.reverse();

        let mut req = chain.find_block_request();
        req.get().set_hash(&hash);
        {
            let mut block = req.get().init_block();
            block.set_want_hash(true);
            block.set_want_height(true);
            block.set_want_in_active_chain(true);
        }
        let resp = req.send().promise.await.unwrap();
        let results = resp.get().unwrap();
        assert!(
            results.get_result(),
            "findBlock should find the genesis block"
        );
        let block = results.get_block().unwrap();
        assert!(block.get_found());
        assert_eq!(block.get_hash().unwrap(), hash.as_slice());
        assert_eq!(block.get_height(), 0);
        assert!(block.get_in_active_chain());

        let mut req = chain.find_block_request();
        req.get().set_hash(&[0u8; 32]);
        req.get().init_block().set_want_height(true);
        let resp = req.send().promise.await.unwrap();
        assert!(
            !resp.get().unwrap().get_result(),
            "findBlock should not find an unknown hash"
        );
    })
    .await;
}

/// Mining a block should deliver a `blockConnected` notification.
#[tokio::test]
#[serial_test::serial]
async fn chain_notifications_block_connected() {
    with_chain_client(|init, chain| async move {
        let rpc = make_rpc(&init).await;
        let (handler, mut rx) = register_notifications(&chain).await;

        let wallet = bitcoin_test_wallet();
        ensure_wallet_loaded_and_funded(&rpc, &wallet).await;
        mine_blocks_to_new_address(&rpc, &wallet, 1)
            .await
            .expect("mining should succeed");

        match wait_for_event(&mut rx, "blockConnected", |e| {
            matches!(e, ChainEvent::BlockConnected { .. })
        })
        .await
        {
            ChainEvent::BlockConnected {
                height,
                hash,
                has_undo_data,
            } => {
                assert!(height > 0, "connected block height should be positive");
                assert_eq!(hash.len(), 32, "block hash must be 32 bytes");
                assert!(
                    !has_undo_data,
                    "chain notifications should not carry undo data"
                );
            }
            other => panic!("unexpected event: {other:?}"),
        }

        shutdown_notifications(&chain, handler).await;
    })
    .await;
}

/// A mempool transaction should deliver a `transactionAddedToMempool`
/// notification carrying the serialized transaction.
#[tokio::test]
#[serial_test::serial]
async fn chain_notifications_transaction_added_to_mempool() {
    with_chain_client(|init, chain| async move {
        let rpc = make_rpc(&init).await;
        let (handler, mut rx) = register_notifications(&chain).await;

        let wallet = bitcoin_test_wallet();
        ensure_wallet_loaded_and_funded(&rpc, &wallet).await;
        let tx = create_mempool_self_transfer(&rpc, &wallet).await;
        let expected = encode_to_vec(&tx);

        // Other tests share this node, so the mempool may already contain (and
        // rebroadcast) unrelated transactions. Wait for the notification that
        // matches the transaction created here.
        match wait_for_event(
            &mut rx,
            "transactionAddedToMempool",
            |e| matches!(e, ChainEvent::TransactionAdded(raw) if *raw == expected),
        )
        .await
        {
            ChainEvent::TransactionAdded(raw) => {
                assert_eq!(
                    raw, expected,
                    "notification should carry the serialized transaction"
                );
            }
            other => panic!("unexpected event: {other:?}"),
        }

        shutdown_notifications(&chain, handler).await;
    })
    .await;
}

/// After disconnecting the notification handler, no further notifications
/// should be delivered.
#[tokio::test]
#[serial_test::serial]
async fn chain_notifications_disconnect() {
    with_chain_client(|init, chain| async move {
        let rpc = make_rpc(&init).await;
        let (handler, mut rx) = register_notifications(&chain).await;

        // Drain any in-flight events from bootstrap before disconnecting.
        while tokio::time::timeout(Duration::from_millis(200), rx.recv())
            .await
            .is_ok()
        {}

        handler
            .disconnect_request()
            .send()
            .promise
            .await
            .expect("disconnect should not fail");
        chain
            .wait_for_notifications_request()
            .send()
            .promise
            .await
            .expect("waitForNotifications should not fail");

        let wallet = bitcoin_test_wallet();
        ensure_wallet_loaded_and_funded(&rpc, &wallet).await;
        mine_blocks_to_new_address(&rpc, &wallet, 1)
            .await
            .expect("mining should succeed");

        let delivered = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                match rx.recv().await {
                    Some(ChainEvent::BlockConnected { .. }) => return true,
                    Some(_) => continue,
                    None => return false,
                }
            }
        })
        .await;

        assert!(
            !matches!(delivered, Ok(true)),
            "blockConnected should not be delivered after disconnect"
        );

        // Drain the queue so the connection is not torn down mid-notification.
        chain
            .wait_for_notifications_request()
            .send()
            .promise
            .await
            .expect("waitForNotifications should not fail");
    })
    .await;
}
