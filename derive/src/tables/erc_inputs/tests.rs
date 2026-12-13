use super::*;

fn block() -> eth::Block {
    eth::Block {
        ver: 5,
        hash: vec![1; 32].into(),
        header: Some(eth::BlockHeader {
            parent_hash: vec![2; 32].into(),
            state_root: vec![3; 32].into(),
            timestamp: Some(Default::default()),
            mix_hash: vec![4; 32].into(),
            gas_used: 150_000_000,
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn tx(index: u32, calls: Vec<eth::Call>) -> eth::TransactionTrace {
    eth::TransactionTrace {
        index,
        status: SUCCEEDED,
        calls,
        ..Default::default()
    }
}

fn restore(p: &Packed) -> eth::Block {
    let bytes = unpack(p.producer_version, &p.frames, &p.preimages).unwrap();
    eth::Block::decode(bytes.as_slice()).unwrap()
}

fn record(c: &mut eth::Call, data: &[u8]) -> [u8; 32] {
    let key = digest(data);
    c.keccak_preimages
        .insert(::hex::encode(key), ::hex::encode(data));
    key
}

#[test]
fn retained_mainnet_has_the_same_rows_and_smaller_deterministic_inputs() {
    let file = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../blocks/tests/fixtures/evm-mainnet/block.pb");
    let bytes = std::fs::read(file).unwrap();
    let packed = pack(&bytes).unwrap();
    assert!(packed.frames.len() + packed.preimages.len() < bytes.len());
    let replay = unpack(packed.producer_version, &packed.frames, &packed.preimages).unwrap();
    let rows = |input: &[u8]| {
        let decoded = erc20_balances::decode_block(input).unwrap();
        erc20_balances::run_sized(&decoded, bytes.len())
            .unwrap()
            .balances
            .into_iter()
            .map(|b| (b.contract, b.address, b.amount))
            .collect::<Vec<_>>()
    };
    let original = rows(&bytes);
    assert!(!original.is_empty());
    assert_eq!(original, rows(&replay));
    let again = pack(&replay).unwrap();
    assert_eq!(packed.frames, again.frames);
    assert_eq!(packed.preimages, again.preimages);
}

#[test]
fn scoped_maps_keep_nested_veto_and_delegate_reads_without_unrelated_preimages() {
    let mut block = block();
    let mut write = eth::Call::default();
    // A nested mapping's inner word need not itself resemble a holder.
    let inner = record(&mut write, &[9; 64]);
    let mut outer = [0; 64];
    outer[12..32].fill(5);
    outer[32..].copy_from_slice(&inner);
    let slot = record(&mut write, &outer);
    write.storage_changes.push(eth::StorageChange {
        key: slot.to_vec().into(),
        ..Default::default()
    });
    record(&mut write, &[11; 32]);
    record(&mut write, &[12; 64]);
    record(&mut write, &[13; 128]);
    write
        .keccak_preimages
        .insert("0".repeat(64), ::hex::encode(outer));
    let read = eth::Call {
        input: [&BALANCE_OF[..], &[0; 12], &[8; 20]].concat().into(),
        return_data: vec![0; 32].into(),
        ..Default::default()
    };
    let mut delegate = eth::Call {
        index: 1,
        depth: 1,
        state_reverted: true,
        ..Default::default()
    };
    let solady = [&[8; 20][..], &[0; 8], &[1; 4]].concat();
    let key = record(&mut delegate, &solady);
    let mut system = eth::Call::default();
    record(&mut system, &solady);
    block.system_calls.push(system);
    block.transaction_traces = vec![tx(0, vec![write]), tx(1, vec![read, delegate])];
    let p = pack(&block.encode_to_vec()).unwrap();
    assert_eq!(p.preimages.len(), 2 * (5 + 64) + 5 + 32);
    let restored = restore(&p);
    let first = &restored.transaction_traces[0].calls[0].keccak_preimages;
    assert_eq!(first.len(), 2);
    assert!(first.contains_key(&::hex::encode(inner)));
    assert!(first.contains_key(&::hex::encode(slot)));
    let second = &restored.transaction_traces[1].calls;
    assert!(second[0].keccak_preimages.is_empty());
    assert_eq!(
        second[1].keccak_preimages[&::hex::encode(key)],
        ::hex::encode(solady)
    );
    assert!(restored.system_calls[0].keccak_preimages.is_empty());
}

#[test]
fn zero_preimages_preserve_clock_and_cut_inputs() {
    let mut block = block();
    let mut deposit = tx(
        1,
        vec![eth::Call {
            input: [&BALANCE_OF[..], &[1; 100]].concat().into(),
            return_data: vec![5; 80].into(),
            ..Default::default()
        }],
    );
    deposit.r#type = eth::transaction_trace::Type::TrxTypeOptimismDeposit as i32;
    deposit.input = vec![1; 36].into();
    block.transaction_traces = vec![tx(0, vec![eth::Call::default()]), deposit];
    let p = pack(&block.encode_to_vec()).unwrap();
    assert!(p.preimages.is_empty());
    let restored = restore(&p);
    assert_eq!(restored.header, block.header);
    let t = &restored.transaction_traces[1];
    assert_eq!(t.input, block.transaction_traces[1].input);
    assert!(t.calls[0].input.len() > 36);
    assert_eq!(t.calls[0].return_data.len(), 1);
}

#[test]
fn invalid_input_and_malformed_or_unscoped_preimages_fail_closed() {
    let mut b = block();
    b.transaction_traces.push(tx(0, vec![Default::default()]));
    let p = pack(&b.encode_to_vec()).unwrap();
    assert!(pack(&[]).is_err());
    assert!(unpack(4, &p.frames, &[]).is_err());
    assert!(unpack(5, &[255], &[]).is_err());
    for data in [&[0; 1][..], &[0; 5], &[0, 0, 0, 0, 32]] {
        assert!(unpack(5, &p.frames, data).is_err());
    }
    let mut row = [&[0, 0, 0, 0, 64][..], &[0; 64]].concat();
    assert!(unpack(5, &p.frames, &row.repeat(2)).is_err());
    row[3] = 1;
    assert!(unpack(5, &p.frames, &row).is_err());
    record(&mut b.transaction_traces[0].calls[0], &[1; 32]);
    assert!(unpack(5, &b.encode_to_vec(), &[]).is_err());
}
