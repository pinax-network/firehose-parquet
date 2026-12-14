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

#[test]
fn shared_raw_maps_are_complete_order_independent_and_cannot_be_replaced_by_inline_data() {
    let mut b = block();
    let mut raw = Vec::new();
    for (i, data) in [vec![], vec![1; 77], vec![2; 64]].into_iter().enumerate() {
        let mut call = eth::Call {
            index: 1,
            ..Default::default()
        };
        let key = record(&mut call, &data);
        b.transaction_traces.push(tx(i as u32, vec![call]));
        raw.push(RawPreimage {
            tx_index: i as u32,
            call_index: 1,
            hash: format!("0x{}", ::hex::encode(key)),
            preimage: format!("0x{}", ::hex::encode(data)),
        });
    }
    let bytes = b.encode_to_vec();
    let p = pack_with_raw(&bytes, Some(&raw)).unwrap();
    assert_eq!(p.preimages.len(), 32);
    raw.reverse();
    let replay = |rows| unpack_with_raw(p.producer_version, &p.frames, &p.preimages, rows);
    let restored = decode(&replay(Some(&raw)).unwrap()).unwrap();
    for (a, b) in restored
        .transaction_traces
        .iter()
        .zip(&b.transaction_traces)
    {
        assert_eq!(a.calls[0].keccak_preimages, b.calls[0].keccak_preimages);
    }
    assert!(replay(None).is_err());
    assert!(replay(Some(&raw[1..])).is_err());
    assert!(pack_with_raw(&bytes, Some(&raw[1..])).is_err());
    let mut invalid = raw.clone();
    invalid[0].call_index = 2;
    assert!(pack_with_raw(&bytes, Some(&invalid)).is_err());
    invalid[0].call_index = 1;
    invalid[0].preimage.push_str("01");
    assert!(replay(Some(&invalid)).is_err());
    assert!(pack_with_raw(&bytes, Some(&invalid)).is_err());
    raw.push(raw[0].clone());
    assert!(pack_with_raw(&bytes, Some(&raw)).is_err());
}

#[test]
fn empty_shared_maps_still_bind_the_lake_inventory() {
    let bytes = block().encode_to_vec();
    let p = pack_with_raw(&bytes, Some(&[])).unwrap();
    assert_eq!(p.preimages.len(), 32);
    assert!(unpack_with_raw(5, &p.frames, &p.preimages, None).is_err());
    assert!(unpack_with_raw(5, &p.frames, &[], Some(&[])).is_err());
}

#[test]
fn inline_preserves_b20_veto_when_no_preimage_votes() {
    let mut c = eth::Call {
        address: [&[0xb2][..], &[0; 10], &[1; 9]].concat().into(),
        storage_changes: vec![eth::StorageChange::default()],
        ..Default::default()
    };
    record(&mut c, &[7]);
    record(&mut c, &[9; 80]);
    let (key, data) = c.keccak_preimages.iter().min().unwrap();
    let expected = (key.clone(), data.clone());
    let mut b = block();
    b.transaction_traces.push(tx(0, vec![c]));
    let packed = pack(&b.encode_to_vec()).unwrap();
    assert!(packed.preimages.is_empty());
    let restored = restore(&packed);
    let call = &restored.transaction_traces[0].calls[0];
    assert!(!call.executed_code);
    assert_eq!(call.keccak_preimages, [expected].into());
    assert!(unpack_with_raw(5, &packed.frames, &[0; 32], Some(&[])).is_err());
}

#[test]
fn legacy_inputs_preserve_transfer_abi_bounds_and_checkpoint_roots() {
    for (selector, len) in [
        ([0xa9, 0x05, 0x9c, 0xbb], 68),
        ([0x23, 0xb8, 0x72, 0xdd], 100),
        ([0x09, 0x5e, 0xa7, 0xb3], 68),
    ] {
        for excess in [0, 8] {
            let mut c = eth::Call {
                executed_code: true,
                status_reverted: true,
                ..Default::default()
            };
            let mut input = selector.to_vec();
            input.resize(len + excess, 1);
            c.input = input.into();
            let key = record(&mut c, &[7; 32]);
            c.storage_changes.push(eth::StorageChange {
                key: vec![7; 32].into(),
                ..Default::default()
            });
            let mut b = block();
            b.transaction_traces.push(tx(1, vec![c]));
            let restored = restore(&pack(&b.encode_to_vec()).unwrap());
            let frame = &restored.transaction_traces[0].calls[0];
            assert_eq!(frame.input.len(), len + usize::from(excess > 0));
            assert!(frame.executed_code && frame.status_reverted);
            assert!(frame.keccak_preimages.contains_key(&::hex::encode(key)));
        }
    }
}
