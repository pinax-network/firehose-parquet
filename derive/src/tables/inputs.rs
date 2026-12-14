//! Private, block-aligned inputs. The raw lake stays immutable. During
//! capture the original projections certify both replays, including blocks
//! with zero observations. These checksums detect drift, not forgery.
use std::collections::BTreeMap;
use std::sync::Arc;

use deltalake_core::arrow::array::{
    Array, BinaryArray, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use sha2::{Digest, Sha256};

use super::balances::{self, column, BLOCKS, ERC20, ID, NATIVE, NUMBER, TIME};
use super::{erc_inputs, ColumnType, Derivation, Family, TableSpec, Tier};

pub(crate) static SPEC: TableSpec = TableSpec {
    name: "balance_inputs",
    tier: Tier::Inputs,
    family: Family::Evm,
    decoder_version: 2,
    description: "Private Extended inputs for Parquet balance replay.",
    key: &["block_num"],
    columns: &[
        NUMBER,
        ID,
        TIME,
        column(
            "native_corrections",
            ColumnType::Binary,
            "Extended.balance_changes",
            "Sparse corrections to the raw native reduction.",
        ),
        column(
            "native_digest",
            ColumnType::Binary,
            "Extended",
            "SHA-256 of native inputs and observations.",
        ),
        column(
            "producer_version",
            ColumnType::Long,
            "Extended.ver",
            "Firehose producer version.",
        ),
        column(
            "encoded_length",
            ColumnType::Long,
            "Extended",
            "Original delivered protobuf length in bytes.",
        ),
        column(
            "erc20_frames",
            ColumnType::Binary,
            "Extended.transaction_traces",
            "Projection-specific block and call data.",
        ),
        column(
            "keccak_preimages",
            ColumnType::Binary,
            "Extended.calls.keccak_preimages",
            "Digest of the raw preimages or inline evidence on legacy lakes.",
        ),
        column(
            "erc20_digest",
            ColumnType::Binary,
            "Extended",
            "SHA-256 of ERC-20 inputs and observations.",
        ),
    ],
    driver: BLOCKS,
    lookup: BLOCKS,
    pushdown: &[],
    rules: &["One verified input per Extended block, including empty blocks."],
    rejects: &[],
    derivation: Derivation::BalanceInputs,
};

type Native = BTreeMap<String, String>;
type Corrections = BTreeMap<String, Option<String>>;

#[derive(Clone, Copy)]
pub(crate) struct Block<'a> {
    pub chain: &'a str,
    pub number: i64,
    pub id: &'a str,
    pub micros: i64,
}

fn field(hash: &mut Sha256, value: &[u8]) {
    hash.update((value.len() as u64).to_be_bytes());
    hash.update(value);
}

fn native_digest(raw: &Native) -> [u8; 32] {
    // Check the starting observations too. An upsert correction could
    // otherwise hide a changed or missing original balance.
    let mut hash = Sha256::new();
    for (account, amount) in raw {
        field(&mut hash, account.as_bytes());
        field(&mut hash, amount.as_bytes());
    }
    hash.finalize().into()
}

impl Block<'_> {
    fn digest(self, spec: &TableSpec, inputs: &[&[u8]], batch: &RecordBatch) -> [u8; 32] {
        let mut hash = Sha256::new();
        hash.update(SPEC.decoder_version.to_be_bytes());
        field(&mut hash, spec.name.as_bytes());
        field(&mut hash, self.chain.as_bytes());
        hash.update(self.number.to_be_bytes());
        field(&mut hash, self.id.as_bytes());
        hash.update(self.micros.to_be_bytes());
        for value in inputs {
            field(&mut hash, value);
        }
        hash.update((batch.num_rows() as u64).to_be_bytes());
        // Every remaining column is ordered, non-null canonical text.
        for column in &batch.columns()[3..] {
            let values = column.as_any().downcast_ref::<StringArray>().unwrap();
            for i in 0..batch.num_rows() {
                field(&mut hash, values.value(i).as_bytes());
            }
        }
        hash.finalize().into()
    }

    pub(crate) fn capture(
        self,
        bytes: &[u8],
        raw: Native,
        keccak: Option<&[erc_inputs::RawPreimage]>,
    ) -> Result<RecordBatch, String> {
        let mut original = balances::project(
            bytes,
            self.chain,
            self.number,
            self.id,
            self.micros,
            &[NATIVE, ERC20],
        )?
        .into_iter();
        let native = original.next().unwrap()?;
        let erc = original.next().unwrap()?;
        let baseline = native_digest(&raw);
        let corrections = corrections(&raw, &native)?;
        let native_digest = self.digest(&NATIVE, &[&baseline, &corrections], &native);
        self.native(raw, &corrections, &native_digest)?;
        let packed = erc_inputs::pack_with_raw(bytes, keccak)?;
        let version = packed.producer_version;
        let len = bytes.len() as i64;
        let digest = self.digest(
            &ERC20,
            &[
                &version.to_be_bytes(),
                &len.to_be_bytes(),
                &packed.frames,
                &packed.preimages,
            ],
            &erc,
        );
        // Prove the compact representation suffices before sealing the date.
        self.erc20(
            version,
            len,
            &packed.frames,
            &packed.preimages,
            &digest,
            keccak,
        )?;
        let binary = |data: &[u8]| Arc::new(BinaryArray::from_vec(vec![data]));
        RecordBatch::try_new(
            SPEC.file_schema(),
            vec![
                Arc::new(Int64Array::from(vec![self.number])),
                Arc::new(StringArray::from(vec![self.id])),
                Arc::new(TimestampMicrosecondArray::from(vec![self.micros]).with_timezone("UTC")),
                binary(&corrections),
                binary(&native_digest),
                Arc::new(Int64Array::from(vec![version])),
                Arc::new(Int64Array::from(vec![len])),
                binary(&packed.frames),
                binary(&packed.preimages),
                binary(&digest),
            ],
        )
        .map_err(|_| format!("cannot encode balance inputs at block {}", self.number))
    }

    pub(crate) fn native(
        self,
        mut raw: Native,
        corrections: &[u8],
        digest: &[u8],
    ) -> Result<RecordBatch, String> {
        let invalid = || format!("native balance replay mismatch at block {}", self.number);
        let baseline = native_digest(&raw);
        if !corrections.is_empty() {
            for (key, value) in
                serde_json::from_slice::<Corrections>(corrections).map_err(|_| invalid())?
            {
                if let Some(amount) = value {
                    raw.insert(key, amount);
                } else if raw.remove(&key).is_none() {
                    return Err(invalid());
                }
            }
        }
        let len = raw.len();
        let batch = RecordBatch::try_new(
            NATIVE.file_schema(),
            vec![
                Arc::new(Int64Array::from_value(self.number, len)),
                Arc::new(StringArray::from_iter_values(std::iter::repeat_n(
                    self.id, len,
                ))),
                Arc::new(
                    TimestampMicrosecondArray::from_value(self.micros, len).with_timezone("UTC"),
                ),
                Arc::new(StringArray::from_iter_values(raw.keys())),
                Arc::new(StringArray::from_iter_values(raw.values())),
            ],
        )
        .map_err(|_| invalid())?;
        if self.digest(&NATIVE, &[&baseline, corrections], &batch) != digest {
            return Err(invalid());
        }
        Ok(batch)
    }

    pub(crate) fn erc20(
        self,
        version: i64,
        len: i64,
        frames: &[u8],
        preimages: &[u8],
        digest: &[u8],
        keccak: Option<&[erc_inputs::RawPreimage]>,
    ) -> Result<RecordBatch, String> {
        let invalid = || format!("ERC-20 balance replay mismatch at block {}", self.number);
        let size = usize::try_from(len)
            .ok()
            .filter(|v| *v > 0)
            .ok_or_else(invalid)?;
        let bytes = erc_inputs::unpack_with_raw(version, frames, preimages, keccak)?;
        let batch = balances::project_sized(
            &bytes,
            size,
            self.chain,
            self.number,
            self.id,
            self.micros,
            &[ERC20],
        )?
        .pop()
        .unwrap()?;
        if self.digest(
            &ERC20,
            &[
                &version.to_be_bytes(),
                &len.to_be_bytes(),
                frames,
                preimages,
            ],
            &batch,
        ) != digest
        {
            return Err(invalid());
        }
        Ok(batch)
    }
}

// Missing rows, excess rows and differing amounts are distinct. In
// particular, a persisted zero is a value and never a removal.
fn corrections(raw: &Native, batch: &RecordBatch) -> Result<Vec<u8>, String> {
    let strings = |name| {
        batch
            .column_by_name(name)
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
    };
    let accounts = strings("address");
    let amounts = strings("amount");
    let mut patch = Corrections::new();
    let mut raw = raw.iter().peekable();
    for i in 0..batch.num_rows() {
        let address = accounts.value(i);
        let amount = amounts.value(i);
        // Both inputs are in account order. Only allocate patch entries
        // when the raw reduction and upstream result differ.
        while let Some((extra, _)) = raw.next_if(|(key, _)| key.as_str() < address) {
            patch.insert(extra.clone(), None);
        }
        if raw
            .next_if(|(key, _)| key.as_str() == address)
            .is_none_or(|(_, value)| value != amount)
        {
            patch.insert(address.into(), Some(amount.into()));
        }
    }
    patch.extend(raw.map(|(account, _)| (account.clone(), None)));
    if patch.is_empty() {
        return Ok(Vec::new());
    }
    serde_json::to_vec(&patch).map_err(|_| "cannot encode native corrections".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    const BLOCK: Block<'_> = Block {
        chain: "mainnet",
        number: 4,
        id: "block-4",
        micros: 8_000_000,
    };

    #[test]
    fn native_patch_distinguishes_zero_removal_and_absence_and_detects_drift() {
        let account = |n| format!("0x{n:040x}");
        let raw = Native::from([
            (account(1), "12".into()),
            (account(2), "21".into()),
            (account(4), "40".into()),
        ]);
        let expected = RecordBatch::try_new(
            NATIVE.file_schema(),
            vec![
                Arc::new(Int64Array::from_value(BLOCK.number, 3)),
                Arc::new(StringArray::from(vec![BLOCK.id; 3])),
                Arc::new(
                    TimestampMicrosecondArray::from_value(BLOCK.micros, 3).with_timezone("UTC"),
                ),
                Arc::new(StringArray::from_iter_values([
                    account(1),
                    account(3),
                    account(4),
                ])),
                Arc::new(StringArray::from(vec!["0", "3", "40"])),
            ],
        )
        .unwrap();
        let patch = corrections(&raw, &expected).unwrap();
        assert_eq!(
            serde_json::from_slice::<Corrections>(&patch).unwrap(),
            Corrections::from([
                (account(1), Some("0".into())),
                (account(2), None),
                (account(3), Some("3".into())),
            ])
        );
        let digest = BLOCK.digest(&NATIVE, &[&native_digest(&raw), &patch], &expected);
        assert_eq!(
            BLOCK.native(raw.clone(), &patch, &digest).unwrap(),
            expected
        );
        assert!(BLOCK.native(raw.clone(), &[], &digest).is_err());
        assert!(BLOCK.native(raw.clone(), b"invalid", &digest).is_err());
        let wrong_block = Block { number: 5, ..BLOCK };
        assert!(wrong_block.native(raw.clone(), &patch, &digest).is_err());
        let mut changed = raw;
        changed.remove(&account(1));
        assert!(BLOCK.native(changed, &patch, &digest).is_err());
    }

    #[test]
    fn checksums_cover_original_length_and_keccak_data_even_on_an_empty_block() {
        use firehose_protos::eth;
        use prost::Message;
        let original = eth::Block {
            number: 4,
            ver: 5,
            hash: vec![1; 32].into(),
            header: Some(eth::BlockHeader {
                number: 4,
                parent_hash: vec![2; 32].into(),
                state_root: vec![3; 32].into(),
                timestamp: Some(prost_types::Timestamp {
                    seconds: 8,
                    nanos: 0,
                }),
                ..Default::default()
            }),
            ..Default::default()
        }
        .encode_to_vec();
        let block = Block {
            id: &format!("0x{}", "01".repeat(32)),
            ..BLOCK
        };
        let batch = block.capture(&original, Native::new(), None).unwrap();
        let blob = |name| {
            batch
                .column_by_name(name)
                .unwrap()
                .as_any()
                .downcast_ref::<BinaryArray>()
                .unwrap()
                .value(0)
        };
        assert!(blob("native_corrections").is_empty());
        let frames = blob("erc20_frames");
        let digest = blob("erc20_digest");
        let size = original.len() as i64;
        assert_eq!(
            block
                .erc20(5, size, frames, &[], digest, None)
                .unwrap()
                .num_rows(),
            0
        );
        assert!(block.erc20(5, size + 1, frames, &[], digest, None).is_err());
        assert!(block.erc20(5, size, frames, &[7], digest, None).is_err());
        assert!(block.erc20(5, size, frames, &[], &[0; 32], None).is_err());
    }
}
