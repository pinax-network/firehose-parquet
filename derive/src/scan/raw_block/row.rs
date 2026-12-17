//! Read by name because projected batches retain the file's column order.

use deltalake_core::arrow::array::{
    Array, BooleanArray, Decimal128Array, Int32Array, Int64Array, ListArray, RecordBatch,
    StringArray, TimestampMicrosecondArray,
};
use firehose_protos::sf::ethereum::r#type::v2 as eth;
use num_bigint::BigUint;
use prost::bytes::Bytes;

type Result<T> = std::result::Result<T, String>;

pub(super) struct Row<'a>(pub &'a RecordBatch, pub usize);

impl<'a> Row<'a> {
    fn array<T: Array + 'static>(&self, key: &str) -> Result<&'a T> {
        self.0
            .column_by_name(key)
            .and_then(|column| column.as_any().downcast_ref::<T>())
            .filter(|column| self.1 < column.len() && !column.is_null(self.1))
            .ok_or_else(|| format!("null, missing or invalid raw v2 column {key}"))
    }

    pub fn null(&self, key: &str) -> Result<bool> {
        self.0
            .column_by_name(key)
            .filter(|column| self.1 < column.len())
            .map(|column| column.is_null(self.1))
            .ok_or_else(|| format!("missing raw v2 column {key}"))
    }

    pub fn string(&self, key: &str) -> Result<&'a str> {
        Ok(self.array::<StringArray>(key)?.value(self.1))
    }

    pub fn time(&self) -> Result<i64> {
        Ok(self
            .array::<TimestampMicrosecondArray>("timestamp")?
            .value(self.1))
    }

    pub fn int(&self, key: &str) -> Result<i32> {
        Ok(self.array::<Int32Array>(key)?.value(self.1))
    }

    pub fn long(&self, key: &str) -> Result<i64> {
        Ok(self.array::<Int64Array>(key)?.value(self.1))
    }

    pub fn unsigned<T: TryFrom<i64>>(&self, key: &str) -> Result<T> {
        T::try_from(self.long(key)?).map_err(|_| format!("out of range {key}"))
    }

    pub fn position(&self, key: &str, expected: usize) -> Result<()> {
        let found: usize = self.unsigned(key)?;
        if found != expected {
            return Err(format!("expected {key} {expected}, found {found}"));
        }
        Ok(())
    }

    pub fn auth_nonce(&self) -> Result<u64> {
        let n = self.array::<Decimal128Array>("nonce")?.value(self.1);
        u64::try_from(n).map_err(|_| "invalid authorization nonce".into())
    }

    pub fn flag(&self, key: &str) -> Result<bool> {
        Ok(self.array::<BooleanArray>(key)?.value(self.1))
    }

    pub fn bytes(&self, key: &str) -> Result<Bytes> {
        decode(self.string(key)?, key)
    }

    pub fn topics(&self) -> Result<Vec<Bytes>> {
        let list = self.array::<ListArray>("topics")?.value(self.1);
        list.as_any()
            .downcast_ref::<StringArray>()
            .ok_or("invalid topic array")?
            .iter()
            .map(|topic| decode(topic.ok_or("null topic")?, "topics"))
            .collect()
    }

    /// Only SetCode boundary detection consumes gas observations. Keep the
    /// original order and repetitions, avoiding a list slice per empty frame.
    pub fn set_code_gas_changes(&self) -> Result<Vec<eth::GasChange>> {
        let list = self.array::<ListArray>("set_code_gas_ordinals")?;
        let offsets = list.value_offsets();
        let values = list
            .values()
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("invalid set_code_gas_ordinals array")?;
        (offsets[self.1] as usize..offsets[self.1 + 1] as usize)
            .map(|i| {
                if values.is_null(i) {
                    return Err("null set_code_gas_ordinals element".into());
                }
                Ok(eth::GasChange {
                    ordinal: u64::try_from(values.value(i))
                        .map_err(|_| "negative set_code_gas_ordinals element")?,
                    ..Default::default()
                })
            })
            .collect()
    }

    /// A missing amount and a present zero can both be written as "0".
    /// Restore the presence bit before calling the upstream projector.
    pub fn amount(&self, key: &str, bit: &str) -> Result<Option<eth::BigInt>> {
        let text = self.string(key)?;
        if self.flag(bit)? {
            Ok(Some(integer(text)?))
        } else if text == "0" {
            Ok(None)
        } else {
            Err(format!("inconsistent {key} and {bit}"))
        }
    }

    pub fn optional_amount(&self, key: &str) -> Result<Option<eth::BigInt>> {
        if self.null(key)? {
            Ok(None)
        } else {
            Ok(Some(integer(self.string(key)?)?))
        }
    }
}

fn decode(text: &str, key: &str) -> Result<Bytes> {
    text.strip_prefix("0x")
        .and_then(|hex| hex::decode(hex).ok())
        .map(Bytes::from)
        .ok_or_else(|| format!("invalid hex in {key}"))
}

fn integer(text: &str) -> Result<eth::BigInt> {
    if text == "0" {
        return Ok(eth::BigInt::default());
    }
    if text.len() > 78 || text.starts_with('0') || !text.bytes().all(|b| b.is_ascii_digit()) {
        return Err("invalid uint256 decimal".into());
    }
    let bytes = BigUint::parse_bytes(text.as_bytes(), 10)
        .filter(|n| n.bits() <= 256)
        .ok_or("invalid uint256 magnitude")?
        .to_bytes_be();
    Ok(eth::BigInt {
        bytes: bytes.into(),
    })
}
