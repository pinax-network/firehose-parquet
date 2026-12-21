//! All pool families share the same asset list and evidence columns.
//! The creation aliases only apply when the source establishes creation.
use super::*;
use crate::tables::abi::AbiType;
use deltalake_core::arrow::{
    array::{new_null_array, Array, ListArray, ListBuilder},
    datatypes::{DataType, Field},
};

pub(super) const DETAILS: [(&str, ColumnType); 4] = [
    ("assets", ColumnType::Array(&AbiType::Address)),
    ("created_at", ColumnType::Timestamp),
    ("creation_tx_hash", ColumnType::String),
    ("initiator", ColumnType::String),
];
const ALIASES: [(&str, &str); 3] = [
    ("created_at", "timestamp"),
    ("creation_tx_hash", "tx_hash"),
    ("initiator", "tx_from"),
];

impl Plan {
    pub(super) fn evidence(&self) -> &'static str {
        match self.family {
            f if f.managed() => "initialization",
            _ if self.creations.is_empty() => "first_swap",
            Family::Balancer | Family::BalancerV2 | Family::DodoV2 => "registration",
            _ => "creation",
        }
    }

    fn has_creation(&self) -> bool {
        matches!(self.evidence(), "creation" | "initialization")
    }
}

pub(super) struct PoolProjection {
    fields: Projection<{ COMMON.len() + CREATION.len() }>,
    assets: ListBuilder<StringBuilder>,
}

impl PoolProjection {
    pub(super) fn new(capacity: usize) -> Self {
        Self {
            fields: Projection {
                selected: Vec::with_capacity(capacity),
                fields: std::array::from_fn(|_| {
                    StringBuilder::with_capacity(capacity, capacity * 16)
                }),
            },
            assets: ListBuilder::with_capacity(
                StringBuilder::with_capacity(capacity * 2, capacity * 84),
                capacity,
            )
            .with_field(Arc::new(Field::new("element", DataType::Utf8, false))),
        }
    }

    pub(super) fn push(
        &mut self,
        index: usize,
        fields: [&str; COMMON.len() + CREATION.len()],
        assets: &[String],
    ) {
        self.fields.push(index, fields);
        for token in assets {
            self.assets.values().append_value(token);
        }
        self.assets.append(true);
    }

    pub(super) fn finish(
        mut self,
        batch: &RecordBatch,
        schema: SchemaRef,
        plan: &Plan,
    ) -> Result<RecordBatch> {
        let mut arrays = self.fields.arrays(batch)?;
        arrays.push(Arc::new(self.assets.finish()));
        for (_, source) in ALIASES {
            let values = &arrays[schema.index_of(source)?];
            arrays.push(if plan.has_creation() {
                values.clone()
            } else {
                new_null_array(values.data_type(), values.len())
            });
        }
        Ok(RecordBatch::try_new(schema, arrays)?)
    }
}

impl Row<'_> {
    pub(super) fn assets(&self) -> Result<Vec<String>> {
        self.address_list("assets")
    }

    pub(super) fn address_list(&self, field: &str) -> Result<Vec<String>> {
        let values = self.column::<ListArray>(field)?.value(self.1);
        let assets = values
            .as_any()
            .downcast_ref::<StringArray>()
            .context("expected address list")?;
        ensure!(assets.null_count() == 0, "null pool asset");
        Ok((0..assets.len())
            .map(|i| assets.value(i).to_owned())
            .collect())
    }

    pub(super) fn validate_provenance(&self, plan: &Plan, chain: &str, head: i64) -> Result<()> {
        let family = plan.family;
        let block = self.long("block_num")?;
        let version = self.text("version")?;
        ensure!(
            self.text("chain")? == chain
                && self.text("protocol")? == family.protocol()
                && self.text("project")? == family.project()
                && (version == family.version()
                    || (family == Family::Curvefi && version == "cryptoswap"))
                && self.text("evidence")? == plan.evidence()
                && self.long("block_index")? >= 0
                && (plan.start..=head).contains(&block)
                && plan
                    .factories
                    .get(self.text("contract_address")?)
                    .is_some_and(|d| d.from_block <= block),
            "invalid persisted pool provenance"
        );
        for (alias, source) in ALIASES {
            let value = self
                .0
                .column_by_name(alias)
                .context("missing creation alias")?;
            ensure!(
                value.is_valid(self.1) == plan.has_creation(),
                "unexpected {alias} presence"
            );
            if plan.has_creation() {
                let same = if alias == "created_at" {
                    self.column::<TimestampMicrosecondArray>(alias)?
                        .value(self.1)
                        == self
                            .column::<TimestampMicrosecondArray>(source)?
                            .value(self.1)
                } else {
                    self.text(alias)? == self.text(source)?
                };
                ensure!(same, "invalid persisted {alias}");
            }
        }
        Ok(())
    }
}
