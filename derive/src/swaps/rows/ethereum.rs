//! Direction is defined by deployment order. A swap request can specify an
//! output limit, so use the execution amounts even for exact-output swaps.
use super::*;
use deltalake_core::arrow::array::{Array, BooleanArray, StructArray};

impl Row<'_> {
    pub(super) fn directional_amounts(&self, family: Family) -> Result<Amounts> {
        let flag = match family {
            Family::Fluid => self.column::<BooleanArray>("swap0to1")?,
            Family::MaverickV2 => self
                .column::<StructArray>("params")?
                .column_by_name("token_a_in")
                .and_then(|a| a.as_any().downcast_ref::<BooleanArray>())
                .context("missing Maverick token_a_in")?,
            _ => anyhow::bail!("missing direction flag"),
        };
        ensure!(flag.is_valid(self.1), "null swap direction");
        let input = self.text("amount_in")?.to_owned();
        let output = self.text("amount_out")?.to_owned();
        Ok(if flag.value(self.1) {
            Amounts::Unsigned {
                in0: input,
                out1: output,
                in1: "0".into(),
                out0: "0".into(),
            }
        } else {
            Amounts::Unsigned {
                in1: input,
                out0: output,
                in0: "0".into(),
                out1: "0".into(),
            }
        })
    }
}
