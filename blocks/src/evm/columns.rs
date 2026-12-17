//! Typed columns for raw EVM execution data.
//! Keep field order, Arrow arrays and flush sizing tied to one declaration.

use arrow::array::{
    ArrayRef, BooleanBuilder, Int32Builder, Int64Builder, ListBuilder, StringBuilder,
    UInt32Builder, UInt64Builder,
};
use arrow::datatypes::{DataType, Field};
use firehose_parquet::encode::{bytes_data_type, BytesColumn, BytesListColumn, EncodeBytes};
use firehose_parquet::traits::{
    est_bool, est_i32, est_i64, est_list_u64, est_str, est_u32, est_u64,
};
use std::sync::Arc;

pub(super) trait Column: Sized {
    fn builder(encoding: &EncodeBytes) -> Self;
    fn data_type(encoding: &EncodeBytes) -> DataType;
    fn finish_array(&mut self) -> ArrayRef;
    fn estimate(&mut self) -> usize;
}

macro_rules! arrow_column {
    ($builder:ty, $data_type:ident, $estimate:ident) => {
        impl Column for $builder {
            fn builder(_: &EncodeBytes) -> Self {
                Self::new()
            }
            fn data_type(_: &EncodeBytes) -> DataType {
                DataType::$data_type
            }
            fn finish_array(&mut self) -> ArrayRef {
                Arc::new(self.finish())
            }
            fn estimate(&mut self) -> usize {
                $estimate(self)
            }
        }
    };
}
arrow_column!(BooleanBuilder, Boolean, est_bool);
arrow_column!(Int32Builder, Int32, est_i32);
arrow_column!(UInt32Builder, UInt32, est_u32);
arrow_column!(Int64Builder, Int64, est_i64);
arrow_column!(UInt64Builder, UInt64, est_u64);
arrow_column!(StringBuilder, Utf8, est_str);

impl Column for ListBuilder<UInt64Builder> {
    fn builder(_: &EncodeBytes) -> Self {
        Self::new(UInt64Builder::new()).with_field(Field::new("element", DataType::UInt64, false))
    }

    fn data_type(_: &EncodeBytes) -> DataType {
        DataType::List(Arc::new(Field::new("element", DataType::UInt64, false)))
    }

    fn finish_array(&mut self) -> ArrayRef {
        Arc::new(self.finish())
    }

    fn estimate(&mut self) -> usize {
        est_list_u64(self)
    }
}

macro_rules! encoded_column {
    ($builder:ty, $data_type:path) => {
        impl Column for $builder {
            fn builder(encoding: &EncodeBytes) -> Self {
                Self::new(encoding)
            }
            fn data_type(encoding: &EncodeBytes) -> DataType {
                $data_type(encoding)
            }
            fn finish_array(&mut self) -> ArrayRef {
                self.finish()
            }
            fn estimate(&mut self) -> usize {
                self.estimated_bytes()
            }
        }
    };
}
encoded_column!(BytesColumn, bytes_data_type);
encoded_column!(BytesListColumn, BytesListColumn::data_type);

/// Declare a group of adjacent Arrow columns. The bool after each builder
/// type is the field's nullability, just as in `Field::new`.
macro_rules! columns {
    ($name:ident { $($field:ident: $ty:ty => $nullable:literal),+ $(,)? }) => {
        pub(super) struct $name {
            encoding: firehose_parquet::encode::EncodeBytes,
            $(pub(super) $field: $ty,)+
        }

        impl $name {
            pub(super) fn new(encoding: &firehose_parquet::encode::EncodeBytes) -> Self {
                use $crate::evm::columns::Column;
                Self {
                    encoding: encoding.clone(),
                    $($field: <$ty as Column>::builder(encoding),)+
                }
            }

            pub(super) fn fields(&self) -> Vec<arrow::datatypes::Field> {
                use $crate::evm::columns::Column;
                vec![$(arrow::datatypes::Field::new(
                    stringify!($field), <$ty as Column>::data_type(&self.encoding), $nullable
                )),+]
            }

            pub(super) fn finish(&mut self) -> Vec<arrow::array::ArrayRef> {
                use $crate::evm::columns::Column;
                vec![$(self.$field.finish_array()),+]
            }

            pub(super) fn estimated_bytes(&mut self) -> usize {
                use $crate::evm::columns::Column;
                0 $(+ self.$field.estimate())+
            }
        }
    };
}
pub(super) use columns;
