//! Amazon DynamoDB for Mage's data integration pipelines: the DynamoDB Singer source
//! ([`singer_source`]), over DynamoDB's JSON protocol ([`mage_aws::JsonApi`]); `LOG_BASED`
//! streams read the table's DynamoDB stream ([`log_based`]).

mod log_based;
pub mod singer_source;
pub mod values;

#[cfg(test)]
mod tests;
