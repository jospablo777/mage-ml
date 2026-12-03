//! The SFTP Singer source (`mage-service singer source sftp`): CSV files on an SFTP server,
//! as MageML's tap-sftp read them ([`singer_source`]), with Python's `csv` module rules
//! ([`pycsv`]).

pub mod pycsv;
pub mod singer_source;

#[cfg(test)]
mod tests;
