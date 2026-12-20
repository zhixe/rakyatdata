use std::{
    fs::{self, File, Metadata},
    io::Read,
    path::Path,
};

use bytes::Bytes;
use rakyatdata_sources::blood_donations::DecodeLimits;

pub(super) const LIMITS: DecodeLimits = DecodeLimits {
    max_file_bytes: 8 * 1024 * 1024,
    max_footer_bytes: 1024 * 1024,
    max_uncompressed_bytes: 32 * 1024 * 1024,
    max_row_groups: 256,
    max_rows: 200_000,
};

fn check_file(metadata: Metadata) -> Result<(), &'static str> {
    if !metadata.is_file() {
        return Err("input must be a regular file");
    }
    if metadata.len() > LIMITS.max_file_bytes as u64 {
        return Err("input file exceeds the byte limit");
    }
    Ok(())
}

pub(super) fn read_file(path: &Path) -> Result<Bytes, &'static str> {
    check_file(fs::metadata(path).map_err(|_| "could not inspect input file")?)?;
    let file = File::open(path).map_err(|_| "could not open input file")?;
    check_file(file.metadata().map_err(|_| "could not inspect open file")?)?;
    let mut bytes = Vec::new();
    file.take(LIMITS.max_file_bytes as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| "could not read input file")?;
    if bytes.len() > LIMITS.max_file_bytes {
        return Err("input file exceeds the byte limit");
    }
    Ok(Bytes::from(bytes))
}
