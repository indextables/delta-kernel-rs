//! Structural validation of a portable Roaring treemap before it is decoded.
//!
//! The `roaring` decoder sizes its buffers from the counts the input declares and inserts each
//! 32-bit bitmap into a map by its high key. A crafted deletion vector could therefore make it
//! allocate far more than the input holds, or make one bitmap silently replace another. Walking
//! the headers first refuses such input before any buffer is sized from it.
//!
//! The layout is the [Roaring portable format] for 64-bit treemaps: a little-endian `u64` bitmap
//! count, then for each bitmap a little-endian `u32` high key and a portable 32-bit bitmap.
//!
//! [Roaring portable format]: https://github.com/RoaringBitmap/RoaringFormatSpec

use crate::utils::require;
use crate::{KernelError, KernelResult};

/// Size drivers of a validated portable treemap, before deserialization.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PortableTreemapDimensions {
    /// Number of 32-bit bitmaps in the treemap.
    pub high_keys: u64,
    /// Total number of containers across those bitmaps.
    pub containers: u64,
    /// Total encoded length of the container bodies, excluding their descriptions and offsets.
    pub body_bytes: u64,
}

/// A 32-bit bitmap whose header names run containers.
const SERIAL_COOKIE: u32 = 12347;
/// A 32-bit bitmap without run containers.
const SERIAL_COOKIE_NO_RUNCONTAINER: u32 = 12346;
/// Below this many containers, a bitmap with run containers has no offset header.
const NO_OFFSET_THRESHOLD: usize = 4;
/// The most containers a 32-bit bitmap can hold: one per 16-bit high key.
const MAX_CONTAINERS: usize = 1 << 16;
/// Above this cardinality a non-run container is a bitmap container.
const ARRAY_LIMIT: usize = 4096;
/// The byte size of a bitmap container.
const BITMAP_CONTAINER_BYTES: usize = 8192;
/// The fewest bytes one treemap entry can take: a high key and a bitmap cookie with its count.
const MIN_ENTRY_BYTES: usize = 4 + 8;

/// Checks that `bytes` is exactly one well-formed portable treemap, without allocating from the
/// counts it declares.
///
/// Refuses a count larger than the remaining bytes can describe, a bitmap with more than 65,536
/// containers, a high key (of a bitmap, or of a container within one) not strictly greater than
/// the one before, and input left over after the last bitmap.
pub(crate) fn validate_portable_treemap(bytes: &[u8]) -> KernelResult<PortableTreemapDimensions> {
    let mut reader = Reader { bytes, at: 0 };
    let count = reader.u64()?;
    require!(
        count <= (reader.remaining() / MIN_ENTRY_BYTES) as u64,
        invalid(format!(
            "declares {count} bitmaps in {} bytes",
            reader.remaining()
        ))
    );
    let mut previous_key: Option<u32> = None;
    let mut dimensions = PortableTreemapDimensions {
        high_keys: count,
        containers: 0,
        body_bytes: 0,
    };
    for _ in 0..count {
        let key = reader.u32()?;
        require!(
            previous_key.is_none_or(|previous| key > previous),
            invalid(format!("bitmap high key {key} does not increase"))
        );
        previous_key = Some(key);
        let (containers, body_bytes) = validate_bitmap(&mut reader)?;
        dimensions.containers += containers as u64;
        dimensions.body_bytes += body_bytes as u64;
    }
    require!(
        reader.remaining() == 0,
        invalid(format!(
            "{} bytes follow the last bitmap",
            reader.remaining()
        ))
    );
    Ok(dimensions)
}

/// Walks one portable 32-bit bitmap.
fn validate_bitmap(reader: &mut Reader<'_>) -> KernelResult<(usize, usize)> {
    let cookie = reader.u32()?;
    let (containers, run_flags, has_offsets) = if cookie & 0xFFFF == SERIAL_COOKIE {
        let containers = (cookie >> 16) as usize + 1;
        let flags = reader.take(containers.div_ceil(8))?;
        (containers, Some(flags), containers >= NO_OFFSET_THRESHOLD)
    } else if cookie == SERIAL_COOKIE_NO_RUNCONTAINER {
        (reader.u32()? as usize, None, true)
    } else {
        return Err(invalid(format!("unknown bitmap cookie {cookie}")));
    };
    require!(
        containers <= MAX_CONTAINERS,
        invalid(format!("declares {containers} containers"))
    );
    // Each container needs a 4-byte description and, with offsets, a 4-byte offset.
    let header_bytes = containers * if has_offsets { 8 } else { 4 };
    require!(
        header_bytes <= reader.remaining(),
        invalid(format!(
            "declares {containers} containers in {} bytes",
            reader.remaining()
        ))
    );
    let descriptions = reader.take(containers * 4)?;
    if has_offsets {
        reader.take(containers * 4)?;
    }
    let body_start = reader.at;
    let mut previous_key: Option<u16> = None;
    for (index, description) in descriptions.as_chunks::<4>().0.iter().enumerate() {
        let key = u16::from_le_bytes([description[0], description[1]]);
        let cardinality = u16::from_le_bytes([description[2], description[3]]) as usize + 1;
        require!(
            previous_key.is_none_or(|previous| key > previous),
            invalid(format!("container key {key} does not increase"))
        );
        previous_key = Some(key);
        let is_run = run_flags.is_some_and(|flags| flags[index / 8] & (1 << (index % 8)) != 0);
        if is_run {
            let runs = reader.u16()? as usize;
            reader.take(runs * 4)?;
        } else if cardinality > ARRAY_LIMIT {
            reader.take(BITMAP_CONTAINER_BYTES)?;
        } else {
            reader.take(cardinality * 2)?;
        }
    }
    Ok((containers, reader.at - body_start))
}

struct Reader<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn remaining(&self) -> usize {
        self.bytes.len() - self.at
    }

    fn take(&mut self, len: usize) -> KernelResult<&'a [u8]> {
        require!(
            len <= self.remaining(),
            invalid(format!(
                "needs {len} bytes at offset {}, {} remain",
                self.at,
                self.remaining()
            ))
        );
        let slice = &self.bytes[self.at..self.at + len];
        self.at += len;
        Ok(slice)
    }

    fn u16(&mut self) -> KernelResult<u16> {
        let bytes = self.take(2)?;
        Ok(u16::from_le_bytes([bytes[0], bytes[1]]))
    }

    fn u32(&mut self) -> KernelResult<u32> {
        let bytes = self.take(4)?;
        Ok(u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    }

    fn u64(&mut self) -> KernelResult<u64> {
        let bytes = self.take(8)?;
        let mut array = [0; 8];
        array.copy_from_slice(bytes);
        Ok(u64::from_le_bytes(array))
    }
}

fn invalid(reason: String) -> KernelError {
    KernelError::DeletionVector(format!("malformed deletion vector bitmap: {reason}"))
}

#[cfg(test)]
mod tests {
    use roaring::{RoaringBitmap, RoaringTreemap};
    use rstest::rstest;

    use super::*;

    fn serialize(treemap: &RoaringTreemap) -> Vec<u8> {
        let mut bytes = Vec::new();
        treemap.serialize_into(&mut bytes).unwrap();
        bytes
    }

    #[rstest]
    #[case::empty(RoaringTreemap::new())]
    #[case::array(RoaringTreemap::from_iter([1u64, 5, 9]))]
    #[case::bitmap_container(RoaringTreemap::from_iter(0u64..10_000))]
    #[case::many_high_keys(RoaringTreemap::from_iter([1u64, 1 << 33, 1 << 40, (1 << 40) + 7]))]
    fn accepts_what_roaring_writes(#[case] treemap: RoaringTreemap) {
        validate_portable_treemap(&serialize(&treemap)).unwrap();
    }

    #[test]
    fn accepts_a_run_container() {
        // One bitmap at high key 0 holding one run container: rows 0..100.
        let mut bytes = 1u64.to_le_bytes().to_vec();
        bytes.extend(0u32.to_le_bytes());
        bytes.extend(SERIAL_COOKIE.to_le_bytes()); // one container, (1 - 1) << 16
        bytes.push(0b1); // the container is a run container
        bytes.extend(0u16.to_le_bytes()); // container key
        bytes.extend(99u16.to_le_bytes()); // cardinality - 1
        bytes.extend(1u16.to_le_bytes()); // one run
        bytes.extend(0u16.to_le_bytes()); // run start
        bytes.extend(99u16.to_le_bytes()); // run length - 1
        validate_portable_treemap(&bytes).unwrap();
        let decoded = RoaringTreemap::deserialize_from(&bytes[..]).unwrap();
        assert_eq!(decoded.len(), 100);
    }

    #[test]
    fn refuses_a_bitmap_count_beyond_the_bytes() {
        let mut bytes = serialize(&RoaringTreemap::from_iter([1u64]));
        bytes[..8].copy_from_slice(&u64::MAX.to_le_bytes());
        assert!(validate_portable_treemap(&bytes).is_err());
    }

    #[test]
    fn refuses_a_container_count_beyond_the_bytes() {
        let mut bitmap_bytes = Vec::new();
        RoaringBitmap::from_iter([1u32])
            .serialize_into(&mut bitmap_bytes)
            .unwrap();
        // Rewrite as the no-run format declaring a huge container count.
        let mut bytes = 1u64.to_le_bytes().to_vec();
        bytes.extend(0u32.to_le_bytes());
        bytes.extend(SERIAL_COOKIE_NO_RUNCONTAINER.to_le_bytes());
        bytes.extend(1_000_000u32.to_le_bytes());
        bytes.extend([0; 16]);
        let error = validate_portable_treemap(&bytes).unwrap_err();
        assert!(error.to_string().contains("containers"), "{error}");
    }

    #[rstest]
    #[case::repeated(0, 0)]
    #[case::decreasing(5, 2)]
    fn refuses_bitmap_high_keys_that_do_not_increase(#[case] first: u32, #[case] second: u32) {
        let mut bitmap = Vec::new();
        RoaringBitmap::from_iter([1u32])
            .serialize_into(&mut bitmap)
            .unwrap();
        let mut bytes = 2u64.to_le_bytes().to_vec();
        for key in [first, second] {
            bytes.extend(key.to_le_bytes());
            bytes.extend(&bitmap);
        }
        let error = validate_portable_treemap(&bytes).unwrap_err();
        assert!(error.to_string().contains("does not increase"), "{error}");
    }

    #[test]
    fn refuses_trailing_bytes() {
        let mut bytes = serialize(&RoaringTreemap::from_iter([1u64]));
        bytes.push(0);
        let error = validate_portable_treemap(&bytes).unwrap_err();
        assert!(
            error.to_string().contains("follow the last bitmap"),
            "{error}"
        );
    }

    #[test]
    fn refuses_truncated_input() {
        let bytes = serialize(&RoaringTreemap::from_iter(0u64..10_000));
        assert!(validate_portable_treemap(&bytes[..bytes.len() - 1]).is_err());
    }
}
