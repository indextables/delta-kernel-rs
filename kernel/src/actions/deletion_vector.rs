//! Code relating to parsing and using deletion vectors

use std::borrow::Cow;
use std::str::FromStr;
use std::sync::Arc;

use crc::{CRC_32_ISO_HDLC, Crc};
use delta_kernel::schema::derive_macro_utils::ToDataType;
use delta_kernel_derive::{IntoStructData, ToSchema, internal_api};
use roaring::RoaringTreemap;
use serde::{Deserialize, Serialize};
use url::Url;

pub use crate::actions::roaring_validation::PortableTreemapDimensions;
use crate::actions::roaring_validation::validate_portable_treemap;
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::amt_path_util::{resolve_table_relative, validate_table_relative};
use crate::path_encoding::{uri_decode_path, uri_encode_path};
use crate::schema::DataType;
use crate::snapshot::Snapshot;
use crate::utils::require;
use crate::{
    DeltaError, Engine, Error, KernelError, KernelResult, ReferenceKind, Result, Scalar,
    StorageHandler,
};

/// Magic number for portable RoaringBitmap serialization format.
/// This is the standard format defined in the RoaringBitmap Specification
/// and is used by Delta for deletion vector storage.
/// See: https://github.com/delta-io/delta/blob/master/PROTOCOL.md#deletion-vector-format
const ROARING_BITMAP_PORTABLE_MAGIC: u32 = 1681511377;

/// Magic number for native RoaringBitmap serialization format.
/// This format is reserved for future use and not currently supported.
const ROARING_BITMAP_NATIVE_MAGIC: u32 = 1681511376;

/// Magic bytes an Iceberg Puffin file starts with ("PFA1").
/// See: https://iceberg.apache.org/puffin-spec/#file-structure
const PUFFIN_MAGIC: [u8; 4] = [0x50, 0x46, 0x41, 0x31];

const INLINE_DELETION_VECTOR_MAGIC_SIZE: usize = 4;

/// A structurally validated deletion-vector payload ready for deserialization.
#[derive(Debug)]
pub struct PreparedDeletionVector<'a> {
    bytes: Cow<'a, [u8]>,
    path: Option<&'a Url>,
    dimensions: PortableTreemapDimensions,
}

impl PreparedDeletionVector<'_> {
    /// The size drivers a caller can use to admit Roaring's allocation.
    pub fn dimensions(&self) -> PortableTreemapDimensions {
        self.dimensions
    }

    /// Deserializes the checked payload. With an inline payload, its decoded input is released
    /// when this method returns.
    ///
    /// # Errors
    ///
    /// Returns a deletion-vector error if Roaring refuses the payload.
    pub fn decode(self) -> Result<RoaringTreemap> {
        let skip = if self.path.is_none() {
            INLINE_DELETION_VECTOR_MAGIC_SIZE
        } else {
            0
        };
        RoaringTreemap::deserialize_from(&self.bytes[skip..]).map_err(|err| {
            Error::Kernel(KernelError::DeletionVector(match self.path {
                Some(path) => format!("Failed to deserialize deletion vector for {path}: {err}"),
                None => err.to_string(),
            }))
        })
    }
}

#[derive(Debug, PartialEq, Eq, Clone, Copy, Serialize, Deserialize)]
pub enum DeletionVectorStorageType {
    #[serde(rename = "u")]
    PersistedRelative,
    #[serde(rename = "i")]
    Inline,
    #[serde(rename = "p")]
    PersistedAbsolute,
    /// Unlike [`PersistedRelative`](Self::PersistedRelative) (`'u'`), `path_or_inline_dv` stores
    /// the raw path with no base85/UUID encoding; it is percent-encoded only when resolved against
    /// the table root.
    #[cfg(feature = "adaptive-metadata-in-dev")]
    #[serde(rename = "r")]
    PersistedUnencodedRelative,
}

impl FromStr for DeletionVectorStorageType {
    type Err = KernelError;

    fn from_str(s: &str) -> KernelResult<Self> {
        match s {
            "u" => Ok(Self::PersistedRelative),
            "i" => Ok(Self::Inline),
            "p" => Ok(Self::PersistedAbsolute),
            #[cfg(feature = "adaptive-metadata-in-dev")]
            "r" => Ok(Self::PersistedUnencodedRelative),
            _ => Err(KernelError::internal_error(format!(
                "Unsupported deletion vector format option: {s}"
            ))),
        }
    }
}

impl std::fmt::Display for DeletionVectorStorageType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DeletionVectorStorageType::PersistedRelative => write!(f, "u"),
            DeletionVectorStorageType::Inline => write!(f, "i"),
            DeletionVectorStorageType::PersistedAbsolute => write!(f, "p"),
            #[cfg(feature = "adaptive-metadata-in-dev")]
            DeletionVectorStorageType::PersistedUnencodedRelative => write!(f, "r"),
        }
    }
}

impl ToDataType for DeletionVectorStorageType {
    fn to_data_type() -> DataType {
        DataType::STRING
    }
}

impl From<DeletionVectorStorageType> for Scalar {
    fn from(value: DeletionVectorStorageType) -> Self {
        value.to_string().into()
    }
}

/// Represents an abstract path to a deletion vector file.
///
/// This is used in the public API to construct the path to a deletion vector file and
/// has logic to convert [`crate::actions::deletion_vector_writer::DeletionVectorWriteResult`]
/// to a [`DeletionVectorDescriptor`] with appropriate storage type and path.
pub struct DeletionVectorPath {
    /// The base URL path to the Delta table
    table_path: Url,
    /// Unique identifier for this deletion vector file
    uuid: uuid::Uuid,
    /// Optional directory prefix within the table path where the DV file will be located,
    /// this is to allow for randomizing reads/writes to avoid object store throttling.
    prefix: String,
}

impl DeletionVectorPath {
    pub(crate) fn new(table_path: Url, prefix: String) -> Self {
        Self {
            table_path,
            uuid: uuid::Uuid::new_v4(),
            prefix,
        }
    }

    #[cfg(test)]
    pub(crate) fn new_with_uuid(table_path: Url, prefix: String, uuid: uuid::Uuid) -> Self {
        Self {
            table_path,
            uuid,
            prefix,
        }
    }

    /// Helper method to construct the relative path to a deletion vector file
    /// from the prefix and UUID suffix.
    fn relative_path(prefix: &str, uuid: &uuid::Uuid) -> String {
        if !prefix.is_empty() {
            format!("{prefix}/deletion_vector_{uuid}.bin")
        } else {
            format!("deletion_vector_{uuid}.bin")
        }
    }

    /// Returns the absolute path to the deletion vector file.
    // @spec CORE-SRD-DEL-003
    pub fn absolute_path(&self) -> KernelResult<Url> {
        let dv_suffix = Self::relative_path(&self.prefix, &self.uuid);
        resolve_uuid_relative_path(&self.table_path, &dv_suffix)
    }

    /// Returns the compressed encoded path for use in descriptor (prefix + z85 encoded UUID).
    pub(crate) fn encoded_relative_path(&self) -> String {
        format!("{}{}", self.prefix, z85::encode(self.uuid.as_bytes()))
    }
}

/// The UUID-relative path contains a literal writer prefix. Encode its path text before joining
/// it to the table URL so that percent escapes and URI delimiters stay part of the file name.
fn resolve_uuid_relative_path(parent: &Url, suffix: &str) -> KernelResult<Url> {
    parent
        .join(&uri_encode_path(suffix))
        .map_err(|_| KernelError::deletion_vector(format!("invalid path: {suffix}")))
}

#[derive(Debug, Clone, PartialEq, Eq, ToSchema, IntoStructData, Deserialize, Serialize)]
#[serde(
    rename_all = "camelCase",
    try_from = "DeletionVectorRaw",
    into = "DeletionVectorRaw"
)]
pub struct DeletionVectorDescriptor {
    /// A single character to indicate how to access the DV. Legal options are: ['u', 'i', 'p'],
    /// plus 'r' when built with the `adaptive-metadata-in-dev` cargo feature.
    pub storage_type: DeletionVectorStorageType,

    /// The format depends on `storage_type`:
    /// - If `storageType = 'u'` then `<random prefix - optional><base85 encoded uuid>`: The
    ///   deletion vector is stored in a file with a path relative to the data directory of this
    ///   Delta table, and the file name can be reconstructed from the UUID. See Derived Fields for
    ///   how to reconstruct the file name. The random prefix is recovered as the extra characters
    ///   before the (20 characters fixed length) uuid.
    /// - If `storageType = 'i'` then `<base85 encoded bytes>`: The deletion vector is stored
    ///   inline in the log. The format used is the `RoaringBitmapArray` format also used when the
    ///   DV is stored on disk and described in [Deletion Vector Format].
    /// - If `storageType = 'p'` then `<absolute path>`: The DV is stored in a file with an
    ///   absolute path given by this path, which has the same format as the `path` field in the
    ///   `add`/`remove` actions.
    /// - If `storageType = 'r'` then `<relative path>`: the raw, unencoded path to the DV file,
    ///   relative to the table root (per the Iceberg V4 path spec). Only valid when built with the
    ///   `adaptive-metadata-in-dev` cargo feature.
    ///
    /// [Deletion Vector Format]: https://github.com/delta-io/delta/blob/master/PROTOCOL.md#Deletion-Vector-Format
    pub path_or_inline_dv: String,

    /// Start of the data for this DV in number of bytes from the beginning of the file it is
    /// stored in. `None` when `storageType = 'i'`. The Delta log omits an absent offset; these
    /// serde impls serialize it as `null`.
    pub offset: Option<i32>,

    /// Size of the serialized DV in bytes (raw data size, i.e. before base85 encoding, if inline).
    pub size_in_bytes: i32,

    /// Number of rows the given DV logically removes from the file.
    pub cardinality: i64,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct DeletionVectorRaw {
    storage_type: String,
    path_or_inline_dv: String,
    offset: Option<i32>,
    size_in_bytes: i32,
    cardinality: i64,
}

impl TryFrom<DeletionVectorRaw> for DeletionVectorDescriptor {
    type Error = KernelError;

    fn try_from(raw: DeletionVectorRaw) -> KernelResult<Self> {
        Self::try_new(
            raw.storage_type.parse()?,
            raw.path_or_inline_dv,
            raw.offset,
            raw.size_in_bytes,
            raw.cardinality,
        )
    }
}

/// Mirror of [`TryFrom<DeletionVectorRaw>`] for serialization: routing through the raw struct
/// emits `storage_type` as its protocol string in every format, keeping serialize symmetric with
/// deserialize rather than relying on the self-describing enum representation.
impl From<DeletionVectorDescriptor> for DeletionVectorRaw {
    fn from(descriptor: DeletionVectorDescriptor) -> Self {
        Self {
            storage_type: descriptor.storage_type.to_string(),
            path_or_inline_dv: descriptor.path_or_inline_dv,
            offset: descriptor.offset,
            size_in_bytes: descriptor.size_in_bytes,
            cardinality: descriptor.cardinality,
        }
    }
}

impl DeletionVectorDescriptor {
    /// Construct a validated [`DeletionVectorDescriptor`] from its raw fields.
    ///
    /// Validates the protocol-level invariants from the "Deletion Vector Descriptor Schema"
    /// section of the Delta protocol:
    /// - `size_in_bytes` and `cardinality` must be non-negative.
    /// - If `offset` is present, it must be non-negative.
    /// - `Inline` descriptors must not carry an offset.
    /// - `PersistedRelative` paths carry an optional random prefix followed by a 20-character
    ///   z85-encoded UUID, so they must be at least 20 characters long.
    /// - `PersistedAbsolute` paths must parse as a URL.
    /// - `PersistedUnencodedRelative` paths must be a non-empty, table-root-relative path: no URI
    ///   scheme (i.e. not an absolute URL) and no leading `/`.
    ///
    /// `Inline` payload bytes are accepted verbatim; the framing of the embedded RoaringBitmap
    /// is only checked when the DV is later read via [`Self::read`].
    pub fn try_new(
        storage_type: DeletionVectorStorageType,
        path_or_inline_dv: impl Into<String>,
        offset: Option<i32>,
        size_in_bytes: i32,
        cardinality: i64,
    ) -> KernelResult<Self> {
        require!(
            size_in_bytes >= 0,
            KernelError::deletion_vector("size_in_bytes must be non-negative")
        );
        require!(
            cardinality >= 0,
            KernelError::deletion_vector("cardinality must be non-negative")
        );
        require!(
            offset.is_none_or(|o| o >= 0),
            KernelError::deletion_vector("offset must be non-negative")
        );
        let path_or_inline_dv = path_or_inline_dv.into();
        match storage_type {
            DeletionVectorStorageType::Inline => require!(
                offset.is_none(),
                KernelError::deletion_vector("inline deletion vectors must not carry an offset")
            ),
            DeletionVectorStorageType::PersistedRelative => {
                // Byte-slice rather than char-slice: z85 is ASCII-only, and string slicing
                // would panic if a non-ASCII byte boundary fell inside the trailing 20-byte
                // window. `z85::decode` accepts `&[u8]` and rejects non-z85 bytes.
                let bytes = path_or_inline_dv.as_bytes();
                require!(
                    bytes.len() >= 20,
                    KernelError::deletion_vector(format!(
                        "persisted-relative DV path must be at least 20 bytes, got {}",
                        bytes.len()
                    ))
                );
                let suffix = &bytes[bytes.len() - 20..];
                z85::decode(suffix).map_err(|_| {
                    KernelError::deletion_vector(
                        "persisted-relative DV path must end with a z85-encoded UUID",
                    )
                })?;
            }
            DeletionVectorStorageType::PersistedAbsolute => {
                Url::parse(&path_or_inline_dv).map_err(|e| {
                    KernelError::deletion_vector(format!(
                        "persisted-absolute DV path must parse as a URL: {e}"
                    ))
                })?;
            }
            #[cfg(feature = "adaptive-metadata-in-dev")]
            DeletionVectorStorageType::PersistedUnencodedRelative => {
                validate_table_relative(&path_or_inline_dv)?;
            }
        }
        Ok(Self {
            storage_type,
            path_or_inline_dv,
            offset,
            size_in_bytes,
            cardinality,
        })
    }

    /// Returns this deletion vector's unique id in `snapshot`'s table: the `dv_unique_id` that
    /// kernel uses in the `FileActionKey`s it produces for that table (for example, from an
    /// incremental scan). On tables with adaptiveMetadata enabled, descriptors that name the same
    /// DV file under different storage types share an id.
    pub fn unique_id_for(&self, snapshot: &Snapshot) -> KernelResult<String> {
        Self::unique_id_with_root(
            &self.storage_type.to_string(),
            &self.path_or_inline_dv,
            self.offset,
            snapshot
                .table_configuration()
                .dv_normalization_root()
                .as_ref(),
        )
    }

    /// Returns the storage-type-prefixed unique id of this deletion vector.
    #[deprecated(
        note = "use `unique_id_for`, which returns the id kernel uses for the descriptor's table"
    )]
    pub fn unique_id(&self) -> String {
        self.legacy_unique_id()
    }

    /// Returns the unique id for a descriptor's raw parts: the normalized identity (see
    /// [`Self::normalized_unique_id_from_parts`]) when `dv_normalization_root` is `Some`, else the
    /// legacy storage-type-prefixed id.
    ///
    /// # Errors
    ///
    /// Under normalization, returns [`KernelError::DeletionVector`] for an unknown storage type or
    /// a malformed DV path.
    pub(crate) fn unique_id_with_root(
        storage_type: &str,
        path_or_inline_dv: &str,
        offset: Option<i32>,
        dv_normalization_root: Option<&Url>,
    ) -> KernelResult<String> {
        let Some(table_root) = dv_normalization_root else {
            return Ok(Self::unique_id_from_parts(
                storage_type,
                path_or_inline_dv,
                offset,
            ));
        };
        let storage_type = storage_type.parse().map_err(|_| {
            KernelError::deletion_vector(format!(
                "unsupported deletion vector storage type: {storage_type}"
            ))
        })?;
        Self::normalized_unique_id_from_parts(storage_type, path_or_inline_dv, offset, table_root)
    }

    pub(crate) fn legacy_unique_id(&self) -> String {
        Self::unique_id_from_parts(
            &self.storage_type.to_string(),
            &self.path_or_inline_dv,
            self.offset,
        )
    }
    pub(crate) fn unique_id_from_parts(
        storage_type: &str,
        path_or_inline_dv: &str,
        offset: Option<i32>,
    ) -> String {
        match offset {
            Some(offset) => format!("{storage_type}{path_or_inline_dv}@{offset}"),
            None => format!("{storage_type}{path_or_inline_dv}"),
        }
    }

    /// Computes the normalized `adaptiveMetadata` DV object identity for a descriptor's raw parts:
    /// `<marker><path>[@<offset>]`.
    ///
    /// Canonicalizes the DV path to a table-relative (or, outside the table root, absolute) form
    /// so that add/remove cancellation matches regardless of which storage type each action used
    /// to encode the same DV file (delta-io/delta#7515):
    ///
    /// - `'u'` -> marker `r`, path = the z85-decoded `<prefix>/deletion_vector_<uuid>.bin`.
    /// - `'r'` -> marker `r`, path = the raw path, unchanged.
    /// - `'p'` -> marker `r` + the percent-decoded path relative to `table_root` if the URL names a
    ///   file under the root, else marker `p` + the original absolute path.
    /// - `'i'` -> marker `i`, path = `path_or_inline_dv`, unchanged. `adaptiveMetadata` forbids new
    ///   inline DVs, but the log may still hold ones from before the feature was enabled.
    ///
    /// `offset` is kept because a single file may pack multiple DVs.
    ///
    /// # Errors
    ///
    /// Returns [`KernelError::InvalidTableLocation`] if `table_root` does not end with `/`, and
    /// [`KernelError::DeletionVector`] for a malformed `'u'` path or a `'p'` path that is not a
    /// valid URL.
    pub(crate) fn normalized_unique_id_from_parts(
        storage_type: DeletionVectorStorageType,
        path_or_inline_dv: &str,
        offset: Option<i32>,
        table_root: &Url,
    ) -> KernelResult<String> {
        // Root membership is a path-prefix check, so a root like `s3://b/t` would match
        // `s3://b/t2`.
        require!(
            table_root.path().ends_with('/'),
            KernelError::invalid_table_location(table_root)
        );
        let (marker, path) =
            Self::normalized_marker_and_path(storage_type, path_or_inline_dv, table_root)?;
        Ok(Self::unique_id_from_parts(marker, &path, offset))
    }

    /// Normalizes a descriptor's `(storage_type, path_or_inline_dv)` to the `(marker, path)` pair
    /// used by [`Self::normalized_unique_id_from_parts`]. See that method for the per-storage-type
    /// rules.
    fn normalized_marker_and_path(
        storage_type: DeletionVectorStorageType,
        path_or_inline_dv: &str,
        table_root: &Url,
    ) -> KernelResult<(&'static str, String)> {
        Ok(match storage_type {
            DeletionVectorStorageType::Inline => ("i", path_or_inline_dv.to_string()),
            DeletionVectorStorageType::PersistedRelative => {
                ("r", Self::decode_uuid_relative_path(path_or_inline_dv)?)
            }
            #[cfg(feature = "adaptive-metadata-in-dev")]
            DeletionVectorStorageType::PersistedUnencodedRelative => {
                ("r", path_or_inline_dv.to_string())
            }
            DeletionVectorStorageType::PersistedAbsolute => {
                let absolute = Url::parse(path_or_inline_dv).map_err(|e| {
                    KernelError::deletion_vector(format!(
                        "persisted-absolute DV path must parse as a URL: {path_or_inline_dv}: {e}"
                    ))
                })?;
                normalized_absolute_marker_and_path(&absolute, path_or_inline_dv, table_root)
            }
        })
    }

    /// Decodes a `PersistedRelative` path to its relative-path form
    /// (`<prefix>/deletion_vector_<uuid>.bin`).
    ///
    /// The encoded path is an optional random prefix followed by a fixed-length 20-character z85
    /// UUID; the prefix becomes a directory component, and is omitted entirely when absent:
    ///
    /// ```text
    /// "ab^-aqEH.-t@S}K{vb[*k^" -> "ab/deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin"
    /// "vBn[lx{q8@P<9BNH/isA"   -> "deletion_vector_61d16c75-6994-46b7-a15b-8b538852e50e.bin"
    /// ```
    ///
    /// Errors if called on a non-`PersistedRelative` descriptor, if the encoded path is shorter
    /// than the 20-character z85 UUID suffix, or if that suffix fails to decode into a UUID.
    pub(crate) fn relative_path(&self) -> KernelResult<String> {
        require!(
            self.storage_type == DeletionVectorStorageType::PersistedRelative,
            KernelError::DeletionVector(format!(
                "relative_path is only valid for PersistedRelative, got {:?}",
                self.storage_type
            ))
        );
        Self::decode_uuid_relative_path(&self.path_or_inline_dv)
    }

    /// Decodes a `'u'`-encoded `pathOrInlineDv` (optional random prefix + 20-character z85 UUID)
    /// into its table-relative `<prefix>/deletion_vector_<uuid>.bin` form. Shared by
    /// [`Self::relative_path`] and the normalized DV identity.
    fn decode_uuid_relative_path(path_or_inline_dv: &str) -> KernelResult<String> {
        // Byte-slice rather than char-slice: z85 is ASCII-only, and string slicing would panic if
        // a non-ASCII byte boundary fell inside the trailing 20-byte window. Mirrors `try_new`.
        let bytes = path_or_inline_dv.as_bytes();
        require!(
            bytes.len() >= 20,
            KernelError::DeletionVector(format!(
                "Invalid length {} for {path_or_inline_dv:?}, must be >= 20",
                bytes.len()
            ))
        );
        let prefix_len = bytes.len() - 20;
        let decoded = z85::decode(&bytes[prefix_len..])
            .map_err(|_| KernelError::deletion_vector("Failed to decode DV uuid"))?;
        let uuid = uuid::Uuid::from_slice(&decoded)
            .map_err(|err| KernelError::DeletionVector(err.to_string()))?;
        let prefix = std::str::from_utf8(&bytes[..prefix_len])
            .map_err(|_| KernelError::deletion_vector("DV path prefix is not valid UTF-8"))?;
        Ok(DeletionVectorPath::relative_path(prefix, &uuid))
    }

    // @spec CORE-SRD-DEL-003
    pub fn absolute_path(&self, parent: &Url) -> KernelResult<Option<Url>> {
        match self.storage_type {
            DeletionVectorStorageType::PersistedRelative => {
                let dv_suffix = self.relative_path()?;
                resolve_uuid_relative_path(parent, &dv_suffix).map(Some)
            }
            DeletionVectorStorageType::PersistedAbsolute => {
                Ok(Some(Url::parse(&self.path_or_inline_dv).map_err(|_| {
                    KernelError::DeletionVector(format!("invalid path: {}", self.path_or_inline_dv))
                })?))
            }
            #[cfg(feature = "adaptive-metadata-in-dev")]
            DeletionVectorStorageType::PersistedUnencodedRelative => {
                // Validate (reject absolute) and resolve here, not just in `try_new`: descriptors
                // reach the read path via struct literals (e.g. the log-replay visitor) that
                // bypass `try_new`.
                resolve_table_relative(&self.path_or_inline_dv, parent).map(Some)
            }
            DeletionVectorStorageType::Inline => Ok(None),
        }
    }

    /// Resolves a stored vector's location, as [`absolute_path`](Self::absolute_path) does, and
    /// passes it to [`StorageHandler::check_reference`](crate::StorageHandler::check_reference)
    /// with the descriptor's recorded path. Returns `None` for an inline vector, which names no
    /// object.
    pub(crate) fn checked_absolute_path(
        &self,
        engine: &dyn Engine,
        parent: &Url,
    ) -> KernelResult<Option<Url>> {
        let Some(path) = self.absolute_path(parent)? else {
            return Ok(None);
        };
        let kind = match self.storage_type {
            DeletionVectorStorageType::PersistedAbsolute => ReferenceKind::DeletionVectorAbsolute,
            _ => ReferenceKind::DeletionVectorRelative,
        };
        engine
            .storage_handler()
            .check_reference(kind, &self.path_or_inline_dv, &path)?;
        Ok(Some(path))
    }

    /// Read a dv in stored form into a [`RoaringTreemap`]
    // A few notes:
    //  - dvs write integers in BOTH big and little endian format. The magic and dv itself are
    //  little, while the version, size, and checksum are big
    //  - dvs can potentially indicate the size in the delta log, and _also_ in the file. If both
    //  are present, we assert they are the same
    pub fn read(&self, storage: Arc<dyn StorageHandler>, parent: &Url) -> Result<RoaringTreemap> {
        match self.absolute_path(parent)? {
            None => self.decode_inline(),
            Some(path) => {
                let dv_data = storage.read_small_file((path.clone(), None))?;
                let offset = self.blob_offset(&path)?;
                self.validate_file_header(&dv_data, offset, &path)?;
                let blob = dv_data.get(offset..).ok_or_else(|| {
                    KernelError::DeletionVector(format!(
                        "This DV start is out of bounds for {path} (Offset: {offset} >= Size: {})",
                        dv_data.len()
                    ))
                })?;
                self.decode_blob(blob, &path)
            }
        }
    }

    /// Decodes an inline deletion vector without storage access.
    ///
    /// The descriptor's `pathOrInlineDv` holds the Z85 encoding of `sizeInBytes` bytes: the
    /// portable Roaring magic followed by the bitmap. The decoded text may hold the exact payload
    /// or include padding to the next multiple of 4 bytes. The bitmap within the declared payload
    /// gets the same structural validation as a stored blob before it is decoded. Repeated bitmap
    /// keys and trailing bytes return errors.
    ///
    /// # Errors
    ///
    /// Returns a [`KernelError::DeletionVector`] error if the descriptor is not inline, or for
    /// invalid Z85 text, a `sizeInBytes` inconsistent with the decoded text, a magic other than
    /// the portable magic, or a malformed bitmap.
    pub fn decode_inline(&self) -> Result<RoaringTreemap> {
        self.prepare_inline()?.decode()
    }

    /// Checks inline Z85 framing and bitmap structure without deserializing the treemap.
    ///
    /// # Errors
    ///
    /// Returns a deletion-vector error for invalid inline framing or bitmap structure.
    // @spec CORE-DKE-MEM-012, CORE-DKE-MEM-013
    pub fn prepare_inline(&self) -> Result<PreparedDeletionVector<'static>> {
        require!(
            self.storage_type == DeletionVectorStorageType::Inline,
            Error::Kernel(KernelError::deletion_vector(
                "Only an inline deletion vector can be decoded without storage"
            ))
        );
        let mut decoded = z85::decode(&self.path_or_inline_dv)
            .map_err(|_| KernelError::deletion_vector("Failed to decode DV"))?;
        let size = usize::try_from(self.size_in_bytes).map_err(|_| {
            KernelError::DeletionVector(format!(
                "Inline deletion vector has a negative sizeInBytes {}",
                self.size_in_bytes
            ))
        })?;
        require!(
            size >= INLINE_DELETION_VECTOR_MAGIC_SIZE
                && decoded.len() >= INLINE_DELETION_VECTOR_MAGIC_SIZE,
            Error::Kernel(KernelError::deletion_vector(
                "Inline deletion vector payload must contain at least 4 bytes"
            ))
        );
        // A padded payload must end on the four-byte alignment boundary.
        require!(
            decoded.len() == size || decoded.len() == size.next_multiple_of(4),
            Error::Kernel(KernelError::DeletionVector(format!(
                "Inline deletion vector declares {size} bytes but its text decodes to {}",
                decoded.len()
            )))
        );
        let payload = &decoded[..size];
        let magic = slice_to_u32(
            &payload[..INLINE_DELETION_VECTOR_MAGIC_SIZE],
            Endian::Little,
        )?;
        match magic {
            ROARING_BITMAP_PORTABLE_MAGIC => {
                let bitmap = &payload[INLINE_DELETION_VECTOR_MAGIC_SIZE..];
                let dimensions = validate_portable_treemap(bitmap)?;
                decoded.truncate(size);
                Ok(PreparedDeletionVector {
                    bytes: Cow::Owned(decoded),
                    path: None,
                    dimensions,
                })
            }
            ROARING_BITMAP_NATIVE_MAGIC => Err(Error::Kernel(KernelError::deletion_vector(
                "Native serialization in inline bitmaps is not yet supported",
            ))),
            _ => Err(Error::Kernel(KernelError::DeletionVector(format!(
                "Invalid magic {magic}"
            )))),
        }
    }

    /// Reads a stored deletion vector with one ranged request for its blob alone.
    ///
    /// The request covers `[offset, offset + 4 + sizeInBytes + 4)`: the blob's size field, its
    /// bitmap, and its checksum. An absent `offset` is 0, as the protocol says. The reference is
    /// first passed to [`StorageHandler::check_reference`]. The blob's framing (size, magic and
    /// CRC-32) is checked, and the bitmap's structure is validated before it is decoded, so a
    /// malformed vector is refused before the decoder sizes a buffer from it. An inline vector
    /// makes no request.
    ///
    /// # Errors
    ///
    /// Returns an error for a malformed vector, a size or checksum mismatch, a refused reference,
    /// or a failed read.
    ///
    /// [`StorageHandler::check_reference`]: crate::StorageHandler::check_reference
    pub fn read_blob(&self, engine: &dyn Engine, parent: &Url) -> Result<RoaringTreemap> {
        let Some(path) = self.checked_absolute_path(engine, parent)? else {
            return self.read(engine.storage_handler(), parent);
        };
        let offset = self.blob_offset(&path)? as u64;
        let size = u64::try_from(self.size_in_bytes)
            .map_err(|_| KernelError::DeletionVector(format!("negative sizeInBytes for {path}")))?;
        let range = offset..offset + 4 + size + 4;
        let mut reads = engine
            .storage_handler()
            .read_files(vec![(path.clone(), Some(range))])?;
        let blob = reads.next().ok_or_else(|| {
            KernelError::DeletionVector(format!("no data read for deletion vector {path}"))
        })??;
        self.decode_blob(&blob, &path)
    }

    /// The blob's byte offset in its file: the descriptor's `offset`, 0 when absent.
    fn blob_offset(&self, path: &Url) -> KernelResult<usize> {
        self.offset.unwrap_or(0).try_into().map_err(|_| {
            KernelError::DeletionVector(format!(
                "Offset {:?} doesn't fit in usize for {path}",
                self.offset
            ))
        })
    }

    /// Decodes a blob that starts at its size field.
    ///
    /// ```text
    /// +---------------+-----------------+ <- blob start (the descriptor's offset)
    /// | 4 bytes       |  dv_size (BE)   |
    /// +---------------+-----------------+
    /// | 4 bytes       |  magic (LE)     |
    /// +---------------+-----------------+
    /// | dv_size - 4   |  bitmap         |
    /// +---------------+-----------------+
    /// | 4 bytes       |  CRC-32 (BE)    |
    /// +---------------+-----------------+
    /// ```
    ///
    /// A caller that coalesces reads can supply the exact blob bytes and the resolved path for
    /// diagnostics. The caller is responsible for checking the reference before reading it.
    ///
    /// # Errors
    ///
    /// Returns an error if the framing, checksum, or portable bitmap structure is invalid.
    pub fn decode_blob(&self, blob: &[u8], path: &Url) -> Result<RoaringTreemap> {
        self.prepare_blob(blob, path)?.decode()
    }

    /// Checks an already-read stored frame and borrows its bitmap without deserializing it.
    ///
    /// # Errors
    ///
    /// Returns an error if the framing, checksum, or portable bitmap structure is invalid.
    // @spec CORE-DKE-MEM-013
    pub fn prepare_blob<'a>(
        &self,
        blob: &'a [u8],
        path: &'a Url,
    ) -> Result<PreparedDeletionVector<'a>> {
        let size_in_bytes: u32 = self.size_in_bytes.try_into().map_err(|_| {
            KernelError::DeletionVector(format!("size_in_bytes doesn't fit in usize for {path}"))
        })?;
        require!(
            size_in_bytes >= INLINE_DELETION_VECTOR_MAGIC_SIZE as u32,
            Error::Kernel(KernelError::DeletionVector(format!(
                "Deletion vector for {path} cannot contain its magic in {size_in_bytes} bytes"
            )))
        );
        let crc_start = 4 + size_in_bytes as usize;
        require!(
            blob.len() >= 8,
            Error::Kernel(KernelError::DeletionVector(format!(
                "Can't read deletion vector for {path} as there are not enough bytes. Expected \
                 at least 8, but got {}",
                blob.len()
            )))
        );
        let dv_size = slice_to_u32(&blob[..4], Endian::Big)?;
        require!(
            dv_size == size_in_bytes,
            Error::Delta(DeltaError::deletion_vector_size_mismatch(Some(Box::new(
                KernelError::DeletionVector(format!(
                    "DV size mismatch for {path}. Log indicates {size_in_bytes}, file says: \
                     {dv_size}"
                ))
            ))))
        );
        let magic = slice_to_u32(&blob[4..8], Endian::Little)?;
        require!(
            magic == ROARING_BITMAP_PORTABLE_MAGIC,
            Error::Kernel(KernelError::DeletionVector(format!(
                "Invalid magic {magic} for {path}"
            )))
        );
        require!(
            blob.len() >= crc_start + 4,
            Error::Kernel(KernelError::DeletionVector(format!(
                "Can't read deletion vector for {path} as there are not enough bytes. Expected \
                 {}, but got {}",
                crc_start + 4,
                blob.len()
            )))
        );
        let crc = slice_to_u32(&blob[crc_start..crc_start + 4], Endian::Big)?;
        // The checksum covers the magic and the bitmap.
        let expected_crc = create_dv_crc32().checksum(&blob[4..crc_start]);
        require!(
            crc == expected_crc,
            Error::Delta(DeltaError::deletion_vector_checksum_mismatch(Some(
                Box::new(KernelError::DeletionVector(format!(
                    "CRC32 checksum mismatch for {path}. Got: {crc}, expected: {expected_crc}"
                )))
            )))
        );
        let bitmap = &blob[8..crc_start];
        let dimensions = validate_portable_treemap(bitmap)?;
        Ok(PreparedDeletionVector {
            bytes: Cow::Borrowed(bitmap),
            path: Some(path),
            dimensions,
        })
    }

    /// Materialize the row indexes of the deletion vector as a `Vec<u64>` in which each element
    /// represents a row index that is deleted from the table.
    ///
    /// The decoded vector must hold exactly the descriptor's `cardinality` rows; this is checked
    /// before the rows are collected.
    pub fn row_indexes(&self, storage: Arc<dyn StorageHandler>, parent: &Url) -> Result<Vec<u64>> {
        let treemap = self.read(storage, parent)?;
        require!(
            u64::try_from(self.cardinality).is_ok_and(|cardinality| cardinality == treemap.len()),
            Error::Kernel(KernelError::DeletionVector(format!(
                "deletion vector holds {} rows but its descriptor records cardinality {}",
                treemap.len(),
                self.cardinality
            )))
        );
        Ok(treemap.into_iter().collect())
    }

    /// Checks the deletion vector file's header, when the read holds it and the blob starts after
    /// it: a Delta DV file's version byte, or, as a reader-side leniency for Iceberg interop, a
    /// Puffin file's magic.
    ///
    /// ```text
    /// +---------------+-----------------+
    /// | 1 byte        |  version (1)    |
    /// +---------------+-----------------+
    /// | offset-1      |  other blobs... |
    /// +---------------+-----------------+ <- offset (this blob)
    /// ```
    ///
    /// A blob at offset 0 begins at the file's first byte, so no header precedes it to check.
    fn validate_file_header(&self, dv_data: &[u8], offset: usize, path: &Url) -> KernelResult<()> {
        if offset == 0 {
            return Ok(());
        }
        if dv_data.starts_with(&PUFFIN_MAGIC) {
            require!(
                offset >= PUFFIN_MAGIC.len(),
                KernelError::DeletionVector(format!(
                    "Puffin deletion vector requires an explicit offset >= {} for {path}",
                    PUFFIN_MAGIC.len()
                ))
            );
            Ok(())
        } else {
            let version = dv_data.first().copied().unwrap_or_default();
            require!(
                version == 1,
                KernelError::DeletionVector(format!("Invalid version {version} for {path}"))
            );
            Ok(())
        }
    }
}

enum Endian {
    Big,
    Little,
}

/// Factory function to create a CRC-32 instance using the ISO HDLC algorithm.
/// This ensures consistent CRC algorithm usage for deletion vectors.
pub(crate) fn create_dv_crc32() -> Crc<u32> {
    Crc::<u32>::new(&CRC_32_ISO_HDLC)
}

/// decode a slice into a u32
fn slice_to_u32(buf: &[u8], endian: Endian) -> KernelResult<u32> {
    let array = buf
        .try_into()
        .map_err(|_| KernelError::generic("Must have a 4 byte slice to decode to u32"))?;
    match endian {
        Endian::Big => Ok(u32::from_be_bytes(array)),
        Endian::Little => Ok(u32::from_le_bytes(array)),
    }
}

/// helper function to convert a treemap into a boolean vector where, for index i, if the bit is
/// set, the vector will be false, and otherwise at index i the vector will be true
#[internal_api]
pub(crate) fn deletion_treemap_to_bools(treemap: RoaringTreemap) -> Vec<bool> {
    treemap_to_bools_with(treemap, false)
}

/// helper function to convert a treemap into a boolean vector where, for index i, if the bit is
/// set, the vector will be true, and otherwise at index i the vector will be false
#[internal_api]
pub(crate) fn selection_treemap_to_bools(treemap: RoaringTreemap) -> Vec<bool> {
    treemap_to_bools_with(treemap, true)
}

/// helper function to generate vectors of bools from treemap. If `set_bit` is `true`, this is
/// [`selection_treemap_to_bools`]. If `set_bit` is false, this is [`deletion_treemap_to_bools`]
#[internal_api]
fn treemap_to_bools_with(treemap: RoaringTreemap, set_bit: bool) -> Vec<bool> {
    fn combine(high_bits: u32, low_bits: u32) -> usize {
        ((u64::from(high_bits) << 32) | u64::from(low_bits)) as usize
    }

    match treemap.max() {
        Some(max) => {
            // there are values in the map
            //TODO(nick) panic if max is > MAX_USIZE
            let mut result = vec![!set_bit; max as usize + 1];
            let bitmaps = treemap.bitmaps();
            for (index, bitmap) in bitmaps {
                for bit in bitmap.iter() {
                    let vec_index = combine(index, bit);
                    result[vec_index] = set_bit;
                }
            }
            result
        }
        None => {
            // empty set, return empty vec
            vec![]
        }
    }
}

/// helper function to split an `Option<Vec<bool>>`. Because deletion vectors apply to a whole file,
/// but parquet readers can chunk the file, there is a need to split the vector up.
/// If the passed vector is Some(vector):
///   - If `split_index < vector.len()`, split `vector` at `split_index`. The passed vector is
///     modified in place, and the split off component is returned.
///   - If `split_index` >= vector.len()` will return None. If `extend` is Some(b), the passed
///     vector will be extended with `b` to have a length of `split_index`. If `extend` is `None`,
///     do nothing and return `None`
/// If the passed `vector` is `None`, do nothing and return None
pub fn split_vector(
    vector: Option<&mut Vec<bool>>,
    split_index: usize,
    extend: Option<bool>,
) -> Option<Vec<bool>> {
    match vector {
        Some(vector) if split_index < vector.len() => Some(vector.split_off(split_index)),
        Some(vector) if let Some(extend) = extend => {
            vector.extend(std::iter::repeat_n(extend, split_index - vector.len()));
            None
        }
        _ => None,
    }
}

/// Normalizes a `'p'` DV `url` (parsed from `original`) to its `(marker, path)` identity: `r` + the
/// percent-decoded root-relative path if it names a file under `table_root`, else `p` + `original`.
///
/// Paths are compared decoded so that alternate encodings of the same characters (e.g. `%74` vs
/// `t`) agree, and the relative form matches the raw form of `'u'`/`'r'` paths. A URL with a query
/// or fragment, or whose path is not valid UTF-8 once decoded, is treated as outside the root.
fn normalized_absolute_marker_and_path(
    url: &Url,
    original: &str,
    table_root: &Url,
) -> (&'static str, String) {
    // Userinfo is part of the location: on abfss/wasbs it names the container.
    let same_location = url.scheme() == table_root.scheme()
        && url.username() == table_root.username()
        && url.password() == table_root.password()
        && url.host_str() == table_root.host_str()
        && url.port() == table_root.port();
    let relative = (same_location && url.query().is_none() && url.fragment().is_none())
        .then(|| {
            let path = uri_decode_path(url.path())?;
            let root = uri_decode_path(table_root.path())?;
            path.strip_prefix(root.as_ref())
                .filter(|relative| !relative.is_empty())
                .map(str::to_string)
        })
        .flatten();
    match relative {
        Some(relative) => ("r", relative),
        None => ("p", original.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use roaring::RoaringTreemap;

    use super::{DeletionVectorDescriptor, *};
    use crate::Engine;
    use crate::engine::CancellableEngine;
    use crate::engine::sync::SyncEngine;
    use crate::scan::state::DvInfo;
    use crate::unit_test_utils::{TestCancellationToken, assert_result_error_with_message};

    fn dv_relative() -> DeletionVectorDescriptor {
        DeletionVectorDescriptor {
            storage_type: DeletionVectorStorageType::PersistedRelative,
            path_or_inline_dv: "ab^-aqEH.-t@S}K{vb[*k^".to_string(),
            offset: Some(4),
            size_in_bytes: 40,
            cardinality: 6,
        }
    }

    fn dv_absolute() -> DeletionVectorDescriptor {
        DeletionVectorDescriptor {
            storage_type: DeletionVectorStorageType::PersistedAbsolute,
            path_or_inline_dv:
                "s3://mytable/deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin".to_string(),
            offset: Some(4),
            size_in_bytes: 40,
            cardinality: 6,
        }
    }

    fn dv_inline() -> DeletionVectorDescriptor {
        DeletionVectorDescriptor {
            storage_type: DeletionVectorStorageType::Inline,
            path_or_inline_dv: "^Bg9^0rr910000000000iXQKl0rr91000f55c8Xg0@@D72lkbi5=-{L"
                .to_string(),
            offset: None,
            size_in_bytes: 44,
            cardinality: 6,
        }
    }

    fn dv_example() -> DeletionVectorDescriptor {
        DeletionVectorDescriptor {
            storage_type: DeletionVectorStorageType::PersistedRelative,
            path_or_inline_dv: "vBn[lx{q8@P<9BNH/isA".to_string(),
            offset: Some(1),
            size_in_bytes: 36,
            cardinality: 2,
        }
    }

    #[test]
    fn descriptor_deserialization_uses_validating_constructor() {
        let valid = r#"{
            "storageType":"i",
            "pathOrInlineDv":"",
            "sizeInBytes":0,
            "cardinality":0
        }"#;
        let descriptor: DeletionVectorDescriptor = serde_json::from_str(valid).unwrap();
        assert_eq!(descriptor.storage_type, DeletionVectorStorageType::Inline);

        let invalid = r#"{
            "storageType":"i",
            "pathOrInlineDv":"",
            "offset":1,
            "sizeInBytes":0,
            "cardinality":0
        }"#;
        let error = serde_json::from_str::<DeletionVectorDescriptor>(invalid).unwrap_err();
        assert!(error.to_string().contains("must not carry an offset"));
    }

    #[test]
    fn storage_type_serializes_as_a_string_and_round_trips() {
        // In JSON the renamed enum serializes to its protocol string ("u"/"i"/"p"/"r") both ways.
        for (variant, json) in [
            (DeletionVectorStorageType::PersistedRelative, "\"u\""),
            (DeletionVectorStorageType::Inline, "\"i\""),
            (DeletionVectorStorageType::PersistedAbsolute, "\"p\""),
        ] {
            assert_eq!(serde_json::to_string(&variant).unwrap(), json);
            assert_eq!(
                serde_json::from_str::<DeletionVectorStorageType>(json).unwrap(),
                variant
            );
            // Keep the serde wire string in sync with Display/FromStr, which define the same
            // "u"/"i"/"p"/"r" strings in a second place.
            assert_eq!(
                serde_json::to_string(&variant).unwrap(),
                format!("\"{variant}\"")
            );
        }

        #[cfg(feature = "adaptive-metadata-in-dev")]
        {
            let variant = DeletionVectorStorageType::PersistedUnencodedRelative;
            assert_eq!(serde_json::to_string(&variant).unwrap(), "\"r\"");
            assert_eq!(
                serde_json::from_str::<DeletionVectorStorageType>("\"r\"").unwrap(),
                variant
            );
            assert_eq!(
                serde_json::to_string(&variant).unwrap(),
                format!("\"{variant}\"")
            );
        }
    }

    // Round-trips the descriptor and the DvInfo that wraps it through both serde formats:
    // JSON (self-describing) and bincode (positional, where an omitted field desyncs the stream).
    #[rstest::rstest]
    #[case::relative(dv_relative())]
    #[case::absolute(dv_absolute())]
    #[case::inline(dv_inline())]
    fn descriptor_and_dv_info_serde_round_trips(#[case] descriptor: DeletionVectorDescriptor) {
        // JSON: storageType is a string; a present offset is a number, an absent one is null.
        let json = serde_json::to_string(&descriptor).unwrap();
        let value: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert!(
            value["storageType"].is_string(),
            "storageType must serialize as a string: {json}"
        );
        match descriptor.offset {
            Some(offset) => assert_eq!(value["offset"].as_i64(), Some(i64::from(offset))),
            None => assert_eq!(
                value.get("offset"),
                Some(&serde_json::Value::Null),
                "{json}"
            ),
        }
        assert_eq!(
            serde_json::from_str::<DeletionVectorDescriptor>(&json).unwrap(),
            descriptor
        );

        // bincode (positional) must round-trip the descriptor and the DvInfo wrapper.
        let bytes = bincode::serialize(&descriptor).unwrap();
        assert_eq!(
            bincode::deserialize::<DeletionVectorDescriptor>(&bytes).unwrap(),
            descriptor
        );
        let dv_info = DvInfo::from(descriptor);
        let bytes = bincode::serialize(&dv_info).unwrap();
        assert_eq!(bincode::deserialize::<DvInfo>(&bytes).unwrap(), dv_info);
    }

    #[cfg(feature = "adaptive-metadata-in-dev")]
    #[test]
    fn descriptor_serde_json_round_trips_unencoded_relative() {
        let descriptor = DeletionVectorDescriptor::try_new(
            DeletionVectorStorageType::PersistedUnencodedRelative,
            "data/deletion_vector_x.bin",
            Some(1),
            4,
            2,
        )
        .unwrap();
        let json = serde_json::to_string(&descriptor).unwrap();
        let value: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(value["storageType"].as_str(), Some("r"), "{json}");
        assert_eq!(
            serde_json::from_str::<DeletionVectorDescriptor>(&json).unwrap(),
            descriptor
        );
    }

    #[test]
    fn test_deletion_vector_absolute_path() {
        let parent = Url::parse("s3://mytable/").unwrap();

        let relative = dv_relative();
        let expected =
            Url::parse("s3://mytable/ab/deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin")
                .unwrap();
        assert_eq!(expected, relative.absolute_path(&parent).unwrap().unwrap());

        let absolute = dv_absolute();
        let expected =
            Url::parse("s3://mytable/deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin")
                .unwrap();
        assert_eq!(expected, absolute.absolute_path(&parent).unwrap().unwrap());

        let inline = dv_inline();
        assert_eq!(None, inline.absolute_path(&parent).unwrap());

        #[cfg(feature = "adaptive-metadata-in-dev")]
        {
            let unencoded = DeletionVectorDescriptor::try_new(
                DeletionVectorStorageType::PersistedUnencodedRelative,
                "data/deletion_vector_x.bin",
                Some(1),
                4,
                2,
            )
            .unwrap();
            let expected = Url::parse("s3://mytable/data/deletion_vector_x.bin").unwrap();
            assert_eq!(expected, unencoded.absolute_path(&parent).unwrap().unwrap());
        }

        let path =
            std::fs::canonicalize(PathBuf::from("./tests/data/table-with-dv-small/")).unwrap();
        let parent = url::Url::from_directory_path(path).unwrap();
        let dv_url = parent
            .join("deletion_vector_61d16c75-6994-46b7-a15b-8b538852e50e.bin")
            .unwrap();
        let example = dv_example();
        assert_eq!(dv_url, example.absolute_path(&parent).unwrap().unwrap());
    }

    // An unencoded-relative path is percent-encoded (preserving `/`) when resolved, so reserved
    // characters survive a round trip through the object store.
    #[cfg(feature = "adaptive-metadata-in-dev")]
    #[rstest::rstest]
    #[case::space("data/leaf a.bin", "s3://mytable/data/leaf%20a.bin")]
    #[case::percent("data/a%b.bin", "s3://mytable/data/a%25b.bin")]
    #[case::hash("data/a#b.bin", "s3://mytable/data/a%23b.bin")]
    #[case::question("data/a?b.bin", "s3://mytable/data/a%3Fb.bin")]
    #[case::non_ascii("data/M\u{fc}nchen.bin", "s3://mytable/data/M%C3%BCnchen.bin")]
    fn unencoded_relative_absolute_path_percent_encodes(
        #[case] path: &str,
        #[case] expected: &str,
    ) {
        let parent = Url::parse("s3://mytable/").unwrap();
        // The struct literal bypasses `try_new`, mirroring the log-replay visitor.
        let dv = dv_with_path(DeletionVectorStorageType::PersistedUnencodedRelative, path);
        assert_eq!(
            Url::parse(expected).unwrap(),
            dv.absolute_path(&parent).unwrap().unwrap()
        );
    }

    // `absolute_path` enforces the table-relative invariant even for descriptors built via a
    // struct literal (as the log-replay visitor does), so a scheme-bearing or rooted path cannot
    // resolve outside the table.
    #[cfg(feature = "adaptive-metadata-in-dev")]
    #[rstest::rstest]
    #[case::scheme("s3://other/dv.bin", "absolute URL")]
    #[case::leading_slash("/abs/dv.bin", "leading '/'")]
    #[case::empty("", "must not be empty")]
    #[case::dot_dot("data/../b.bin", "'..' segment")]
    fn unencoded_relative_absolute_path_rejects_non_relative(
        #[case] path: &str,
        #[case] expected: &str,
    ) {
        let parent = Url::parse("s3://mytable/").unwrap();
        let dv = dv_with_path(DeletionVectorStorageType::PersistedUnencodedRelative, path);
        let err = dv.absolute_path(&parent).unwrap_err().to_string();
        assert!(
            err.contains(expected),
            "error {err:?} did not contain {expected:?}"
        );
    }

    fn dv_with_path(
        storage_type: DeletionVectorStorageType,
        path_or_inline_dv: &str,
    ) -> DeletionVectorDescriptor {
        DeletionVectorDescriptor {
            storage_type,
            path_or_inline_dv: path_or_inline_dv.to_string(),
            offset: Some(1),
            size_in_bytes: 36,
            cardinality: 2,
        }
    }

    #[rstest::rstest]
    // z85 UUID with a random prefix -> `<prefix>/deletion_vector_<uuid>.bin`.
    #[case(
        "ab^-aqEH.-t@S}K{vb[*k^",
        "ab/deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin"
    )]
    // Bare 20-char z85 UUID, no prefix.
    #[case(
        "vBn[lx{q8@P<9BNH/isA",
        "deletion_vector_61d16c75-6994-46b7-a15b-8b538852e50e.bin"
    )]
    fn test_relative_path_decodes(#[case] encoded: &str, #[case] expected: &str) {
        let dv = dv_with_path(DeletionVectorStorageType::PersistedRelative, encoded);
        assert_eq!(dv.relative_path().unwrap(), expected);
    }

    #[rstest::rstest]
    // Non-relative storage types are rejected by the guard.
    #[case(
        DeletionVectorStorageType::PersistedAbsolute,
        "s3://mytable/deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin",
        "only valid for PersistedRelative"
    )]
    #[case(
        DeletionVectorStorageType::Inline,
        "^Bg9^0rr910000000000iXQKl0rr91000f55c8Xg0@@D72lkbi5=-{L",
        "only valid for PersistedRelative"
    )]
    #[cfg_attr(
        feature = "adaptive-metadata-in-dev",
        case(
            DeletionVectorStorageType::PersistedUnencodedRelative,
            "data/deletion_vector_x.bin",
            "only valid for PersistedRelative"
        )
    )]
    // Path shorter than the 20-byte z85 UUID suffix.
    #[case(
        DeletionVectorStorageType::PersistedRelative,
        "short",
        "Invalid length"
    )]
    // A non-ASCII byte straddling the trailing-20-byte window must error, not panic. `é` is two
    // bytes, so this 21-byte path leaves `prefix_len == 1` inside the multi-byte `é`; byte-slicing
    // (vs the pre-fix char-slicing) errors cleanly instead of panicking.
    #[case(
        DeletionVectorStorageType::PersistedRelative,
        "éaaaaaaaaaaaaaaaaaaa",
        "Failed to decode DV uuid"
    )]
    fn test_relative_path_errors(
        #[case] storage_type: DeletionVectorStorageType,
        #[case] path_or_inline_dv: &str,
        #[case] expected_error: &str,
    ) {
        let dv = dv_with_path(storage_type, path_or_inline_dv);
        let err = dv.relative_path().unwrap_err().to_string();
        assert!(
            err.contains(expected_error),
            "error {err:?} did not contain {expected_error:?}"
        );
    }

    #[test]
    fn test_magic_number_constants() {
        assert_eq!(ROARING_BITMAP_PORTABLE_MAGIC, 1681511377);
        assert_eq!(ROARING_BITMAP_NATIVE_MAGIC, 1681511376);
    }

    #[test]
    fn test_inline_read() {
        let inline = dv_inline();
        let sync_engine = SyncEngine::new();
        let storage = sync_engine.storage_handler();
        let parent = Url::parse("http://not.used").unwrap();
        let tree_map = inline.read(storage, &parent).unwrap();
        assert_eq!(tree_map.len(), 6);
        for i in [3, 4, 7, 11, 18, 29] {
            assert!(tree_map.contains(i));
        }
        for i in [1, 2, 8, 17, 55, 200] {
            assert!(!tree_map.contains(i));
        }
    }

    #[rstest::rstest]
    #[case::empty(vec![], "at least 4 bytes")]
    #[case::one_byte(vec![0], "at least 4 bytes")]
    #[case::two_bytes(vec![0, 1], "at least 4 bytes")]
    #[case::three_bytes(vec![0, 1, 2], "at least 4 bytes")]
    #[case::invalid_magic(vec![0, 0, 0, 0], "Invalid magic")]
    fn test_inline_read_rejects_malformed_payload(
        #[case] bytes: Vec<u8>,
        #[case] expected_error: &str,
    ) {
        let encoded = z85::encode(&bytes);
        let inline = DeletionVectorDescriptor::try_new(
            DeletionVectorStorageType::Inline,
            encoded,
            None,
            bytes.len() as i32,
            0,
        )
        .unwrap();
        let sync_engine = SyncEngine::new();
        let storage = sync_engine.storage_handler();
        let parent = Url::parse("http://not.used").unwrap();

        let error = inline.read(storage, &parent).unwrap_err();
        assert!(matches!(
            &error,
            Error::Kernel(KernelError::DeletionVector(_))
        ));
        assert!(
            error.to_string().contains(expected_error),
            "expected error containing {expected_error:?}, got {error}"
        );
    }

    #[test]
    fn test_inline_native_serialization_error() {
        // Construct an inline DV payload whose first 4 bytes (little-endian) are the
        // native serialization magic (1681511376). The `read` method should return
        // a DeletionVector error indicating native serialization isn't supported.
        let sync_engine = SyncEngine::new();
        let storage = sync_engine.storage_handler();
        let parent = Url::parse("http://not.used").unwrap();

        let mut bytes = Vec::new();
        // native serialization magic (little-endian)
        bytes.extend_from_slice(&1681511376u32.to_le_bytes());
        // some trailing bytes (content not important for this test)
        bytes.extend_from_slice(&[1u8, 2, 3, 4]);

        let encoded = z85::encode(&bytes);

        let inline = DeletionVectorDescriptor {
            storage_type: DeletionVectorStorageType::Inline,
            path_or_inline_dv: encoded,
            offset: None,
            size_in_bytes: bytes.len() as i32,
            cardinality: 0,
        };

        let err = inline.read(storage, &parent).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("Native serialization in inline bitmaps is not yet supported"));
    }

    #[rstest::rstest]
    #[case::size(false, false)]
    #[case::framing_precedes_size(true, false)]
    #[case::size_precedes_magic(false, true)]
    fn deletion_vector_size_classification_preserves_precedence(
        #[case] invalid_framing: bool,
        #[case] invalid_magic: bool,
    ) {
        // GIVEN: a DV with a wrong stored size and optionally invalid framing or bitmap magic.
        let dir = tempfile::tempdir().unwrap();
        let parent = Url::from_directory_path(dir.path()).unwrap();
        let descriptor = dv_example();
        let mut bytes = std::fs::read(
            "tests/data/table-with-dv-small/deletion_vector_61d16c75-6994-46b7-a15b-8b538852e50e.bin"
        ).unwrap();
        bytes[1..5].copy_from_slice(&99_u32.to_be_bytes());
        if invalid_framing {
            bytes[0] = 2;
        }
        if invalid_magic {
            bytes[5..9].fill(0);
        }
        let path = descriptor.absolute_path(&parent).unwrap().unwrap();
        std::fs::write(path.to_file_path().unwrap(), bytes).unwrap();
        let engine = SyncEngine::new();
        // WHEN: the descriptor reads the corrupted DV bytes.
        let error = descriptor
            .read(engine.storage_handler(), &parent)
            .unwrap_err();
        // THEN: framing errors take precedence, while size errors retain their path and source.
        if invalid_framing {
            assert!(matches!(
                error,
                Error::Kernel(KernelError::DeletionVector(_))
            ));
        } else {
            let Error::Delta(error) = error else {
                panic!("expected Delta size error")
            };
            assert_eq!(error.name(), "DELTA_DELETION_VECTOR_SIZE_MISMATCH");
            assert_eq!(error.sql_state(), Some("XXKDS"));
            assert!(error.parameters().is_empty());
            let source = std::error::Error::source(&error)
                .unwrap()
                .downcast_ref::<KernelError>()
                .unwrap();
            assert!(
                matches!(source, KernelError::DeletionVector(message) if message.contains(path.as_str()) && message.contains("99"))
            );
            let info = DvInfo {
                deletion_vector: Some(descriptor),
            };
            assert!(matches!(
                info.get_row_indexes(&engine, &parent),
                Err(Error::Delta(_))
            ));
        }
    }

    #[rstest::rstest]
    #[case::checksum(false, false)]
    #[case::framing_precedes_checksum(true, false)]
    #[case::magic_precedes_checksum(false, true)]
    fn deletion_vector_checksum_classification_preserves_precedence(
        #[case] invalid_framing: bool,
        #[case] invalid_magic: bool,
    ) {
        // GIVEN: a DV with a bad checksum and optionally invalid framing or bitmap magic.
        let dir = tempfile::tempdir().unwrap();
        let parent = Url::from_directory_path(dir.path()).unwrap();
        let descriptor = dv_example();
        let mut bytes = std::fs::read(
            "tests/data/table-with-dv-small/deletion_vector_61d16c75-6994-46b7-a15b-8b538852e50e.bin"
        ).unwrap();
        let crc_start = 5 + descriptor.size_in_bytes as usize;
        bytes[crc_start] ^= 1;
        if invalid_framing {
            bytes[0] = 2;
        }
        if invalid_magic {
            bytes[5..9].fill(0);
        }
        let path = descriptor.absolute_path(&parent).unwrap().unwrap();
        std::fs::write(path.to_file_path().unwrap(), bytes).unwrap();
        // WHEN: the descriptor reads the corrupted DV bytes.
        let error = descriptor
            .read(SyncEngine::new().storage_handler(), &parent)
            .unwrap_err();
        // THEN: framing and magic errors take precedence over the source-preserving checksum error.
        if invalid_framing || invalid_magic {
            assert!(matches!(
                error,
                Error::Kernel(KernelError::DeletionVector(_))
            ));
        } else {
            let Error::Delta(error) = error else {
                panic!("expected Delta checksum error")
            };
            assert_eq!(error.name(), "DELTA_DELETION_VECTOR_CHECKSUM_MISMATCH");
            assert_eq!(error.sql_state(), Some("XXKDS"));
            assert!(error.parameters().is_empty());
            let source = std::error::Error::source(&error)
                .unwrap()
                .downcast_ref::<KernelError>()
                .unwrap();
            assert!(
                matches!(source, KernelError::DeletionVector(message) if message.contains(path.as_str()) && message.contains("CRC32"))
            );
        }
    }

    #[test]
    fn test_deletion_vector_read() {
        let path =
            std::fs::canonicalize(PathBuf::from("./tests/data/table-with-dv-small/")).unwrap();
        let parent = url::Url::from_directory_path(path).unwrap();
        let sync_engine = SyncEngine::new();
        let storage = sync_engine.storage_handler();

        let example = dv_example();
        let tree_map = example.read(storage.clone(), &parent).unwrap();

        let expected: Vec<u64> = vec![0, 9];
        let found = tree_map.iter().collect::<Vec<_>>();
        assert_eq!(found, expected)
    }

    // Absolute-path descriptor for the checked-in Iceberg Puffin fixture, with the given offset.
    // `size_in_bytes` is the magic + bitmap size (Iceberg's 44-byte blob minus the 8-byte
    // length-prefix + CRC framing). `parent` is unused for an absolute-path descriptor.
    fn puffin_fixture_dv(offset: Option<i32>) -> (DeletionVectorDescriptor, Url) {
        let path = std::fs::canonicalize(
            "./tests/data/deletion-vector-puffin/deletion-vector-61d16c75.puffin",
        )
        .unwrap();
        let parent = Url::from_directory_path(path.parent().unwrap()).unwrap();
        let dv = DeletionVectorDescriptor {
            storage_type: DeletionVectorStorageType::PersistedAbsolute,
            path_or_inline_dv: Url::from_file_path(&path).unwrap().to_string(),
            offset,
            size_in_bytes: 36,
            cardinality: 2,
        };
        (dv, parent)
    }

    // A DV blob is byte-identical in a Delta DV file and an Iceberg Puffin file; only the framing
    // around it differs (a 1-byte `0x01` version header vs. the 4-byte `PFA1` magic plus a footer).
    // Reads the blob out of a real Iceberg Puffin file (produced by iceberg-rust's PuffinWriter)
    // and confirms it yields the same bitmap as the Delta fixture.
    #[test]
    fn test_deletion_vector_read_puffin_framed() {
        // The blob starts just after the 4-byte `PFA1` magic.
        let (dv, parent) = puffin_fixture_dv(Some(4));
        let tree_map = dv
            .read(SyncEngine::new().storage_handler(), &parent)
            .unwrap();
        assert_eq!(tree_map.iter().collect::<Vec<_>>(), vec![0, 9]);
    }

    // A blob inside a Puffin file starts past the `PFA1` magic: an offset within the magic is
    // refused rather than misread, and an absent offset (0) reads the magic as the blob's size.
    #[rstest::rstest]
    #[case::within_magic(Some(2), "requires an explicit offset")]
    #[case::absent(None, "size mismatch")]
    fn test_deletion_vector_read_puffin_requires_offset(
        #[case] offset: Option<i32>,
        #[case] expected: &str,
    ) {
        let (dv, parent) = puffin_fixture_dv(offset);
        assert_result_error_with_message(
            dv.read(SyncEngine::new().storage_handler(), &parent),
            expected,
        );
    }

    // A file whose header is neither the Delta version (`0x01`) nor the Puffin magic is still
    // rejected rather than read at an arbitrary offset.
    #[test]
    fn test_deletion_vector_read_rejects_unknown_framing() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path()
                .join("deletion_vector_61d16c75-6994-46b7-a15b-8b538852e50e.bin"),
            [0x02u8; 48],
        )
        .unwrap();
        let parent = Url::from_directory_path(dir.path()).unwrap();
        assert_result_error_with_message(
            dv_example().read(SyncEngine::new().storage_handler(), &parent),
            "Invalid version 2",
        );
    }

    #[rstest::rstest]
    fn engine_deletion_vector_reads_inherit_cancellation(#[values(false, true)] cancelled: bool) {
        let path = std::fs::canonicalize("tests/data/table-with-dv-small").unwrap();
        let parent = Url::from_directory_path(path).unwrap();
        let token = Arc::new(TestCancellationToken::default());
        if cancelled {
            token.cancel();
        }
        let engine = CancellableEngine::new(&SyncEngine::new(), token);
        let descriptor = dv_example();
        let info = DvInfo {
            deletion_vector: Some(descriptor.clone()),
        };
        let rows = info.get_row_indexes(&engine, &parent);
        let selection = crate::scan::selection_vector(&engine, &descriptor, &parent);
        if cancelled {
            assert!(matches!(rows, Err(Error::Kernel(KernelError::Cancelled))));
            assert!(matches!(
                selection,
                Err(Error::Kernel(KernelError::Cancelled))
            ));
        } else {
            assert_eq!(rows.unwrap().unwrap(), [0, 9]);
            assert_eq!(
                selection
                    .unwrap()
                    .iter()
                    .filter(|selected| !**selected)
                    .count(),
                2
            );
        }
    }

    // Reads through a `StorageHandler` to show the percent-encoded URL finds the raw-named object.
    // Only a space is used: object_store's local filesystem stores `#`, `%` and non-ASCII bytes
    // percent-encoded on disk, so a raw-named file with them is unreachable through it.
    #[cfg(feature = "adaptive-metadata-in-dev")]
    #[test]
    fn unencoded_relative_read_resolves_encoded_characters() {
        let table_dir = tempfile::tempdir().unwrap();
        let raw_path = "data/dv a b.bin";
        std::fs::create_dir(table_dir.path().join("data")).unwrap();
        std::fs::copy(
            "./tests/data/table-with-dv-small/deletion_vector_61d16c75-6994-46b7-a15b-8b538852e50e.bin",
            table_dir.path().join(raw_path),
        )
        .unwrap();
        let parent = Url::from_directory_path(table_dir.path()).unwrap();
        let storage = SyncEngine::new().storage_handler();
        let dv = DeletionVectorDescriptor {
            storage_type: DeletionVectorStorageType::PersistedUnencodedRelative,
            path_or_inline_dv: raw_path.to_string(),
            ..dv_example()
        };

        let tree_map = dv.read(storage, &parent).unwrap();
        assert_eq!(tree_map.iter().collect::<Vec<_>>(), vec![0, 9]);
    }

    // this test is ignored by default as it's expensive to allocate such big vecs full of `true`.
    // you can run it via: cargo test actions::deletion_vector::tests::test_dv_to_bools --
    // --ignored
    #[test]
    #[ignore]
    fn test_dv_to_bools() {
        let mut rb = RoaringTreemap::new();
        rb.insert(0);
        rb.insert(2);
        rb.insert(7);
        rb.insert(30854);
        rb.insert(4294967297);
        rb.insert(4294967300);
        let bools = super::deletion_treemap_to_bools(rb);
        let mut expected = vec![true; 4294967301];
        expected[0] = false;
        expected[2] = false;
        expected[7] = false;
        expected[30854] = false;
        expected[4294967297] = false;
        expected[4294967300] = false;
        assert_eq!(bools, expected);
    }

    // Unlike [`test_dv_to_bools`], this test is not ignored because the large zero-initialized
    // selection vector is fast to allocate. It just gets a bunch of empty pages from the OS.
    // [`tet_dv_to_bools`] is slow because we must set every element to `true`.
    #[test]
    fn test_sv_to_bools() {
        let mut rb = RoaringTreemap::new();
        rb.insert(0);
        rb.insert(2);
        rb.insert(7);
        rb.insert(30854);
        rb.insert(4294967297);
        rb.insert(4294967300);
        let bools = super::selection_treemap_to_bools(rb);
        let mut expected = vec![false; 4294967301];
        expected[0] = true;
        expected[2] = true;
        expected[7] = true;
        expected[30854] = true;
        expected[4294967297] = true;
        expected[4294967300] = true;
        assert_eq!(bools, expected);
    }

    #[test]
    fn test_dv_row_indexes() {
        let example = dv_inline();
        let sync_engine = SyncEngine::new();
        let storage = sync_engine.storage_handler();
        let parent = Url::parse("http://not.used").unwrap();
        let row_idx = example.row_indexes(storage, &parent).unwrap();

        assert_eq!(row_idx.len(), 6);
        assert_eq!(&row_idx, &[3, 4, 7, 11, 18, 29]);
    }

    #[test]
    fn test_deletion_vector_storage_type_from_str_valid() {
        // Test valid single character codes
        assert_eq!(
            "u".parse::<DeletionVectorStorageType>().unwrap(),
            DeletionVectorStorageType::PersistedRelative
        );
        assert_eq!(
            "i".parse::<DeletionVectorStorageType>().unwrap(),
            DeletionVectorStorageType::Inline
        );
        assert_eq!(
            "p".parse::<DeletionVectorStorageType>().unwrap(),
            DeletionVectorStorageType::PersistedAbsolute
        );
        #[cfg(feature = "adaptive-metadata-in-dev")]
        assert_eq!(
            "r".parse::<DeletionVectorStorageType>().unwrap(),
            DeletionVectorStorageType::PersistedUnencodedRelative
        );
    }

    #[test]
    fn test_deletion_vector_storage_type_from_str_invalid() {
        // Test invalid codes return errors
        assert!("x".parse::<DeletionVectorStorageType>().is_err());
        assert!("U".parse::<DeletionVectorStorageType>().is_err());
        assert!("I".parse::<DeletionVectorStorageType>().is_err());
        assert!("P".parse::<DeletionVectorStorageType>().is_err());
        assert!("".parse::<DeletionVectorStorageType>().is_err());
        assert!("invalid".parse::<DeletionVectorStorageType>().is_err());
        assert!(
            "PersistedRelative"
                .parse::<DeletionVectorStorageType>()
                .is_err()
        );
        assert!("Inline".parse::<DeletionVectorStorageType>().is_err());
        assert!(
            "PersistedAbsolute"
                .parse::<DeletionVectorStorageType>()
                .is_err()
        );
        #[cfg(not(feature = "adaptive-metadata-in-dev"))]
        assert!("r".parse::<DeletionVectorStorageType>().is_err());
    }

    #[test]
    fn test_deletion_vector_storage_type_from_str_error_message() {
        // Test that error messages contain the invalid input
        let result = "invalid".parse::<DeletionVectorStorageType>();
        assert!(result.is_err());
        let error_msg = result.unwrap_err().to_string();
        assert!(error_msg.contains("invalid"));
        assert!(error_msg.contains("Unsupported deletion vector format option"));
    }

    #[test]
    fn test_deletion_vector_storage_type_roundtrip() {
        // Test that Display -> FromStr roundtrip works
        let variants = [
            DeletionVectorStorageType::PersistedRelative,
            DeletionVectorStorageType::Inline,
            DeletionVectorStorageType::PersistedAbsolute,
        ];

        for variant in variants {
            let string_repr = variant.to_string();
            let parsed = string_repr.parse::<DeletionVectorStorageType>().unwrap();
            assert_eq!(variant, parsed);
        }

        #[cfg(feature = "adaptive-metadata-in-dev")]
        {
            let variant = DeletionVectorStorageType::PersistedUnencodedRelative;
            assert_eq!(variant.to_string(), "r");
            assert_eq!(
                variant
                    .to_string()
                    .parse::<DeletionVectorStorageType>()
                    .unwrap(),
                variant
            );
        }
    }

    // `expected` is the normalized `<marker><path>[@<offset>]` identity against `table_root`.
    #[rstest::rstest]
    #[case::uuid_relative(
        DeletionVectorStorageType::PersistedRelative,
        "ab^-aqEH.-t@S}K{vb[*k^",
        Some(4),
        "s3://mytable/",
        "rab/deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin@4"
    )]
    #[cfg_attr(
        feature = "adaptive-metadata-in-dev",
        case::unencoded_relative(
            DeletionVectorStorageType::PersistedUnencodedRelative,
            "data/deletion_vector_x.bin",
            Some(2),
            "s3://mytable/",
            "rdata/deletion_vector_x.bin@2"
        )
    )]
    #[case::absolute_under_root(
        DeletionVectorStorageType::PersistedAbsolute,
        "s3://mytable/data/dv.bin",
        Some(1),
        "s3://mytable/",
        "rdata/dv.bin@1"
    )]
    #[case::absolute_under_nested_root(
        DeletionVectorStorageType::PersistedAbsolute,
        "s3://bucket/t/data/dv.bin",
        None,
        "s3://bucket/t/",
        "rdata/dv.bin"
    )]
    #[case::absolute_encoded_space_decoded(
        DeletionVectorStorageType::PersistedAbsolute,
        "s3://mytable/a%20b/dv.bin",
        None,
        "s3://mytable/",
        "ra b/dv.bin"
    )]
    #[case::absolute_alternate_root_encoding(
        DeletionVectorStorageType::PersistedAbsolute,
        "s3://bucket/%74/dv.bin",
        None,
        "s3://bucket/t/",
        "rdv.bin"
    )]
    #[case::absolute_different_host(
        DeletionVectorStorageType::PersistedAbsolute,
        "s3://other-bucket/dv.bin",
        Some(1),
        "s3://mytable/",
        "ps3://other-bucket/dv.bin@1"
    )]
    #[case::absolute_different_scheme(
        DeletionVectorStorageType::PersistedAbsolute,
        "gs://mytable/dv.bin",
        None,
        "s3://mytable/",
        "pgs://mytable/dv.bin"
    )]
    #[case::absolute_parent_of_root(
        DeletionVectorStorageType::PersistedAbsolute,
        "s3://bucket/x",
        None,
        "s3://bucket/x/y/",
        "ps3://bucket/x"
    )]
    #[case::absolute_sibling_of_root(
        DeletionVectorStorageType::PersistedAbsolute,
        "s3://bucket/other/dv.bin",
        None,
        "s3://bucket/t/",
        "ps3://bucket/other/dv.bin"
    )]
    #[case::absolute_sibling_sharing_root_prefix(
        DeletionVectorStorageType::PersistedAbsolute,
        "s3://bucket/table2/dv.bin",
        None,
        "s3://bucket/table/",
        "ps3://bucket/table2/dv.bin"
    )]
    #[case::absolute_equal_to_root(
        DeletionVectorStorageType::PersistedAbsolute,
        "s3://bucket/t/",
        None,
        "s3://bucket/t/",
        "ps3://bucket/t/"
    )]
    #[case::absolute_with_query(
        DeletionVectorStorageType::PersistedAbsolute,
        "s3://mytable/dv.bin?x=1",
        None,
        "s3://mytable/",
        "ps3://mytable/dv.bin?x=1"
    )]
    #[case::absolute_with_fragment(
        DeletionVectorStorageType::PersistedAbsolute,
        "s3://mytable/dv.bin#x",
        None,
        "s3://mytable/",
        "ps3://mytable/dv.bin#x"
    )]
    #[case::absolute_encoded_hash_decoded(
        DeletionVectorStorageType::PersistedAbsolute,
        "s3://mytable/dv.bin%23x",
        None,
        "s3://mytable/",
        "rdv.bin#x"
    )]
    #[case::absolute_invalid_utf8_stays_absolute(
        DeletionVectorStorageType::PersistedAbsolute,
        "s3://mytable/%FF.bin",
        None,
        "s3://mytable/",
        "ps3://mytable/%FF.bin"
    )]
    #[case::absolute_other_container_same_account(
        DeletionVectorStorageType::PersistedAbsolute,
        "abfss://c1@acct.dfs.core.windows.net/t/dv.bin",
        None,
        "abfss://c2@acct.dfs.core.windows.net/t/",
        "pabfss://c1@acct.dfs.core.windows.net/t/dv.bin"
    )]
    #[case::absolute_out_of_root_kept_encoded(
        DeletionVectorStorageType::PersistedAbsolute,
        "s3://other/a%20b/dv.bin",
        None,
        "s3://mytable/",
        "ps3://other/a%20b/dv.bin"
    )]
    #[case::uuid_relative_absent_offset(
        DeletionVectorStorageType::PersistedRelative,
        "ab^-aqEH.-t@S}K{vb[*k^",
        None,
        "s3://mytable/",
        "rab/deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin"
    )]
    #[case::inline(
        DeletionVectorStorageType::Inline,
        "ABC",
        None,
        "s3://mytable/",
        "iABC"
    )]
    fn test_normalized_unique_id_from_parts(
        #[case] storage_type: DeletionVectorStorageType,
        #[case] path_or_inline_dv: &str,
        #[case] offset: Option<i32>,
        #[case] table_root: &str,
        #[case] expected: &str,
    ) {
        let table_root = Url::parse(table_root).unwrap();
        let id = DeletionVectorDescriptor::normalized_unique_id_from_parts(
            storage_type,
            path_or_inline_dv,
            offset,
            &table_root,
        )
        .unwrap();
        assert_eq!(id, expected);
    }

    #[rstest::rstest]
    #[case::uuid_relative_too_short(
        DeletionVectorStorageType::PersistedRelative,
        "ab",
        "s3://mytable/",
        "Invalid length 2 for \"ab\""
    )]
    #[case::absolute_not_a_url(
        DeletionVectorStorageType::PersistedAbsolute,
        "not a url",
        "s3://mytable/",
        "must parse as a URL: not a url"
    )]
    #[case::root_without_trailing_slash(
        DeletionVectorStorageType::PersistedAbsolute,
        "s3://bucket/table2/dv.bin",
        "s3://bucket/table",
        "Invalid table location: s3://bucket/table"
    )]
    fn test_normalized_unique_id_from_parts_errors(
        #[case] storage_type: DeletionVectorStorageType,
        #[case] path_or_inline_dv: &str,
        #[case] table_root: &str,
        #[case] expected_message: &str,
    ) {
        let table_root = Url::parse(table_root).unwrap();
        let result = DeletionVectorDescriptor::normalized_unique_id_from_parts(
            storage_type,
            path_or_inline_dv,
            None,
            &table_root,
        );
        assert_result_error_with_message(result, expected_message);
    }

    #[test]
    fn test_deletion_vector_path_uniqueness() {
        // Verify that two DeletionVectorPath instances created with the same arguments
        // produce different absolute paths due to unique UUIDs
        let table_path = Url::parse("file:///tmp/test_table/").unwrap();
        let prefix = String::from("deletion_vectors");

        let dv_path1 = DeletionVectorPath::new(table_path.clone(), prefix.clone());
        let dv_path2 = DeletionVectorPath::new(table_path.clone(), prefix.clone());

        let abs_path1 = dv_path1.absolute_path().unwrap();
        let abs_path2 = dv_path2.absolute_path().unwrap();

        // The absolute paths should be different because each DeletionVectorPath
        // gets a unique UUID
        assert_ne!(abs_path1, abs_path2);
        assert_ne!(
            dv_path1.encoded_relative_path(),
            dv_path2.encoded_relative_path()
        );
    }

    #[test]
    fn test_deletion_vector_path_absolute_path_with_prefix() {
        let table_path = Url::parse("file:///tmp/test_table/").unwrap();
        let prefix = String::from("dv");
        let known_uuid = uuid::Uuid::parse_str("abcdef01-2345-6789-abcd-ef0123456789").unwrap();

        let dv_path = DeletionVectorPath::new_with_uuid(table_path.clone(), prefix, known_uuid);
        let abs_path = dv_path.absolute_path().unwrap();

        // Verify the exact path with known UUID
        let expected =
            "file:///tmp/test_table/dv/deletion_vector_abcdef01-2345-6789-abcd-ef0123456789.bin";
        assert_eq!(abs_path.as_str(), expected);
    }

    // @spec CORE-SRD-DEL-003
    #[rstest::rstest]
    #[case::percent_and_punctuation("p%25 #+", "p%2525%20%23+")]
    #[case::nested("north/p%2F #+", "north/p%252F%20%23+")]
    #[case::unicode("café", "caf%C3%A9")]
    fn relative_dv_reader_and_writer_address_the_literal_prefix(
        #[case] prefix: &str,
        #[case] encoded_prefix: &str,
    ) {
        let table = Url::parse("s3://bucket/table/").unwrap();
        let uuid = uuid::Uuid::parse_str("65aa7c91-3872-44f3-acc3-390b2a9e8945").unwrap();
        let writer = DeletionVectorPath::new_with_uuid(table.clone(), prefix.into(), uuid);
        let descriptor = DeletionVectorDescriptor::try_new(
            DeletionVectorStorageType::PersistedRelative,
            writer.encoded_relative_path(),
            Some(1),
            36,
            2,
        )
        .unwrap();
        let expected = format!("s3://bucket/table/{encoded_prefix}/deletion_vector_{uuid}.bin");
        assert_eq!(
            descriptor.absolute_path(&table).unwrap().unwrap().as_str(),
            expected,
            "reader URI"
        );
        assert_eq!(
            writer.absolute_path().unwrap().as_str(),
            expected,
            "writer URI"
        );
    }

    #[test]
    fn test_deletion_vector_path_absolute_path_with_known_uuid() {
        // Test with a known UUID to verify exact path construction
        let table_path = Url::parse("file:///tmp/test_table/").unwrap();
        let prefix = String::from("dv");
        let known_uuid = uuid::Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap();

        let dv_path = DeletionVectorPath::new_with_uuid(table_path, prefix, known_uuid);
        let abs_path = dv_path.absolute_path().unwrap();

        // Verify the exact path is constructed correctly
        let expected_path =
            "file:///tmp/test_table/dv/deletion_vector_550e8400-e29b-41d4-a716-446655440000.bin";
        assert_eq!(abs_path.as_str(), expected_path);

        // Verify the encoded_relative_path is exactly as expected (prefix + z85 encoded UUID: 20
        // chars)
        let encoded = dv_path.encoded_relative_path();
        assert_eq!(encoded, "dvrsTVZ&*Sl-RXRWjryu/!");
    }

    #[test]
    fn test_deletion_vector_path_absolute_path_with_known_uuid_empty_prefix() {
        // Test with a known UUID and empty prefix
        let table_path = Url::parse("file:///tmp/test_table/").unwrap();
        let prefix = String::from("");
        let known_uuid = uuid::Uuid::parse_str("123e4567-e89b-12d3-a456-426614174000").unwrap();

        let dv_path = DeletionVectorPath::new_with_uuid(table_path, prefix, known_uuid);
        let abs_path = dv_path.absolute_path().unwrap();

        // Verify the exact path is constructed correctly without prefix directory
        let expected_path =
            "file:///tmp/test_table/deletion_vector_123e4567-e89b-12d3-a456-426614174000.bin";
        assert_eq!(abs_path.as_str(), expected_path);

        // Verify the encoded_relative_path is exactly as expected (z85 encoded UUID: 20 chars)
        let encoded = dv_path.encoded_relative_path();
        assert_eq!(encoded, "5<w-%>:JjlQ/G/]6C<1m");
    }

    #[rstest::rstest]
    #[case::inline_with_offset(DeletionVectorStorageType::Inline, "ABC", Some(0), 4, 1, "inline")]
    #[case::persisted_relative_short_path(
        DeletionVectorStorageType::PersistedRelative,
        "short",
        Some(1),
        4,
        1,
        "20 bytes"
    )]
    #[case::persisted_relative_invalid_z85(
        DeletionVectorStorageType::PersistedRelative,
        // 20 bytes but `_` is outside the z85 alphabet, so z85::decode fails.
        "____________________",
        Some(1),
        4,
        1,
        "z85"
    )]
    #[case::persisted_relative_non_ascii(
        DeletionVectorStorageType::PersistedRelative,
        // 22 bytes (`euro` U+20AC is 3 bytes) with `len - 20 = 2` landing inside the
        // multi-byte codepoint; byte-slicing keeps this from panicking and z85 rejects
        // the non-ASCII payload.
        "a\u{20ac}aaaaaaaaaaaaaaaaaa",
        Some(1),
        4,
        1,
        "z85"
    )]
    #[case::persisted_absolute_non_url(
        DeletionVectorStorageType::PersistedAbsolute,
        "not a url",
        Some(1),
        4,
        1,
        "URL"
    )]
    #[cfg_attr(
        feature = "adaptive-metadata-in-dev",
        case::unencoded_relative_empty(
            DeletionVectorStorageType::PersistedUnencodedRelative,
            "",
            Some(1),
            4,
            1,
            "must not be empty"
        )
    )]
    #[cfg_attr(
        feature = "adaptive-metadata-in-dev",
        case::unencoded_relative_leading_slash(
            DeletionVectorStorageType::PersistedUnencodedRelative,
            "/abs/dv.bin",
            Some(1),
            4,
            1,
            "leading '/'"
        )
    )]
    #[cfg_attr(
        feature = "adaptive-metadata-in-dev",
        case::unencoded_relative_absolute_url(
            DeletionVectorStorageType::PersistedUnencodedRelative,
            "s3://bucket/dv.bin",
            Some(1),
            4,
            1,
            "absolute URL"
        )
    )]
    #[case::negative_size(
        DeletionVectorStorageType::Inline, "ABC", None, -1, 0, "size_in_bytes"
    )]
    #[case::negative_cardinality(
        DeletionVectorStorageType::Inline, "ABC", None, 4, -1, "cardinality"
    )]
    #[case::negative_offset(
        DeletionVectorStorageType::PersistedAbsolute, "file:///tmp/dv.bin", Some(-1), 4, 1, "offset"
    )]
    fn dv_descriptor_try_new_rejects_invalid(
        #[case] storage_type: DeletionVectorStorageType,
        #[case] path: &str,
        #[case] offset: Option<i32>,
        #[case] size_in_bytes: i32,
        #[case] cardinality: i64,
        #[case] expected_substr: &str,
    ) {
        let err = DeletionVectorDescriptor::try_new(
            storage_type,
            path,
            offset,
            size_in_bytes,
            cardinality,
        )
        .expect_err("expected validation error");
        assert!(
            err.to_string().contains(expected_substr),
            "expected error containing {expected_substr:?}, got: {err}"
        );
    }

    #[test]
    fn dv_descriptor_try_new_round_trips_fields() {
        let descriptor = DeletionVectorDescriptor::try_new(
            DeletionVectorStorageType::PersistedAbsolute,
            "file:///tmp/dv.bin",
            Some(7),
            42,
            9,
        )
        .expect("valid descriptor");

        assert_eq!(
            descriptor.storage_type,
            DeletionVectorStorageType::PersistedAbsolute
        );
        assert_eq!(descriptor.path_or_inline_dv, "file:///tmp/dv.bin");
        assert_eq!(descriptor.offset, Some(7));
        assert_eq!(descriptor.size_in_bytes, 42);
        assert_eq!(descriptor.cardinality, 9);
    }
}

#[cfg(test)]
mod blob_tests {
    use std::sync::{Arc, Mutex};

    use bytes::Bytes;
    use roaring::RoaringTreemap;
    use rstest::rstest;
    use url::Url;

    use super::*;
    use crate::engine::DelegatingEngine;
    use crate::engine::sync::SyncEngine;
    use crate::{FileMeta, FileSlice, KernelResultIterator};

    const FIXTURE: &str =
        "tests/data/table-with-dv-small/deletion_vector_61d16c75-6994-46b7-a15b-8b538852e50e.bin";

    /// The fixture's single blob: its size field, magic, bitmap and checksum.
    fn fixture_blob() -> Vec<u8> {
        std::fs::read(FIXTURE).unwrap()[1..1 + 4 + 36 + 4].to_vec()
    }

    fn descriptor(offset: Option<i32>) -> DeletionVectorDescriptor {
        DeletionVectorDescriptor {
            storage_type: DeletionVectorStorageType::PersistedRelative,
            path_or_inline_dv: "vBn[lx{q8@P<9BNH/isA".to_string(),
            offset,
            size_in_bytes: 36,
            cardinality: 2,
        }
    }

    /// Writes `file` where `descriptor` resolves under a fresh table directory.
    fn write(descriptor: &DeletionVectorDescriptor, file: &[u8]) -> (tempfile::TempDir, Url) {
        let dir = tempfile::tempdir().unwrap();
        let parent = Url::from_directory_path(dir.path()).unwrap();
        let path = descriptor.absolute_path(&parent).unwrap().unwrap();
        std::fs::write(path.to_file_path().unwrap(), file).unwrap();
        (dir, parent)
    }

    type Ranges = Arc<Mutex<Vec<FileSlice>>>;

    /// Records the byte ranges read.
    struct RecordingRanges {
        inner: Arc<dyn StorageHandler>,
        ranges: Ranges,
    }

    impl StorageHandler for RecordingRanges {
        fn list_from(
            &self,
            path: &Url,
            end: Option<&Url>,
        ) -> KernelResult<Box<dyn KernelResultIterator<FileMeta>>> {
            self.inner.list_from(path, end)
        }
        fn read_files(
            &self,
            files: Vec<FileSlice>,
        ) -> KernelResult<Box<dyn KernelResultIterator<Bytes>>> {
            self.ranges.lock().unwrap().extend(files.iter().cloned());
            self.inner.read_files(files)
        }
        fn copy_atomic(&self, src: &Url, dest: &Url) -> KernelResult<()> {
            self.inner.copy_atomic(src, dest)
        }
        fn put(&self, path: &Url, data: Bytes, overwrite: bool) -> KernelResult<()> {
            self.inner.put(path, data, overwrite)
        }
        fn head(&self, path: &Url) -> KernelResult<FileMeta> {
            self.inner.head(path)
        }
        fn delete(&self, path: &Url) -> KernelResult<()> {
            self.inner.delete(path)
        }
    }

    fn recording_engine() -> (DelegatingEngine, Ranges) {
        let inner = Arc::new(SyncEngine::new());
        let ranges = Ranges::default();
        let storage = RecordingRanges {
            inner: inner.storage_handler(),
            ranges: ranges.clone(),
        };
        (
            DelegatingEngine::new(inner).with_storage_handler(Arc::new(storage)),
            ranges,
        )
    }

    fn expected() -> RoaringTreemap {
        RoaringTreemap::from_iter([0u64, 9])
    }

    #[rstest]
    #[case::absent_offset(None)]
    #[case::zero_offset(Some(0))]
    fn blob_at_offset_zero_decodes_without_a_header(#[case] offset: Option<i32>) {
        let descriptor = descriptor(offset);
        let (_dir, parent) = write(&descriptor, &fixture_blob());
        let storage = SyncEngine::new().storage_handler();
        assert_eq!(descriptor.read(storage, &parent).unwrap(), expected());
        let (engine, ranges) = recording_engine();
        assert_eq!(descriptor.read_blob(&engine, &parent).unwrap(), expected());
        assert_eq!(ranges.lock().unwrap()[0].1, Some(0..44));
    }

    #[test]
    fn versioned_file_with_a_blob_at_offset_one_decodes() {
        let descriptor = descriptor(Some(1));
        let (_dir, parent) = write(&descriptor, &std::fs::read(FIXTURE).unwrap());
        let storage = SyncEngine::new().storage_handler();
        assert_eq!(descriptor.read(storage, &parent).unwrap(), expected());
        let (engine, ranges) = recording_engine();
        assert_eq!(descriptor.read_blob(&engine, &parent).unwrap(), expected());
        // One request, for the blob alone.
        assert_eq!(ranges.lock().unwrap().as_slice().len(), 1);
        assert_eq!(ranges.lock().unwrap()[0].1, Some(1..45));
    }

    #[test]
    fn wrong_version_byte_is_refused_by_the_whole_file_read_only() {
        let descriptor = descriptor(Some(1));
        let mut file = std::fs::read(FIXTURE).unwrap();
        file[0] = 2;
        let (_dir, parent) = write(&descriptor, &file);
        let storage = SyncEngine::new().storage_handler();
        let error = descriptor.read(storage, &parent).unwrap_err();
        assert!(error.to_string().contains("Invalid version 2"), "{error}");
        // A blob read holds no header to check.
        let (engine, _) = recording_engine();
        assert_eq!(descriptor.read_blob(&engine, &parent).unwrap(), expected());
    }

    #[test]
    fn puffin_file_with_a_blob_at_offset_four_decodes() {
        let descriptor = descriptor(Some(4));
        let mut file = PUFFIN_MAGIC.to_vec();
        file.extend(fixture_blob());
        let (_dir, parent) = write(&descriptor, &file);
        let storage = SyncEngine::new().storage_handler();
        assert_eq!(descriptor.read(storage, &parent).unwrap(), expected());
        let (engine, _) = recording_engine();
        assert_eq!(descriptor.read_blob(&engine, &parent).unwrap(), expected());
    }

    /// A blob whose bitmap declares `bitmaps` 32-bit bitmaps, with a valid size and checksum.
    fn crafted_blob(bitmap: &[u8]) -> (DeletionVectorDescriptor, Vec<u8>) {
        let mut body = ROARING_BITMAP_PORTABLE_MAGIC.to_le_bytes().to_vec();
        body.extend(bitmap);
        let mut blob = (body.len() as u32).to_be_bytes().to_vec();
        blob.extend(&body);
        blob.extend(create_dv_crc32().checksum(&body).to_be_bytes());
        let descriptor = DeletionVectorDescriptor {
            size_in_bytes: body.len() as i32,
            ..descriptor(None)
        };
        (descriptor, blob)
    }

    fn inline_descriptor(
        stored: &DeletionVectorDescriptor,
        frame: &[u8],
    ) -> DeletionVectorDescriptor {
        let mut payload = frame[4..frame.len() - 4].to_vec();
        payload.resize(payload.len().next_multiple_of(4), 0);
        DeletionVectorDescriptor {
            storage_type: DeletionVectorStorageType::Inline,
            path_or_inline_dv: z85::encode(payload),
            offset: None,
            size_in_bytes: stored.size_in_bytes,
            cardinality: stored.cardinality,
        }
    }

    // @spec CORE-DKE-KRN-016, CORE-DKE-MEM-012, CORE-DKE-MEM-013
    #[test]
    fn prepared_inline_and_stored_vectors_report_the_same_dimensions() {
        // GIVEN: each high key holds one run container and two arrays.
        let mut bitmap = 64u64.to_le_bytes().to_vec();
        for high_key in 0..64u32 {
            bitmap.extend(high_key.to_le_bytes());
            bitmap.extend((12_347u32 | (2 << 16)).to_le_bytes());
            bitmap.push(1);
            for (key, cardinality_minus_one) in [(0u16, 15u16), (1, 0), (2, 0)] {
                bitmap.extend(key.to_le_bytes());
                bitmap.extend(cardinality_minus_one.to_le_bytes());
            }
            for field in [1u16, 0, 15, 0, 0] {
                bitmap.extend(field.to_le_bytes());
            }
        }
        let (stored, frame) = crafted_blob(&bitmap);
        let inline = inline_descriptor(&stored, &frame);
        let path = Url::parse("file:///deletion_vector.bin").unwrap();

        // WHEN: each descriptor validates and prepares its payload for the decoder.
        let stored = stored.prepare_blob(&frame, &path).unwrap();
        let inline = inline.prepare_inline().unwrap();

        // THEN: they report identical dimensions and decode to the same rows.
        let dimensions = inline.dimensions();
        assert_eq!(stored.dimensions(), dimensions);
        assert_eq!(dimensions.high_keys, 64);
        assert_eq!(dimensions.containers, 192);
        assert_eq!(dimensions.body_bytes, 640);
        let expected: RoaringTreemap = (0..64u64)
            .flat_map(|key| {
                (0..16)
                    .chain([1 << 16, 2 << 16])
                    .map(move |row| (key << 32) | row)
            })
            .collect();
        assert_eq!(stored.decode().unwrap(), expected);
        assert_eq!(inline.decode().unwrap(), expected);
    }

    // @spec CORE-DKE-KRN-017
    #[test]
    fn inline_and_stored_vectors_refuse_a_repeated_bitmap_key() {
        let first = RoaringTreemap::from_iter([1u64]);
        let mut bitmap = Vec::new();
        RoaringTreemap::from_iter([1u64, (1u64 << 32) + 3])
            .serialize_into(&mut bitmap)
            .unwrap();
        let second_key = first.serialized_size();
        bitmap[second_key..second_key + 4].copy_from_slice(&0u32.to_le_bytes());

        let (stored, blob) = crafted_blob(&bitmap);
        let path = Url::parse("file:///deletion_vector.bin").unwrap();
        let stored_result = stored.decode_blob(&blob, &path);
        let (engine, ranges) = recording_engine();
        let mut inline = inline_descriptor(&stored, &blob);
        inline.cardinality = 1;
        let inline_result = inline.read_blob(&engine, &path);
        for result in [stored_result, inline_result] {
            let error = result.expect_err("a treemap must have strictly increasing keys");
            assert!(matches!(
                &error,
                Error::Kernel(KernelError::DeletionVector(_))
            ));
            assert!(error.to_string().contains("high key"), "{error}");
        }
        assert!(ranges.lock().unwrap().is_empty());
    }

    // @spec CORE-DKE-KRN-016
    #[test]
    fn inline_vector_checks_the_declared_payload_and_accepts_alignment_padding() {
        let expected = RoaringTreemap::from_iter([1u64]);
        let mut bitmap = Vec::new();
        expected.serialize_into(&mut bitmap).unwrap();
        let (stored, blob) = crafted_blob(&bitmap);
        let mut inline = inline_descriptor(&stored, &blob);
        assert_ne!(inline.size_in_bytes % 4, 0, "the fixture needs Z85 padding");
        let path = Url::parse("file:///not-used").unwrap();
        let storage = SyncEngine::new().storage_handler();
        assert_eq!(inline.read(storage.clone(), &path).unwrap(), expected);

        inline.size_in_bytes -= 1;
        let error = inline
            .read(storage, &path)
            .expect_err("the size truncates the bitmap");
        assert!(matches!(
            &error,
            Error::Kernel(KernelError::DeletionVector(_))
        ));
    }

    // @spec CORE-DKE-KRN-016, CORE-DKE-KRN-017
    #[rstest]
    #[case::negative(-1, "negative", "size_in_bytes")]
    #[case::below_the_magic(3, "at least 4 bytes", "cannot contain its magic")]
    #[case::above_the_payload(64, "declares 64 bytes", "size mismatch")]
    fn a_declared_size_the_payload_does_not_have_is_refused(
        #[case] size_in_bytes: i32,
        #[case] inline_error: &str,
        #[case] stored_error: &str,
    ) {
        let mut bitmap = Vec::new();
        RoaringTreemap::from_iter([1u64])
            .serialize_into(&mut bitmap)
            .unwrap();
        let (mut stored, blob) = crafted_blob(&bitmap);
        let mut inline = inline_descriptor(&stored, &blob);
        assert!(inline.decode_inline().is_ok());
        let path = Url::parse("file:///deletion_vector.bin").unwrap();

        inline.size_in_bytes = size_in_bytes;
        let error = inline.decode_inline().unwrap_err();
        assert!(error.to_string().contains(inline_error), "{error}");
        stored.size_in_bytes = size_in_bytes;
        let error = stored.decode_blob(&blob, &path).unwrap_err();
        assert!(error.to_string().contains(stored_error), "{error}");
    }

    // @spec CORE-DKE-KRN-016
    #[test]
    fn inline_vector_refuses_partial_alignment_padding() {
        let expected = RoaringTreemap::from_iter([1u64]);
        let mut bitmap = Vec::new();
        expected.serialize_into(&mut bitmap).unwrap();
        let (stored, blob) = crafted_blob(&bitmap);
        let mut inline = inline_descriptor(&stored, &blob);
        let mut payload = blob[4..blob.len() - 4].to_vec();
        assert_eq!(payload.len() % 4, 2);

        inline.path_or_inline_dv = z85::encode(&payload);
        assert_eq!(inline.decode_inline().unwrap(), expected);

        payload.push(0xa5);
        inline.path_or_inline_dv = z85::encode(&payload);
        let error = inline
            .decode_inline()
            .expect_err("one extra byte cannot align this two-byte tail");
        assert!(matches!(
            &error,
            Error::Kernel(KernelError::DeletionVector(_))
        ));
    }

    #[rstest]
    #[case::count_beyond_bytes({
        let mut b = u64::MAX.to_le_bytes().to_vec();
        b.extend([0; 12]);
        b
    })]
    #[case::trailing_bytes({
        let mut b = Vec::new();
        RoaringTreemap::from_iter([1u64]).serialize_into(&mut b).unwrap();
        b.push(7);
        b
    })]
    fn malformed_bitmaps_are_refused_before_decoding(#[case] bitmap: Vec<u8>) {
        let (descriptor, blob) = crafted_blob(&bitmap);
        let (_dir, parent) = write(&descriptor, &blob);
        let (engine, _) = recording_engine();
        let error = descriptor.read_blob(&engine, &parent).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("malformed deletion vector bitmap"),
            "{error}"
        );
        let storage = SyncEngine::new().storage_handler();
        assert!(descriptor.read(storage, &parent).is_err());
    }

    #[test]
    fn row_indexes_checks_cardinality() {
        let descriptor = DeletionVectorDescriptor {
            cardinality: 3,
            ..descriptor(None)
        };
        let (_dir, parent) = write(&descriptor, &fixture_blob());
        let storage = SyncEngine::new().storage_handler();
        let error = descriptor.row_indexes(storage, &parent).unwrap_err();
        assert!(error.to_string().contains("cardinality 3"), "{error}");
    }

    #[test]
    fn read_blob_checks_the_reference_first() {
        let descriptor = descriptor(None);
        let (_dir, parent) = write(&descriptor, &fixture_blob());
        let (engine, ranges) = recording_engine();
        struct Refuse(Arc<dyn StorageHandler>);
        impl StorageHandler for Refuse {
            fn list_from(
                &self,
                path: &Url,
                end: Option<&Url>,
            ) -> KernelResult<Box<dyn KernelResultIterator<FileMeta>>> {
                self.0.list_from(path, end)
            }
            fn read_files(
                &self,
                files: Vec<FileSlice>,
            ) -> KernelResult<Box<dyn KernelResultIterator<Bytes>>> {
                self.0.read_files(files)
            }
            fn copy_atomic(&self, src: &Url, dest: &Url) -> KernelResult<()> {
                self.0.copy_atomic(src, dest)
            }
            fn put(&self, path: &Url, data: Bytes, overwrite: bool) -> KernelResult<()> {
                self.0.put(path, data, overwrite)
            }
            fn head(&self, path: &Url) -> KernelResult<FileMeta> {
                self.0.head(path)
            }
            fn check_reference(
                &self,
                kind: ReferenceKind,
                _raw: &str,
                _resolved: &Url,
            ) -> KernelResult<()> {
                Err(KernelError::generic(format!("refused {kind:?}")))
            }
            fn delete(&self, path: &Url) -> KernelResult<()> {
                self.0.delete(path)
            }
        }
        let refusing = DelegatingEngine::new(Arc::new(SyncEngine::new()))
            .with_storage_handler(Arc::new(Refuse(engine.storage_handler())));
        let error = descriptor.read_blob(&refusing, &parent).unwrap_err();
        assert!(
            error.to_string().contains("refused DeletionVectorRelative"),
            "{error}"
        );
        assert!(ranges.lock().unwrap().is_empty());
    }
}
