//! Shared domain limits used across NormaDB crates.

/// Maximum number of dimensions of a vector space.
pub const MAX_VECTOR_DIM: usize = 8192;
/// [`MAX_VECTOR_DIM`] as `u32`, for wire and pack declarations.
pub const MAX_VECTOR_DIM_U32: u32 = 8192;
/// Maximum length of a token in UTF-8 bytes.
pub const MAX_TOKEN_BYTES: usize = 255;
/// Maximum size of a text block in UTF-8 bytes.
pub const MAX_TEXT_BLOCK_BYTES: usize = 65_536;
/// [`MAX_TEXT_BLOCK_BYTES`] as `u32`.
pub const MAX_TEXT_BLOCK_BYTES_U32: u32 = 65_536;
/// Maximum number of steps in a closure rule.
pub const MAX_CLOSURE_STEPS: usize = 2;
/// Maximum number of node kinds in a pack.
pub const MAX_NODE_KINDS: usize = 65_535;
/// Maximum number of edge kinds in a pack.
pub const MAX_EDGE_KINDS: usize = 65_535;
/// Maximum number of vector spaces in a pack.
pub const MAX_VECTOR_SPACES: usize = 8;
/// Maximum number of lexical fields in a pack.
pub const MAX_LEXICAL_FIELDS: usize = 8;
/// Maximum number of members in one resolution set.
pub const MAX_RESOLUTION_SET_SIZE: usize = 4096;
/// Maximum length of a URI in bytes.
pub const MAX_URI_BYTES: usize = 1024;
/// Maximum length of a scope path in bytes.
pub const MAX_SCOPE_BYTES: usize = 1024;
