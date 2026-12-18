//! Canonical hybrid (BitTorrent v1 + v2, BEP 47 + BEP 52) torrent packer
//! conforming to the Model Packing Standard v1.1 (`PACKING_SPEC.md`).
//!
//! Producing a byte-identical `info` dictionary from the same folder and file
//! set ensures independent tools and MeshLLM nodes compute the exact same v1
//! (`btih`) and v2 (`btmh`) infohashes instead of splitting swarms.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{Cursor, Read};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use sha1::{Digest, Sha1};
use sha2::Sha256;

/// BEP 52 v2 Merkle leaf block size (16 KiB).
pub const BLOCK_SIZE: usize = 16_384;

const ZERO_HASH: [u8; 32] = [0u8; 32];
const ZERO_BLOCK: [u8; BLOCK_SIZE] = [0u8; BLOCK_SIZE];
const MIN_EXP: u32 = 18; // 256 KiB
const MAX_EXP: u32 = 26; // 64 MiB
const TARGET_PIECES: u128 = 2_000;
const MAX_PIECES: u128 = 57_000;

/// BEP 47 pad file naming convention inside `info.files`.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum PadStyle {
    /// Pirate Face `hybrid.py` default: `[".pad", "<n>-<pad>"]` (1-based `n`).
    /// Avoids duplicate pad paths rejected by clients such as Transmission.
    #[default]
    Indexed,
    /// BEP 47 / libtorrent `create_torrent` bare form: `[".pad", "<pad>"]`.
    Bare,
}

/// Source data for one file to pack into a canonical hybrid torrent.
#[derive(Clone, Debug)]
pub enum PackFileInput {
    /// Stream file contents from disk in 16 KiB blocks.
    Disk {
        /// POSIX relative path components (e.g. `["subdir", "model.gguf"]`).
        parts: Vec<String>,
        /// Path to the readable file on disk (symlinks are dereferenced).
        path: PathBuf,
    },
    /// In-memory bytes (useful for tests and fixtures).
    Bytes {
        /// POSIX relative path components.
        parts: Vec<String>,
        /// Exact file contents.
        bytes: Vec<u8>,
    },
}

impl PackFileInput {
    /// Build a disk-backed input by splitting a relative POSIX path on `/`.
    pub fn from_relative_path(relative_path: &str, disk_path: PathBuf) -> Result<Self> {
        let parts = split_and_validate_parts(relative_path)?;
        Ok(Self::Disk {
            parts,
            path: disk_path,
        })
    }

    /// Build an in-memory input by splitting a relative POSIX path on `/`.
    pub fn from_bytes(relative_path: &str, bytes: Vec<u8>) -> Result<Self> {
        let parts = split_and_validate_parts(relative_path)?;
        Ok(Self::Bytes { parts, bytes })
    }

    fn parts(&self) -> &[String] {
        match self {
            Self::Disk { parts, .. } | Self::Bytes { parts, .. } => parts,
        }
    }

    fn byte_len(&self) -> Result<u64> {
        match self {
            Self::Disk { path, .. } => {
                let meta = std::fs::metadata(path)
                    .with_context(|| format!("stat file to pack {}", path.display()))?;
                anyhow::ensure!(
                    meta.is_file(),
                    "path to pack {} is not a regular file",
                    path.display()
                );
                Ok(meta.len())
            }
            Self::Bytes { bytes, .. } => Ok(bytes.len() as u64),
        }
    }
}

/// Options controlling canonical hybrid torrent packing.
#[derive(Clone, Debug, Default)]
pub struct PackOptions {
    /// Optional explicit piece length (must be a power of two >= 16 KiB).
    /// When `None`, computed canonically from total unpadded bytes via [`piece_length`].
    pub piece_length: Option<u32>,
    /// Optional tracker URLs for outer `announce` / `announce-list` (never affect infohashes).
    pub trackers: Vec<String>,
    /// BEP 47 pad file naming style (defaults to [`PadStyle::Indexed`]).
    pub pad_style: PadStyle,
}

/// Per-file summary returned alongside the packed `.torrent` bytes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PackedFileSummary {
    /// Relative POSIX path joined with `/`.
    pub path: String,
    /// Exact unpadded file size in bytes.
    pub size_bytes: u64,
    /// Whole-file SHA-256 hex digest computed in the same streaming pass.
    pub sha256: String,
    /// BEP 52 v2 Merkle root hex digest (`None` for 0-byte files).
    pub merkle_root: Option<String>,
}

/// Output of canonical hybrid torrent packing.
#[derive(Clone, Debug)]
pub struct PackedHybridTorrent {
    /// Complete canonical bencoded `.torrent` metainfo bytes.
    pub torrent_bytes: Vec<u8>,
    /// Canonical bencoded `info` dictionary bytes (hashed for both `btih` and `btmh`).
    pub info_bytes: Vec<u8>,
    /// BitTorrent v1 infohash (`SHA-1(info_bytes)`, 40 lowercase hex).
    pub infohash_v1: String,
    /// BitTorrent v2 infohash (`SHA-256(info_bytes)`, 64 lowercase hex).
    pub infohash_v2: String,
    /// Piece length in bytes.
    pub piece_length: u32,
    /// Packed files in canonical torrent sort order.
    pub files: Vec<PackedFileSummary>,
}

/// Canonical piece length as a function of total unpadded bytes (`PACKING_SPEC.md` §4).
///
/// Ranges from 256 KiB (`2^18`) to 64 MiB (`2^26`) targeting `<= 2,000` pieces,
/// then scales to 128 MiB (`2^27`) and 256 MiB (`2^28`) above `57,000` pieces.
pub fn piece_length(total_size: u64) -> u32 {
    let total = u128::from(total_size);
    let mut exp = MIN_EXP;
    while exp < MAX_EXP && total > TARGET_PIECES * (1u128 << exp) {
        exp += 1;
    }
    while total > MAX_PIECES * (1u128 << exp) && exp < MAX_EXP + 2 {
        exp += 1;
    }
    1u32 << exp
}

/// Pack a list of files into a canonical hybrid (v1 + v2) torrent conforming to
/// Model Packing Standard v1.1 (`PACKING_SPEC.md`).
///
/// `name` is the canonical root name: `<org>--<repo>@<commit_12>` (or
/// `<repo>@<commit_12>` without namespace) for `repo@revision` packs, or the
/// folder basename for local packs without a commit. Always produces a
/// multi-file hybrid torrent (`meta version: 2`, `files` + `file tree`), even
/// for a single file.
pub fn pack_hybrid_torrent(
    name: &str,
    inputs: Vec<PackFileInput>,
    options: &PackOptions,
) -> Result<PackedHybridTorrent> {
    validate_root_name(name)?;
    anyhow::ensure!(
        !inputs.is_empty(),
        "cannot pack a hybrid torrent with zero files"
    );

    let mut sorted = validate_and_sort_inputs(inputs)?;
    let total_size = compute_total_size(&sorted)?;
    let plen = resolve_piece_length(options.piece_length, total_size)?;

    let per_piece = (plen as usize) / BLOCK_SIZE;
    let piece_pad = zero_merkle_root(per_piece);
    let padded = sorted.len() > 1;

    let mut v1 = V1Pieces::new(plen as usize);
    let mut v1_files = Vec::new();
    let mut file_tree = FileTreeNode::default();
    let mut piece_layers: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut summaries = Vec::with_capacity(sorted.len());
    let mut pad_index: usize = 0;

    for input in sorted.drain(..) {
        let hashed = hash_one_file(&input, &mut v1, plen, per_piece, piece_pad, padded)?;
        let parts = input.parts().to_vec();
        let path_str = parts.join("/");

        file_tree.insert(&parts, hashed.size, hashed.pieces_root)?;
        if let (Some(root), Some(layer)) = (hashed.pieces_root, hashed.piece_layer) {
            piece_layers.insert(root.to_vec(), layer);
        }

        v1_files.push(encode_real_file_entry(hashed.size, &parts));
        let pad_len = pad_bytes_for_file(hashed.size, plen);
        if padded && pad_len > 0 {
            pad_index += 1;
            v1_files.push(encode_pad_file_entry(pad_index, pad_len, options.pad_style));
        }

        summaries.push(PackedFileSummary {
            path: path_str,
            size_bytes: hashed.size,
            sha256: hashed.whole_sha256,
            merkle_root: hashed.pieces_root.map(hex::encode),
        });
    }

    let pieces = v1.finish();
    let info_bytes = encode_info_dict(name, plen, &pieces, v1_files, file_tree.into_bencode());
    let infohash_v1 = hex::encode(Sha1::digest(&info_bytes));
    let infohash_v2 = hex::encode(Sha256::digest(&info_bytes));
    let torrent_bytes = encode_outer_torrent(&options.trackers, &info_bytes, piece_layers);

    Ok(PackedHybridTorrent {
        torrent_bytes,
        info_bytes,
        infohash_v1,
        infohash_v2,
        piece_length: plen,
        files: summaries,
    })
}

/// Validate an `info.name` root segment according to Model Packing Standard
/// v1.1 §2: non-empty, single path component (no `/`, `\`, or `\0`), and no
/// leading or trailing dot or whitespace. Never silently mutates characters
/// because any change alters both infohashes.
pub fn validate_root_name(name: &str) -> Result<()> {
    anyhow::ensure!(!name.is_empty(), "torrent root name must not be empty");
    anyhow::ensure!(
        !name.contains('/') && !name.contains('\\') && !name.contains('\0'),
        "torrent root name '{name}' must be a single path segment"
    );
    anyhow::ensure!(
        !name.starts_with('.')
            && !name.ends_with('.')
            && !name.starts_with(char::is_whitespace)
            && !name.ends_with(char::is_whitespace),
        "torrent root name '{name}' must not have leading or trailing dots or whitespace"
    );
    Ok(())
}

/// Derive the Model Packing Standard v1.1 `info.name` (`PACKING_SPEC.md` §2)
/// from an optional `org/repo` (or `repo`) identifier and optional 40-char
/// lowercase/uppercase hex commit revision:
///
/// - `unsloth/Qwen4-35B-A3B-GGUF` + `3260a77d6f04ad2a5b227b1915b6a1d148140fad`
///   -> `unsloth--Qwen4-35B-A3B-GGUF@3260a77d6f04`
/// - `model` + `3ef64303abd0e81681d257437fc35d1ab0d49519`
///   -> `model@3ef64303abd0`
/// - Without a valid 40-hex commit revision (purely local folder pack): keeps
///   the repo/folder basename (`Qwen4-35B-A3B-GGUF`), falling back to `"model"`
///   if absent or unsafe.
pub fn packing_name(repo: Option<&str>, revision: Option<&str>) -> String {
    let commit_12 = revision
        .and_then(|rev| crate::reference::validate_commit_sha(rev).ok())
        .map(|sha| sha[..12].to_string());

    if let (Some(raw_repo), Some(commit_12)) = (repo, commit_12) {
        let trimmed = raw_repo.trim().trim_matches('/');
        let candidate = match trimmed.split_once('/') {
            Some((org, model))
                if validate_root_name(org).is_ok()
                    && validate_root_name(model).is_ok()
                    && !org.contains(':')
                    && !model.contains(':') =>
            {
                format!("{org}--{model}@{commit_12}")
            }
            None if validate_root_name(trimmed).is_ok() && !trimmed.contains(':') => {
                format!("{trimmed}@{commit_12}")
            }
            _ => String::new(),
        };
        if !candidate.is_empty() && validate_root_name(&candidate).is_ok() {
            return candidate;
        }
    }

    // Local folder fallback (no 40-hex commit): basename only, never `org--repo`.
    repo.and_then(|r| r.trim().trim_end_matches('/').rsplit('/').next())
        .map(str::trim)
        .filter(|seg| !seg.contains(':') && validate_root_name(seg).is_ok())
        .map(str::to_string)
        .unwrap_or_else(|| "model".to_string())
}

/// Whether a relative POSIX path should be skipped when packing a folder
/// according to the Model Packing Standard skip rule:
/// `(^|/)(\.|__pycache__/|id_rsa)|\.(pem|key|incomplete|lock|part)$`
/// (also covering top-level `.pad` and dotfiles).
pub fn should_skip_packed_path(parts: &[String], is_dir: bool) -> bool {
    if parts.is_empty() {
        return true;
    }
    for (idx, part) in parts.iter().enumerate() {
        if part.starts_with('.') {
            return true;
        }
        if part.starts_with("id_rsa") {
            return true;
        }
        let component_is_dir = is_dir || idx + 1 < parts.len();
        if component_is_dir && part == "__pycache__" {
            return true;
        }
    }
    if !is_dir
        && let Some(last) = parts.last()
        && [".pem", ".key", ".incomplete", ".lock", ".part"]
            .iter()
            .any(|suffix| last.ends_with(suffix))
    {
        return true;
    }
    false
}

/// Walk a folder on disk (following symlinks, applying Model Packing Standard
/// skip rules for dotfiles/`.pad`/`__pycache__`/`id_rsa`/key/partial suffixes)
/// and return inputs ready for [`pack_hybrid_torrent`] (`PACKING_SPEC.md` §3).
pub fn collect_folder_inputs(root: &Path) -> Result<Vec<PackFileInput>> {
    let mut out = Vec::new();
    collect_folder_recursive(root, root, &mut out)?;
    Ok(out)
}

fn collect_folder_recursive(
    root: &Path,
    current: &Path,
    out: &mut Vec<PackFileInput>,
) -> Result<()> {
    for entry in std::fs::read_dir(current)
        .with_context(|| format!("read directory {}", current.display()))?
    {
        let entry = entry?;
        let path = entry.path();
        let rel = path
            .strip_prefix(root)
            .context("strip folder root prefix")?;
        let parts: Vec<String> = rel
            .components()
            .map(|c| {
                c.as_os_str()
                    .to_str()
                    .map(str::to_string)
                    .context("non-UTF-8 path component")
            })
            .collect::<Result<_>>()?;
        // Skip dotfiles/directories (including `.pad` and `.git`) before
        // dereferencing symlinks so broken dotfiles never fail a folder pack.
        if parts.iter().any(|p| p.starts_with('.')) {
            continue;
        }
        // Dereference symlinks (`std::fs::metadata` follows symlinks).
        let meta = std::fs::metadata(&path).with_context(|| format!("stat {}", path.display()))?;
        if meta.is_dir() {
            if should_skip_packed_path(&parts, true) {
                continue;
            }
            collect_folder_recursive(root, &path, out)?;
        } else if meta.is_file() {
            if should_skip_packed_path(&parts, false) {
                continue;
            }
            validate_parts(&parts)?;
            out.push(PackFileInput::Disk { parts, path });
        }
    }
    Ok(())
}

fn split_and_validate_parts(relative_path: &str) -> Result<Vec<String>> {
    let trimmed = relative_path.trim().trim_start_matches('/');
    anyhow::ensure!(!trimmed.is_empty(), "file path must not be empty");
    let parts: Vec<String> = trimmed.split('/').map(str::to_string).collect();
    validate_parts(&parts)?;
    Ok(parts)
}

fn validate_parts(parts: &[String]) -> Result<()> {
    anyhow::ensure!(
        !parts.is_empty(),
        "file path must have at least one component"
    );
    anyhow::ensure!(
        parts[0] != ".pad",
        "top-level '.pad' paths are reserved for BEP 47 padding"
    );
    for part in parts {
        anyhow::ensure!(
            !part.is_empty()
                && part != "."
                && part != ".."
                && !part.contains('/')
                && !part.contains('\\')
                && !part.contains('\0'),
            "invalid torrent path component '{part}'"
        );
    }
    Ok(())
}

fn validate_and_sort_inputs(mut inputs: Vec<PackFileInput>) -> Result<Vec<PackFileInput>> {
    for input in &inputs {
        validate_parts(input.parts())?;
    }
    // Canonical bytewise UTF-8 sort order per path component (`PACKING_SPEC.md` §3).
    inputs.sort_by(|a, b| {
        a.parts()
            .iter()
            .map(String::as_bytes)
            .cmp(b.parts().iter().map(String::as_bytes))
    });
    for pair in inputs.windows(2) {
        let left = pair[0].parts();
        let right = pair[1].parts();
        if left == right {
            bail!("duplicate path in torrent input: '{}'", left.join("/"));
        }
        if left.len() < right.len() && &right[..left.len()] == left {
            bail!(
                "path conflict between file '{}' and '{}'",
                left.join("/"),
                right.join("/")
            );
        }
    }
    Ok(inputs)
}

fn compute_total_size(inputs: &[PackFileInput]) -> Result<u64> {
    let mut total = 0u64;
    for input in inputs {
        total = total
            .checked_add(input.byte_len()?)
            .context("total torrent size overflowed u64")?;
    }
    Ok(total)
}

fn resolve_piece_length(explicit: Option<u32>, total_size: u64) -> Result<u32> {
    match explicit {
        Some(plen) => {
            anyhow::ensure!(
                plen >= BLOCK_SIZE as u32 && plen.is_power_of_two(),
                "piece length {plen} must be a power of two >= {BLOCK_SIZE}"
            );
            Ok(plen)
        }
        None => Ok(piece_length(total_size)),
    }
}

fn pad_bytes_for_file(size: u64, plen: u32) -> u64 {
    let rem = size % u64::from(plen);
    if rem == 0 { 0 } else { u64::from(plen) - rem }
}

struct HashedFile {
    size: u64,
    whole_sha256: String,
    pieces_root: Option<[u8; 32]>,
    piece_layer: Option<Vec<u8>>,
}

fn hash_one_file(
    input: &PackFileInput,
    v1: &mut V1Pieces,
    plen: u32,
    per_piece: usize,
    piece_pad: [u8; 32],
    padded: bool,
) -> Result<HashedFile> {
    match input {
        PackFileInput::Disk { path, .. } => {
            let mut file = File::open(path)
                .with_context(|| format!("open file to pack {}", path.display()))?;
            hash_reader(&mut file, v1, plen, per_piece, piece_pad, padded)
                .with_context(|| format!("hash file {}", path.display()))
        }
        PackFileInput::Bytes { bytes, .. } => {
            let mut cursor = Cursor::new(bytes.as_slice());
            hash_reader(&mut cursor, v1, plen, per_piece, piece_pad, padded)
        }
    }
}

fn hash_reader<R: Read>(
    reader: &mut R,
    v1: &mut V1Pieces,
    plen: u32,
    per_piece: usize,
    piece_pad: [u8; 32],
    padded: bool,
) -> Result<HashedFile> {
    let mut buf = [0u8; BLOCK_SIZE];
    let mut size: u64 = 0;
    let mut whole = Sha256::new();
    let mut leaves: Vec<[u8; 32]> = Vec::with_capacity(per_piece);
    let mut piece_roots: Vec<[u8; 32]> = Vec::new();

    loop {
        let n = read_full_block(reader, &mut buf)?;
        if n == 0 {
            break;
        }
        let block = &buf[..n];
        size = size
            .checked_add(n as u64)
            .context("file size overflowed u64")?;
        v1.add(block);
        whole.update(block);
        let leaf: [u8; 32] = Sha256::digest(block).into();
        leaves.push(leaf);
        if leaves.len() == per_piece {
            piece_roots.push(merkle_root(&leaves, ZERO_HASH));
            leaves.clear();
        }
    }

    if padded {
        let mut remaining_pad = pad_bytes_for_file(size, plen);
        while remaining_pad > 0 {
            let take = remaining_pad.min(BLOCK_SIZE as u64) as usize;
            v1.add(&ZERO_BLOCK[..take]);
            remaining_pad -= take as u64;
        }
    }

    let (pieces_root, piece_layer) =
        finalize_file_v2(size, leaves, piece_roots, per_piece, plen, piece_pad);
    Ok(HashedFile {
        size,
        whole_sha256: hex::encode(whole.finalize()),
        pieces_root,
        piece_layer,
    })
}

/// Read up to `buf.len()` bytes, retrying short reads until either `buf` is
/// completely filled or EOF is reached so every non-final BEP 52 leaf is an
/// exact 16 KiB block.
fn read_full_block<R: Read>(reader: &mut R, buf: &mut [u8]) -> Result<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        match reader.read(&mut buf[filled..]) {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err.into()),
        }
    }
    Ok(filled)
}

fn finalize_file_v2(
    size: u64,
    mut leaves: Vec<[u8; 32]>,
    mut piece_roots: Vec<[u8; 32]>,
    per_piece: usize,
    plen: u32,
    piece_pad: [u8; 32],
) -> (Option<[u8; 32]>, Option<Vec<u8>>) {
    if size == 0 {
        return (None, None);
    }
    if size <= u64::from(plen) {
        let root = if let Some(&only_piece) = piece_roots.first() {
            only_piece
        } else {
            merkle_root(&leaves, ZERO_HASH)
        };
        return (Some(root), None);
    }
    if !leaves.is_empty() {
        leaves.resize(per_piece, ZERO_HASH);
        piece_roots.push(merkle_root(&leaves, ZERO_HASH));
    }
    let root = merkle_root(&piece_roots, piece_pad);
    let mut layer = Vec::with_capacity(piece_roots.len() * 32);
    for piece_root in &piece_roots {
        layer.extend_from_slice(piece_root);
    }
    (Some(root), Some(layer))
}

/// Compute `merkle([ZERO; width], ZERO)` in `O(log2(width))` hashes where
/// `width` is a power of two.
fn zero_merkle_root(width: usize) -> [u8; 32] {
    debug_assert!(width.is_power_of_two());
    let mut h = ZERO_HASH;
    for _ in 0..width.trailing_zeros() {
        h = hash_pair(&h, &h);
    }
    h
}

fn merkle_root(nodes: &[[u8; 32]], pad: [u8; 32]) -> [u8; 32] {
    debug_assert!(!nodes.is_empty());
    let width = nodes.len().next_power_of_two();
    let mut layer = Vec::with_capacity(width);
    layer.extend_from_slice(nodes);
    layer.resize(width, pad);
    while layer.len() > 1 {
        let mut next = Vec::with_capacity(layer.len() / 2);
        for pair in layer.as_chunks::<2>().0 {
            next.push(hash_pair(&pair[0], &pair[1]));
        }
        layer = next;
    }
    layer[0]
}

fn hash_pair(left: &[u8; 32], right: &[u8; 32]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(left);
    hasher.update(right);
    hasher.finalize().into()
}

struct V1Pieces {
    plen: usize,
    done: Vec<u8>,
    hasher: Sha1,
    filled: usize,
}

impl V1Pieces {
    fn new(plen: usize) -> Self {
        Self {
            plen,
            done: Vec::new(),
            hasher: Sha1::new(),
            filled: 0,
        }
    }

    fn add(&mut self, mut data: &[u8]) {
        while !data.is_empty() {
            let take = data.len().min(self.plen - self.filled);
            self.hasher.update(&data[..take]);
            self.filled += take;
            data = &data[take..];
            if self.filled == self.plen {
                let digest = self.hasher.finalize_reset();
                self.done.extend_from_slice(&digest);
                self.filled = 0;
            }
        }
    }

    fn finish(mut self) -> Vec<u8> {
        if self.filled > 0 {
            let digest = self.hasher.finalize();
            self.done.extend_from_slice(&digest);
        }
        self.done
    }
}

#[derive(Default)]
struct FileTreeNode {
    children: BTreeMap<Vec<u8>, FileTreeEntry>,
}

enum FileTreeEntry {
    Dir(FileTreeNode),
    Leaf {
        length: u64,
        pieces_root: Option<[u8; 32]>,
    },
}

impl FileTreeNode {
    fn insert(
        &mut self,
        parts: &[String],
        length: u64,
        pieces_root: Option<[u8; 32]>,
    ) -> Result<()> {
        let mut cursor = self;
        for part in parts {
            let entry = cursor
                .children
                .entry(part.as_bytes().to_vec())
                .or_insert_with(|| FileTreeEntry::Dir(FileTreeNode::default()));
            match entry {
                FileTreeEntry::Dir(dir) => cursor = dir,
                FileTreeEntry::Leaf { .. } => {
                    bail!("file tree collision at '{}'", parts.join("/"))
                }
            }
        }
        if cursor.children.contains_key(&Vec::new()) {
            bail!("duplicate file leaf at '{}'", parts.join("/"));
        }
        cursor.children.insert(
            Vec::new(),
            FileTreeEntry::Leaf {
                length,
                pieces_root,
            },
        );
        Ok(())
    }

    fn into_bencode(self) -> Bencode {
        let mut dict = BTreeMap::new();
        for (key, entry) in self.children {
            let value = match entry {
                FileTreeEntry::Dir(dir) => dir.into_bencode(),
                FileTreeEntry::Leaf {
                    length,
                    pieces_root,
                } => {
                    let mut leaf = BTreeMap::new();
                    leaf.insert(b"length".to_vec(), Bencode::Int(length));
                    if let Some(root) = pieces_root {
                        leaf.insert(b"pieces root".to_vec(), Bencode::Bytes(root.to_vec()));
                    }
                    Bencode::Dict(leaf)
                }
            };
            dict.insert(key, value);
        }
        Bencode::Dict(dict)
    }
}

fn encode_real_file_entry(size: u64, parts: &[String]) -> Bencode {
    let mut dict = BTreeMap::new();
    dict.insert(b"length".to_vec(), Bencode::Int(size));
    dict.insert(
        b"path".to_vec(),
        Bencode::List(
            parts
                .iter()
                .map(|p| Bencode::Bytes(p.as_bytes().to_vec()))
                .collect(),
        ),
    );
    Bencode::Dict(dict)
}

fn encode_pad_file_entry(pad_index: usize, pad_len: u64, pad_style: PadStyle) -> Bencode {
    let pad_name = match pad_style {
        PadStyle::Indexed => format!("{pad_index}-{pad_len}"),
        PadStyle::Bare => format!("{pad_len}"),
    };
    let mut dict = BTreeMap::new();
    dict.insert(b"attr".to_vec(), Bencode::Bytes(b"p".to_vec()));
    dict.insert(b"length".to_vec(), Bencode::Int(pad_len));
    dict.insert(
        b"path".to_vec(),
        Bencode::List(vec![
            Bencode::Bytes(b".pad".to_vec()),
            Bencode::Bytes(pad_name.into_bytes()),
        ]),
    );
    Bencode::Dict(dict)
}

fn encode_info_dict(
    name: &str,
    plen: u32,
    pieces: &[u8],
    files: Vec<Bencode>,
    file_tree: Bencode,
) -> Vec<u8> {
    // Exactly the six canonical keys (`PACKING_SPEC.md` §1); BTreeMap emits
    // them in lexicographical UTF-8 byte order.
    let mut info = BTreeMap::new();
    info.insert(b"file tree".to_vec(), file_tree);
    info.insert(b"files".to_vec(), Bencode::List(files));
    info.insert(b"meta version".to_vec(), Bencode::Int(2));
    info.insert(b"name".to_vec(), Bencode::Bytes(name.as_bytes().to_vec()));
    info.insert(b"piece length".to_vec(), Bencode::Int(u64::from(plen)));
    info.insert(b"pieces".to_vec(), Bencode::Bytes(pieces.to_vec()));

    let mut out = Vec::new();
    Bencode::Dict(info).encode(&mut out);
    out
}

fn encode_outer_torrent(
    trackers: &[String],
    encoded_info: &[u8],
    piece_layers: BTreeMap<Vec<u8>, Vec<u8>>,
) -> Vec<u8> {
    let mut torrent = BTreeMap::new();
    if let Some(first) = trackers.first() {
        torrent.insert(
            b"announce".to_vec(),
            Bencode::Bytes(first.as_bytes().to_vec()),
        );
        torrent.insert(
            b"announce-list".to_vec(),
            Bencode::List(
                trackers
                    .iter()
                    .map(|t| Bencode::List(vec![Bencode::Bytes(t.as_bytes().to_vec())]))
                    .collect(),
            ),
        );
    }
    torrent.insert(b"info".to_vec(), Bencode::Raw(encoded_info.to_vec()));
    let layers = piece_layers
        .into_iter()
        .map(|(k, v)| (k, Bencode::Bytes(v)))
        .collect();
    torrent.insert(b"piece layers".to_vec(), Bencode::Dict(layers));

    let mut out = Vec::new();
    Bencode::Dict(torrent).encode(&mut out);
    out
}

enum Bencode {
    Int(u64),
    Bytes(Vec<u8>),
    List(Vec<Bencode>),
    Dict(BTreeMap<Vec<u8>, Bencode>),
    Raw(Vec<u8>),
}

impl Bencode {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Self::Int(n) => {
                out.push(b'i');
                out.extend_from_slice(n.to_string().as_bytes());
                out.push(b'e');
            }
            Self::Bytes(bytes) => {
                out.extend_from_slice(bytes.len().to_string().as_bytes());
                out.push(b':');
                out.extend_from_slice(bytes);
            }
            Self::List(items) => {
                out.push(b'l');
                for item in items {
                    item.encode(out);
                }
                out.push(b'e');
            }
            Self::Dict(map) => {
                out.push(b'd');
                for (k, v) in map {
                    out.extend_from_slice(k.len().to_string().as_bytes());
                    out.push(b':');
                    out.extend_from_slice(k);
                    v.encode(out);
                }
                out.push(b'e');
            }
            Self::Raw(raw) => {
                out.extend_from_slice(raw);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn golden_vector_matches_packing_spec_v1_1_byte_for_byte() {
        // Exact offline test vector from Model Packing Standard v1.1 (`PACKING_SPEC.md` §6):
        // Intentionally pass in reverse order to verify per-component sorting
        // (`["a", "b"]` MUST sort before `["a.txt"]`).
        let name = packing_name(
            Some("unsloth/Qwen4-35B-A3B-GGUF"),
            Some("3ef64303abd0e81681d257437fc35d1ab0d49519"),
        );
        assert_eq!(name, "unsloth--Qwen4-35B-A3B-GGUF@3ef64303abd0");

        let packed = pack_hybrid_torrent(
            &name,
            vec![
                PackFileInput::from_bytes("a.txt", b"hello".to_vec()).unwrap(),
                PackFileInput::from_bytes("a/b", vec![b'x'; 16_385]).unwrap(),
            ],
            &PackOptions::default(),
        )
        .unwrap();

        assert_eq!(packed.piece_length, 256 * 1024);
        assert_eq!(packed.info_bytes.len(), 477);
        assert_eq!(
            packed.infohash_v1,
            "74315edc8eadb7c1473b4d10134190175f932a36"
        );
        assert_eq!(
            packed.infohash_v2,
            "d0ec013e7d72f63c5e181f81e1d0defffdb2a0343fb1d72621c678af412d0815"
        );
        assert_eq!(packed.files[0].path, "a/b");
        assert_eq!(packed.files[1].path, "a.txt");

        // Verify librqbit parses & validates the produced hybrid torrent cleanly.
        let parsed = librqbit::torrent_from_bytes(&packed.torrent_bytes).unwrap();
        assert_eq!(hex::encode(parsed.info_hash.0), packed.infohash_v1);
        let validated = parsed.info.data.clone().validate().unwrap();
        let real_files: Vec<_> = validated
            .iter_file_details()
            .filter(|d| !d.attrs().padding)
            .collect();
        let pad_files: Vec<_> = validated
            .iter_file_details()
            .filter(|d| d.attrs().padding)
            .collect();
        assert_eq!(real_files.len(), 2);
        assert_eq!(pad_files.len(), 2);

        // Local-folder (no commit) vector still produces the exact v1.0 infohash.
        let local = pack_hybrid_torrent(
            "golden",
            vec![
                PackFileInput::from_bytes("a.txt", b"hello".to_vec()).unwrap(),
                PackFileInput::from_bytes("a/b", vec![b'x'; 16_385]).unwrap(),
            ],
            &PackOptions::default(),
        )
        .unwrap();
        assert_eq!(local.info_bytes.len(), 442);
        assert_eq!(
            local.infohash_v1,
            "d43217e5af66216a8e48ce8c10d05fd9d2aa1909"
        );
        assert_eq!(
            local.infohash_v2,
            "d32a8c1e6387e894af6f1edea849b007500cd690e549a847f52abc1355b2df98"
        );
    }

    #[test]
    fn piece_length_matches_spec_boundaries() {
        assert_eq!(piece_length(0), 262_144);
        assert_eq!(piece_length(524_288_000), 262_144);
        assert_eq!(piece_length(524_288_001), 524_288);
        assert_eq!(piece_length(1_048_576_000), 524_288);
        assert_eq!(piece_length(1_048_576_001), 1_048_576);
        assert_eq!(piece_length(67_108_864_000), 33_554_432);
        assert_eq!(piece_length(67_108_864_001), 67_108_864);
        assert_eq!(piece_length(3_825_205_248_000), 67_108_864);
        assert_eq!(piece_length(3_825_205_248_001), 134_217_728);
        assert_eq!(piece_length(7_650_410_496_000), 134_217_728);
        assert_eq!(piece_length(7_650_410_496_001), 268_435_456);
    }

    #[test]
    fn single_file_is_multi_file_hybrid_without_padding() {
        let packed = pack_hybrid_torrent(
            "MyModel",
            vec![PackFileInput::from_bytes("model-Q4_K_M.gguf", vec![0x42; 500]).unwrap()],
            &PackOptions::default(),
        )
        .unwrap();

        let parsed = librqbit::torrent_from_bytes(&packed.torrent_bytes).unwrap();
        assert_eq!(hex::encode(parsed.info_hash.0), packed.infohash_v1);
        let validated = parsed.info.data.clone().validate().unwrap();
        // No BEP 47 pad entries when len(real_files) == 1.
        assert_eq!(
            validated
                .iter_file_details()
                .filter(|d| d.attrs().padding)
                .count(),
            0
        );
        assert_eq!(
            validated
                .iter_file_details()
                .filter(|d| !d.attrs().padding)
                .count(),
            1
        );
        // v1 pieces is exactly 1 SHA-1 digest over the 500 unpadded bytes.
        let expected_piece = Sha1::digest(vec![0x42; 500]);
        assert_eq!(parsed.info.data.pieces.as_ref(), expected_piece.as_slice());
        assert!(packed.files[0].merkle_root.is_some());
    }

    #[test]
    fn multi_piece_file_emits_piece_layers_and_empty_file_omits_root() {
        // 300 KiB > 256 KiB piece length -> 2 v2 piece roots in outer `piece layers`.
        let big = vec![0xAB; 300 * 1024];
        let packed = pack_hybrid_torrent(
            "Repo",
            vec![
                PackFileInput::from_bytes("empty.txt", Vec::new()).unwrap(),
                PackFileInput::from_bytes("weights.gguf", big).unwrap(),
            ],
            &PackOptions::default(),
        )
        .unwrap();

        assert_eq!(packed.files[0].path, "empty.txt");
        assert_eq!(packed.files[0].merkle_root, None);
        assert_eq!(packed.files[1].path, "weights.gguf");
        let root_hex = packed.files[1]
            .merkle_root
            .as_deref()
            .expect("non-empty file must have merkle root");
        let root_bytes = hex::decode(root_hex).unwrap();
        assert_eq!(root_bytes.len(), 32);

        // Outer torrent must contain `piece layers` with 32-byte key -> 64-byte layer (2 pieces).
        let needle = [
            b"12:piece layersd32:".as_slice(),
            root_bytes.as_slice(),
            b"64:",
        ]
        .concat();
        assert!(
            packed
                .torrent_bytes
                .windows(needle.len())
                .any(|w| w == needle.as_slice()),
            "expected outer piece layers entry with 2 piece roots (64 bytes)"
        );
    }

    #[test]
    fn bare_pad_style_differs_from_indexed_and_validates_in_librqbit() {
        let inputs = vec![
            PackFileInput::from_bytes("a.bin", vec![1u8; 1000]).unwrap(),
            PackFileInput::from_bytes("b.bin", vec![2u8; 1000]).unwrap(),
        ];
        let indexed = pack_hybrid_torrent("dup", inputs.clone(), &PackOptions::default()).unwrap();
        let bare = pack_hybrid_torrent(
            "dup",
            inputs,
            &PackOptions {
                pad_style: PadStyle::Bare,
                ..Default::default()
            },
        )
        .unwrap();

        assert_ne!(indexed.infohash_v1, bare.infohash_v1);
        assert_ne!(indexed.infohash_v2, bare.infohash_v2);
        // Both validate in librqbit (bare has duplicate `.pad/<len>` paths).
        librqbit::torrent_from_bytes(&indexed.torrent_bytes)
            .unwrap()
            .info
            .data
            .validate()
            .unwrap();
        librqbit::torrent_from_bytes(&bare.torrent_bytes)
            .unwrap()
            .info
            .data
            .validate()
            .unwrap();
    }

    #[test]
    fn packing_name_follows_v1_1_repo_at_commit_and_local_fallback() {
        let rev = "3260a77d6f04ad2a5b227b1915b6a1d148140fad";
        assert_eq!(
            packing_name(Some("unsloth/Qwen4-35B-A3B-GGUF"), Some(rev)),
            "unsloth--Qwen4-35B-A3B-GGUF@3260a77d6f04"
        );
        assert_eq!(packing_name(Some("model"), Some(rev)), "model@3260a77d6f04");
        // Without a 40-hex commit, fall back to basename (never `author--model`).
        assert_eq!(
            packing_name(Some("unsloth/Qwen3-32B-GGUF"), None),
            "Qwen3-32B-GGUF"
        );
        assert_eq!(
            packing_name(Some("unsloth/Qwen3-32B-GGUF"), Some("main")),
            "Qwen3-32B-GGUF"
        );
        assert_eq!(packing_name(Some("plain-repo"), None), "plain-repo");
        assert_eq!(packing_name(None, Some(rev)), "model");
        assert_eq!(packing_name(Some("org/.."), Some(rev)), "model");

        // Leading/trailing dot or space are rejected verbatim.
        assert!(validate_root_name(".hidden").is_err());
        assert!(validate_root_name("trailing.").is_err());
        assert!(validate_root_name(" padded").is_err());
        assert!(validate_root_name("padded ").is_err());
    }

    #[test]
    fn collect_folder_inputs_applies_packing_spec_skip_rules() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        std::fs::create_dir_all(root.join(".pad")).unwrap();
        std::fs::create_dir_all(root.join(".git")).unwrap();
        std::fs::create_dir_all(root.join("pkg/__pycache__")).unwrap();
        std::fs::create_dir_all(root.join("sub")).unwrap();

        std::fs::write(root.join("model.gguf"), b"weights").unwrap();
        std::fs::write(root.join("sub/config.json"), b"{}").unwrap();
        std::fs::write(root.join(".pad/1-123"), b"pad").unwrap();
        std::fs::write(root.join(".git/HEAD"), b"ref").unwrap();
        std::fs::write(root.join(".DS_Store"), b"mac").unwrap();
        std::fs::write(root.join("pkg/__pycache__/mod.pyc"), b"pyc").unwrap();
        std::fs::write(root.join("id_rsa"), b"secret").unwrap();
        std::fs::write(root.join("sub/id_rsa.pub"), b"pub").unwrap();
        std::fs::write(root.join("cert.pem"), b"pem").unwrap();
        std::fs::write(root.join("tls.key"), b"key").unwrap();
        std::fs::write(root.join("weights.gguf.incomplete"), b"inc").unwrap();
        std::fs::write(root.join("weights.lock"), b"lock").unwrap();
        std::fs::write(root.join("weights.part"), b"part").unwrap();

        let mut paths: Vec<String> = collect_folder_inputs(root)
            .unwrap()
            .into_iter()
            .map(|input| input.parts().join("/"))
            .collect();
        paths.sort();
        assert_eq!(paths, vec!["model.gguf", "sub/config.json"]);
    }
}
