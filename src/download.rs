//! Files downloaded from the API: the bytes of the answer with the file name
//! and the content type the server sent.

use std::fmt;
use std::path::Path;

use percent_encoding::percent_decode_str;

/// A file the API answered with (`chat().download_file`,
/// `proposals().export`, `batches().export`).
///
/// The whole file is read into memory. Download operations return it inside
/// a [`Response`](crate::Response), which dereferences to it and carries the
/// status, the headers and the request id:
///
/// ```no_run
/// use tungo_sdk::resources::ProposalsExportParams;
/// use tungo_sdk::types::GetCompanyProposalExportFormat;
/// use tungo_sdk::Tungo;
///
/// # async fn run(client: Tungo) -> tungo_sdk::Result<()> {
/// let params = ProposalsExportParams::new().format(GetCompanyProposalExportFormat::Pdf);
/// let file = client.proposals().export("pr_...", &params).await?;
/// println!("{:?} {:?} {} bytes, request {:?}", file.filename, file.content_type, file.len(), file.request_id());
/// # Ok(())
/// # }
/// ```
///
/// `Debug` shows the size of the content instead of its bytes.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct DownloadedFile {
    /// The bytes of the file, exactly as received.
    pub content: Vec<u8>,
    /// The file name from the `Content-Disposition` header (the UTF-8
    /// `filename*` when present, otherwise `filename`); `None` when the
    /// server sent no name. It is the server's suggestion, not a safe path:
    /// do not use it to build one unchecked.
    pub filename: Option<String>,
    /// The `Content-Type` header as sent, parameters included; `None` when
    /// the response has none.
    pub content_type: Option<String>,
}

impl DownloadedFile {
    /// A file with the given content, name and content type.
    pub fn new(content: Vec<u8>, filename: Option<String>, content_type: Option<String>) -> Self {
        DownloadedFile {
            content,
            filename,
            content_type,
        }
    }

    /// The size of the file in bytes.
    pub fn len(&self) -> usize {
        self.content.len()
    }

    /// Whether the file is empty.
    pub fn is_empty(&self) -> bool {
        self.content.is_empty()
    }

    /// Takes the bytes out of the file.
    pub fn into_content(self) -> Vec<u8> {
        self.content
    }

    /// Writes the content to `path` (blocking; the file is created or
    /// replaced). Choose the path yourself: [`DownloadedFile::filename`] is
    /// not a safe path.
    pub fn save(&self, path: impl AsRef<Path>) -> std::io::Result<()> {
        std::fs::write(path, &self.content)
    }
}

impl fmt::Debug for DownloadedFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DownloadedFile")
            .field("filename", &self.filename)
            .field("content_type", &self.content_type)
            .field("content_bytes", &self.content.len())
            .finish()
    }
}

/// The file name of a `Content-Disposition` header value; `None` when the
/// header is absent or names no file.
///
/// Parameters are split on `;` outside quoted strings and their names are
/// case-insensitive; a value is a token or a quoted string (a backslash
/// escapes the next character). `filename*` (RFC 5987: `charset'language'`
/// and percent-encoded bytes) wins over `filename` when its charset is UTF-8
/// and it decodes to valid UTF-8; otherwise it is ignored. An empty name is
/// no name. The name is returned as sent, without any path sanitizing.
///
/// ```
/// use tungo_sdk::download::filename_from_content_disposition;
///
/// let header = "attachment; filename=\"Otchet.xlsx\"; filename*=UTF-8''%D0%9E%D1%82%D1%87%D1%91%D1%82.xlsx";
/// assert_eq!(filename_from_content_disposition(Some(header)).as_deref(), Some("Отчёт.xlsx"));
/// assert_eq!(filename_from_content_disposition(Some("inline")), None);
/// ```
pub fn filename_from_content_disposition(header: Option<&str>) -> Option<String> {
    let params = disposition_params(header?);
    let find = |wanted: &str| {
        params
            .iter()
            .find(|(name, _)| name == wanted)
            .map(|(_, value)| value.as_str())
    };
    if let Some(extended) = find("filename*") {
        if let Some(name) = decode_extended(extended).filter(|name| !name.is_empty()) {
            return Some(name);
        }
    }
    find("filename")
        .filter(|name| !name.is_empty())
        .map(str::to_owned)
}

/// Decodes an RFC 5987 value in UTF-8; `None` for another charset, a bad
/// percent-encoding or bytes that are not UTF-8.
fn decode_extended(value: &str) -> Option<String> {
    let (charset, rest) = value.split_once('\'')?;
    if !charset.eq_ignore_ascii_case("utf-8") {
        return None;
    }
    let (_language, encoded) = rest.split_once('\'')?;
    // A `%` must start two hex digits.
    let bytes = encoded.as_bytes();
    for (i, byte) in bytes.iter().enumerate() {
        if *byte == b'%'
            && !(bytes.get(i + 1).is_some_and(u8::is_ascii_hexdigit)
                && bytes.get(i + 2).is_some_and(u8::is_ascii_hexdigit))
        {
            return None;
        }
    }
    let decoded: Vec<u8> = percent_decode_str(encoded).collect();
    String::from_utf8(decoded).ok()
}

/// The parameters after the disposition type: lower-case name and unquoted
/// value, the first occurrence of a name first.
fn disposition_params(header: &str) -> Vec<(String, String)> {
    let mut parts = Vec::new();
    let mut current = String::new();
    let (mut quoted, mut escaped) = (false, false);
    for c in header.chars() {
        if escaped {
            escaped = false;
        } else if quoted && c == '\\' {
            escaped = true;
        } else if c == '"' {
            quoted = !quoted;
        } else if c == ';' && !quoted {
            parts.push(std::mem::take(&mut current));
            continue;
        }
        current.push(c);
    }
    parts.push(current);

    let mut params: Vec<(String, String)> = Vec::new();
    for part in parts.iter().skip(1) {
        let Some((name, value)) = part.split_once('=') else {
            continue;
        };
        let name = name.trim().to_ascii_lowercase();
        let mut value = value.trim().to_owned();
        if value.len() >= 2 && value.starts_with('"') && value.ends_with('"') {
            let mut unquoted = String::new();
            let mut escape = false;
            for c in value[1..value.len() - 1].chars() {
                if !escape && c == '\\' {
                    escape = true;
                    continue;
                }
                escape = false;
                unquoted.push(c);
            }
            value = unquoted;
        }
        if !params.iter().any(|(seen, _)| *seen == name) {
            params.push((name, value));
        }
    }
    params
}
