use crate::Result;
use serde::{de::DeserializeOwned, Deserialize};
use std::{
    io,
    net::Ipv6Addr,
    str::{self, FromStr},
    time::Duration,
};
use tokio::{
    io::{AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{lookup_host, TcpStream},
    time::timeout,
};

const TIMEOUT: Duration = Duration::from_secs(10);
const MAX_BODY: usize = 16 * 1024 * 1024;
const MAX_HEAD: usize = 16 * 1024;
const HEADER_BATCH: u64 = 2_000;

#[derive(Clone, Debug)]
pub struct PoolClient {
    host: String,
    port: u16,
    authority: String,
    prefix: String,
}

impl FromStr for PoolClient {
    type Err = io::Error;

    fn from_str(url: &str) -> io::Result<Self> {
        let invalid = || {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected http://host[:port][/path]",
            )
        };
        let (scheme, address) = url.split_once("://").ok_or_else(invalid)?;
        if !scheme.eq_ignore_ascii_case("http") {
            return Err(invalid());
        }
        let (authority, path) = address.split_at(address.find('/').unwrap_or(address.len()));
        let (host, port) = if let Some(ipv6) = authority.strip_prefix('[') {
            let (host, suffix) = ipv6.split_once(']').ok_or_else(invalid)?;
            host.parse::<Ipv6Addr>().map_err(|_| invalid())?;
            let port = if suffix.is_empty() {
                None
            } else {
                Some(suffix.strip_prefix(':').ok_or_else(invalid)?)
            };
            (host, port)
        } else {
            let (host, port) = authority
                .split_once(':')
                .map_or((authority, None), |(host, port)| (host, Some(port)));
            let name = host.strip_suffix('.').unwrap_or(host);
            if name.len() > 253
                || !name.split('.').all(|label| {
                    !label.is_empty()
                        && label.len() <= 63
                        && !label.starts_with('-')
                        && !label.ends_with('-')
                        && label
                            .bytes()
                            .all(|c| c.is_ascii_alphanumeric() || c == b'-')
                })
            {
                return Err(invalid());
            }
            (host, port)
        };
        let port = match port {
            Some(port) if !port.is_empty() && port.bytes().all(|c| c.is_ascii_digit()) => {
                port.parse().map_err(|_| invalid())?
            }
            Some(_) => return Err(invalid()),
            None => 80,
        };
        if port == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Pool API port must be greater than zero",
            ));
        }
        if !valid_path(path) {
            return Err(invalid());
        }
        Ok(Self {
            host: host.into(),
            port,
            authority: authority.into(),
            prefix: path.strip_suffix('/').unwrap_or(path).into(),
        })
    }
}

fn valid_path(path: &str) -> bool {
    let mut bytes = path.bytes();
    while let Some(byte) = bytes.next() {
        if byte == b'%' {
            for _ in 0..2 {
                if !bytes.next().is_some_and(|c| c.is_ascii_hexdigit()) {
                    return false;
                }
            }
        } else if !byte.is_ascii_alphanumeric() && !b"/-._~!$&'()*+,;=:@".contains(&byte) {
            return false;
        }
    }
    true
}

impl PoolClient {
    pub async fn health(&self, etag: Option<&str>) -> Result<Option<(Health, Option<String>)>> {
        self.get("/v1/health", etag, false).await
    }

    pub async fn pool(&self, etag: Option<&str>) -> Result<Option<(Pool, Option<String>)>> {
        self.get("/v1/pool", etag, false).await
    }

    pub async fn window(&self, etag: Option<&str>) -> Result<Option<(Window, Option<String>)>> {
        self.get("/v1/window", etag, false).await
    }

    pub async fn share(&self, id: &str) -> Result<Option<Share>> {
        validate_work_id(id)?;
        let share = self
            .get::<Share>(&format!("/v1/share/{id}"), None, true)
            .await?
            .map(|(share, _)| share);
        if share.as_ref().is_some_and(|share| share.work_id != id) {
            return Err(invalid_response("Pool API returned a different share work ID").into());
        }
        Ok(share)
    }

    pub async fn payouts(&self, id: &str) -> Result<Option<Payouts>> {
        validate_work_id(id)?;
        let payouts = self
            .get::<Payouts>(&format!("/v1/block/{id}/payouts"), None, true)
            .await?
            .map(|(payouts, _)| payouts);
        if payouts
            .as_ref()
            .is_some_and(|payouts| payouts.work_id != id)
        {
            return Err(invalid_response("Pool API returned a different payout work ID").into());
        }
        Ok(payouts)
    }

    pub async fn headers(&self, mut from: u64, to: u64) -> Result<Vec<Header>> {
        if from > to {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "invalid header range").into());
        }
        let mut headers = Vec::new();
        loop {
            let end = to.min(from.saturating_add(HEADER_BATCH - 1));
            let path = format!("/v1/grin/headers?from={from}&to={end}");
            let (mut batch, _) = self
                .get::<Headers>(&path, None, false)
                .await?
                .ok_or_else(|| invalid_response("missing header response"))?;
            batch.headers.sort_unstable_by_key(|row| row.height);
            if batch.headers.first().is_some_and(|row| row.height < from)
                || batch.headers.last().is_some_and(|row| row.height > end)
                || batch
                    .headers
                    .windows(2)
                    .any(|pair| pair[0].height == pair[1].height)
            {
                return Err(
                    invalid_response("Pool API returned invalid Grin header heights").into(),
                );
            }
            headers.extend(batch.headers);
            if end == to {
                return Ok(headers);
            }
            from = end + 1;
        }
    }

    async fn get<T: DeserializeOwned>(
        &self,
        path: &str,
        etag: Option<&str>,
        optional: bool,
    ) -> Result<Option<(T, Option<String>)>> {
        let mut request = format!(
            "GET {}{path} HTTP/1.1\r\nHost: {}\r\nAccept: application/json\r\n\
             Accept-Encoding: identity\r\nConnection: close\r\n",
            self.prefix, self.authority,
        );
        if let Some(etag) = etag {
            if !valid_etag(etag.as_bytes()) {
                return Err(invalid_response("invalid ETag").into());
            }
            request.push_str("If-None-Match: ");
            request.push_str(etag);
            request.push_str("\r\n");
        }
        request.push_str("\r\n");

        let mut stream = timeout(TIMEOUT, async {
            let addresses: Vec<_> = lookup_host((self.host.as_str(), self.port))
                .await?
                .collect();
            TcpStream::connect(addresses.as_slice()).await
        })
        .await??;
        timeout(TIMEOUT, stream.write_all(request.as_bytes())).await??;
        timeout(
            TIMEOUT,
            read_response(stream, path, etag.is_some(), optional),
        )
        .await?
    }
}

fn validate_work_id(id: &str) -> io::Result<()> {
    if id.len() == 64 && id.bytes().all(|c| c.is_ascii_hexdigit()) {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid work ID",
        ))
    }
}

fn invalid_response(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

async fn read_line<'a>(
    reader: &mut (impl AsyncBufRead + Unpin),
    buffer: &'a mut Vec<u8>,
    remaining: &mut usize,
) -> io::Result<&'a [u8]> {
    buffer.clear();
    let len = reader
        .take((*remaining).min(MAX_HEAD) as u64)
        .read_until(b'\n', buffer)
        .await?;
    *remaining -= len;
    buffer
        .strip_suffix(b"\r\n")
        .ok_or_else(|| invalid_response("missing or oversized HTTP response line"))
}

fn valid_field_value(value: &[u8]) -> bool {
    value
        .iter()
        .all(|&c| (c >= b' ' && c != 0x7f) || c == b'\t')
}

fn valid_etag(value: &[u8]) -> bool {
    let value = value.strip_prefix(b"W/").unwrap_or(value);
    let [b'"', opaque @ .., b'"'] = value else {
        return false;
    };
    opaque
        .iter()
        .all(|&c| matches!(c, b'!' | b'#'..=b'~' | 0x80..=0xff))
}

fn field(line: &[u8]) -> io::Result<(&[u8], &[u8])> {
    let index = line
        .iter()
        .position(|&c| c == b':')
        .ok_or_else(|| invalid_response("invalid HTTP header"))?;
    let (name, value) = (&line[..index], &line[index + 1..]);
    if name.is_empty()
        || !name
            .iter()
            .all(|c| c.is_ascii_alphanumeric() || b"!#$%&'*+-.^`|~_".contains(c))
        || !valid_field_value(value)
    {
        return Err(invalid_response("invalid HTTP header"));
    }
    Ok((name, value.trim_ascii()))
}

async fn read_response<T: DeserializeOwned>(
    stream: impl AsyncRead + Unpin,
    path: &str,
    conditional: bool,
    optional: bool,
) -> Result<Option<(T, Option<String>)>> {
    let mut reader = BufReader::new(stream);
    let mut remaining = MAX_HEAD;
    let mut line = Vec::new();
    let code = loop {
        let status = read_line(&mut reader, &mut line, &mut remaining).await?;
        let mut parts = status.splitn(3, |&c| c == b' ');
        let version = parts.next().unwrap_or_default();
        let code = parts.next().unwrap_or_default();
        if !matches!(version, b"HTTP/1.1" | b"HTTP/1.0")
            || code.len() != 3
            || !code.iter().all(u8::is_ascii_digit)
            || parts
                .next()
                .is_some_and(|reason| !valid_field_value(reason))
        {
            return Err(invalid_response("invalid HTTP status line").into());
        }
        let code = str::from_utf8(code)?.parse::<u16>()?;
        if !(100..200).contains(&code) {
            break code;
        }
        loop {
            let header = read_line(&mut reader, &mut line, &mut remaining).await?;
            if header.is_empty() {
                break;
            }
            field(header)?;
        }
    };

    let mut length = None;
    let mut chunked = false;
    let mut etag = None;
    loop {
        let header = read_line(&mut reader, &mut line, &mut remaining).await?;
        if header.is_empty() {
            break;
        }
        let (name, value) = field(header)?;
        if name.eq_ignore_ascii_case(b"Content-Length") {
            if length.is_some() || value.is_empty() || !value.iter().all(u8::is_ascii_digit) {
                return Err(invalid_response("invalid HTTP Content-Length").into());
            }
            length = Some(str::from_utf8(value)?.parse::<u64>()?);
        } else if name.eq_ignore_ascii_case(b"Transfer-Encoding") {
            if chunked || !value.eq_ignore_ascii_case(b"chunked") {
                return Err(invalid_response("unsupported HTTP Transfer-Encoding").into());
            }
            chunked = true;
        } else if name.eq_ignore_ascii_case(b"ETag") {
            if etag.is_some() {
                return Err(invalid_response("duplicate HTTP ETag").into());
            }
            etag = Some(
                str::from_utf8(value)
                    .ok()
                    .filter(|tag| valid_etag(tag.as_bytes()))
                    .map(str::to_owned),
            );
        }
    }

    match code {
        304 if conditional => return Ok(None),
        404 if optional => return Ok(None),
        200 => {}
        _ => return Err(io::Error::other(format!("GET {path} returned HTTP {code}")).into()),
    }
    let body = match (chunked, length) {
        (true, Some(_)) => return Err(invalid_response("ambiguous HTTP response framing").into()),
        (true, None) => read_chunks(&mut reader).await?,
        (false, Some(length)) => {
            if length > MAX_BODY as u64 {
                return Err(invalid_response("Pool API response exceeds 16 MiB").into());
            }
            let mut body = vec![0; length as usize];
            reader.read_exact(&mut body).await?;
            body
        }
        (false, None) => {
            let mut body = Vec::new();
            reader
                .take((MAX_BODY + 1) as u64)
                .read_to_end(&mut body)
                .await?;
            if body.len() > MAX_BODY {
                return Err(invalid_response("Pool API response exceeds 16 MiB").into());
            }
            body
        }
    };
    Ok(Some((serde_json::from_slice(&body)?, etag.flatten())))
}

async fn read_chunks(reader: &mut (impl AsyncBufRead + Unpin)) -> io::Result<Vec<u8>> {
    let mut body = Vec::new();
    let mut buffer = Vec::new();
    // Limit framing as well as payload, including repeated chunk extensions.
    let mut metadata = MAX_BODY;
    loop {
        let line = read_line(reader, &mut buffer, &mut metadata).await?;
        let size = line
            .split(|&c| c == b';')
            .next()
            .unwrap_or_default()
            .trim_ascii_end();
        if size.is_empty() || !size.iter().all(u8::is_ascii_hexdigit) || !valid_field_value(line) {
            return Err(invalid_response("invalid HTTP chunk size"));
        }
        let size = str::from_utf8(size)
            .ok()
            .and_then(|size| u64::from_str_radix(size, 16).ok())
            .ok_or_else(|| invalid_response("invalid HTTP chunk size"))?;
        if size == 0 {
            let mut remaining = MAX_HEAD;
            loop {
                let trailer = read_line(reader, &mut buffer, &mut remaining).await?;
                if trailer.is_empty() {
                    return Ok(body);
                }
                field(trailer)?;
            }
        }
        let offset = body.len();
        if size > (MAX_BODY - offset) as u64 {
            return Err(invalid_response("Pool API response exceeds 16 MiB"));
        }
        body.resize(offset + size as usize, 0);
        reader.read_exact(&mut body[offset..]).await?;
        let mut end = [0; 2];
        reader.read_exact(&mut end).await?;
        if end != *b"\r\n" {
            return Err(invalid_response("invalid HTTP chunk terminator"));
        }
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq)]
pub struct Health {
    pub state: String,
    pub native_syncing: bool,
    pub native_sync_status: String,
    pub pool_recovering: bool,
    pub native_peers: usize,
    pub pool_peers: usize,
}

#[derive(Clone, Debug, Deserialize, PartialEq)]
pub struct Pool {
    pub name: String,
    pub pool_id: String,
    pub network: String,
    pub subsidy: u64,
    pub tip_id: Option<String>,
    pub share_difficulty: Option<u64>,
    pub share_graphs: Option<f64>,
    pub grin_height: Option<u64>,
    pub grin_hash: Option<String>,
    pub grin_prev_hash: Option<String>,
    pub grin_canonical_head: bool,
    pub grin_difficulty: Option<u64>,
    pub pool_gps: Option<f64>,
    pub grin_gps: Option<f64>,
    pub network_pct: Option<f64>,
    pub uncle_rate_pct: Option<f64>,
    pub avg_share_interval_secs: Option<f64>,
}

#[derive(Clone, Debug, Deserialize, PartialEq)]
pub struct Window {
    pub available: bool,
    pub receipts: usize,
    pub receipt_limit: usize,
    pub total_units: u16,
    pub next_finder_units: u16,
    pub accounts: Vec<WindowAccount>,
}

#[derive(Clone, Debug, Deserialize, PartialEq)]
pub struct WindowAccount {
    pub account: String,
    pub shares: u32,
    pub units: u16,
    pub window_pct: f64,
    pub payable_pct: f64,
    pub payable: u64,
    pub estimated_gps: Option<f64>,
    pub forfeitures: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Share {
    pub work_id: String,
    pub parent_id: Option<String>,
    pub uncles: Vec<String>,
    pub anchor_height: u64,
    pub anchor_hash: String,
    pub timestamp: i64,
    pub share_difficulty: u64,
    pub grin_difficulty: u64,
    pub account: String,
    pub is_block: bool,
    pub grin_hash: String,
    pub fees: Option<u64>,
    pub finder_value: u64,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Payouts {
    pub work_id: String,
    pub fees: u64,
    pub total_reward: u64,
    pub winners_count: u32,
    pub payouts: Vec<PayoutRow>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct PayoutRow {
    pub row_index: u32,
    pub account: String,
    pub payable: u64,
    pub forfeited: u64,
    pub verdict_code: u8,
    pub verdict_reason: String,
}

#[derive(Deserialize)]
struct Headers {
    headers: Vec<Header>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Header {
    pub height: u64,
    pub hash: String,
}

#[cfg(test)]
#[path = "client_tests.rs"]
mod tests;
