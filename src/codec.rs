//! Framing and packet layout.
//!
//! An iproto packet on the wire is `MP_UINT length` followed by `length`
//! bytes holding two `MessagePack` maps: the header and the body. This module
//! owns both directions of that boundary:
//!
//! * [`Codec`] turns a byte stream into whole packets and back, for use with
//!   `tokio_util::codec::Framed`;
//! * [`Request`] writes a header and lets the caller write a body;
//! * [`Response`] reads a header, locates the interesting parts of the body
//!   (`IPROTO_DATA`, the error, an event) and keeps the bytes around so a
//!   typed decode can happen later, exactly once, straight from the buffer.

use std::collections::{BTreeMap, HashMap};

use bytes::{Buf, Bytes, BytesMut};
use rmpv::Value;
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio_util::codec::{Decoder, Encoder};
use tracing::debug;

use crate::error::{Error, ErrorCode, Result, ServerError};
use crate::iproto::{error as error_key, key, response};
use crate::msgpack::{MapCursor, read_str, read_str_lossy, read_uint};
use crate::tuple::ArrayLike;

/// Largest packet we are willing to buffer, matching the server's own limit.
pub(crate) const DEFAULT_MAX_PACKET: usize = 2 * 1024 * 1024 * 1024;

/// How far the buffer may grow for bytes that have not arrived yet.
const RESERVE_CHUNK: usize = 64 * 1024;

/// Length-prefixed packet framing.
#[derive(Debug)]
pub(crate) struct Codec {
    /// Largest response frame accepted, from `ConnectOptions::max_packet_size`.
    max_packet: usize,
}

impl Codec {
    pub(crate) const fn new(max_packet: usize) -> Self {
        Self { max_packet }
    }
}

impl Decoder for Codec {
    type Item = Response;
    type Error = Error;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Response>> {
        let Some(&marker) = src.first() else { return Ok(None) };
        // The length is a MessagePack unsigned integer; the server always
        // sends the 5-byte `0xce` form, but any width is legal.
        let prefix = match marker {
            0x00..=0x7f => 1,
            0xcc => 2,
            0xcd => 3,
            0xce => 5,
            0xcf => 9,
            other => return Err(Error::protocol(format!("bad packet length marker {other:#04x}"))),
        };
        if src.len() < prefix {
            // Reserve only a little: the buffer grows as bytes really arrive,
            // so a hostile length can never conjure gigabytes of memory.
            src.reserve((prefix - src.len()).min(RESERVE_CHUNK));
            return Ok(None);
        }
        let len = match prefix {
            1 => usize::from(marker),
            2 => usize::from(src[1]),
            3 => usize::from(u16::from_be_bytes([src[1], src[2]])),
            5 => u32::from_be_bytes([src[1], src[2], src[3], src[4]]) as usize,
            _ => {
                let mut wide = [0u8; 8];
                wide.copy_from_slice(&src[1..9]);
                usize::try_from(u64::from_be_bytes(wide))
                    .map_err(|_| Error::protocol("packet length does not fit in memory"))?
            }
        };
        if len > self.max_packet {
            return Err(Error::protocol(format!(
                "packet of {len} bytes exceeds the configured {}-byte limit",
                self.max_packet
            )));
        }
        let total = prefix
            .checked_add(len)
            .filter(|&n| isize::try_from(n).is_ok())
            .ok_or_else(|| Error::protocol("packet length overflow"))?;
        if src.len() < total {
            src.reserve((total - src.len()).min(RESERVE_CHUNK));
            return Ok(None);
        }
        src.advance(prefix);
        let packet = src.split_to(len).freeze();
        Response::parse(&packet).map(Some)
    }
}

impl Encoder<Bytes> for Codec {
    type Error = Error;

    fn encode(&mut self, packet: Bytes, dst: &mut BytesMut) -> Result<()> {
        // Take over a large, uniquely owned frame rather than growing a second
        // buffer to copy it. Never displace earlier requests in the batch.
        if dst.is_empty()
            && (packet.len() >= crate::connection::HIGH_WATER || !dst.try_reclaim(packet.len()))
        {
            match packet.try_into_mut() {
                Ok(frame) => *dst = frame,
                Err(shared) => dst.extend_from_slice(&shared),
            }
        } else {
            dst.extend_from_slice(&packet);
        }
        Ok(())
    }
}

/// A request under construction, written into a single buffer: the 5-byte
/// `0xce` length prefix, the header map, then the body map's entries. The
/// body-map marker is a one-byte placeholder that `finish` patches with the
/// entry count, so a request never has more than 15 body entries.
#[derive(Debug)]
pub(crate) struct Request {
    buf: Vec<u8>,
    /// Offset of the body-map marker byte inside `buf`.
    body_marker: usize,
    entries: u32,
}

impl Request {
    /// Recover required capabilities from a frame produced by this builder.
    /// All client DML addresses spaces by name. SELECT puts KEY last so we
    /// can stop before either a pagination tuple or the search key itself.
    pub(crate) fn requirements(packet: &[u8]) -> Result<u64> {
        use crate::iproto::{Feature, request};
        let bit = |feature: Feature| 1_u64 << feature.code();
        let packet = packet.get(5..).ok_or_else(|| Error::protocol("missing request prefix"))?;
        let mut header = MapCursor::new(packet)?;
        let mut ty = None;
        let mut mask = 0;
        while let Some((k, _, value)) = header.next()? {
            if k == u64::from(key::REQUEST_TYPE) {
                ty = Some(read_uint(value)?);
            } else if k == u64::from(key::STREAM_ID) {
                mask |= bit(Feature::Streams);
            }
        }
        let ty = ty.ok_or_else(|| Error::protocol("missing request type"))?;
        match ty {
            request::SELECT
            | request::INSERT
            | request::REPLACE
            | request::UPDATE
            | request::DELETE
            | request::UPSERT
            | request::INSERT_ARROW => mask |= bit(Feature::SpaceAndIndexNames),
            request::BEGIN | request::COMMIT | request::ROLLBACK => {
                mask |= bit(Feature::Transactions);
            }
            request::WATCH_ONCE => mask |= bit(Feature::WatchOnce),
            request::WATCH | request::UNWATCH => mask |= bit(Feature::Watchers),
            _ => {}
        }
        if ty == request::INSERT_ARROW {
            mask |= bit(Feature::InsertArrow);
        }
        if matches!(ty, request::SELECT | request::BEGIN | request::COMMIT) {
            let mut body = MapCursor::new(&packet[header.end()..])?;
            while let Some(k) = body.peek_key()? {
                match u8::try_from(k).ok() {
                    Some(key::KEY) => break,
                    Some(key::AFTER_POSITION | key::AFTER_TUPLE | key::FETCH_POSITION) => {
                        mask |= bit(Feature::Pagination);
                        break;
                    }
                    Some(key::IS_SYNC) => {
                        mask |= bit(Feature::IsSync);
                        break;
                    }
                    _ => {
                        body.next()?;
                    }
                }
            }
        }
        Ok(mask)
    }

    /// Begin a request of type `ty`, optionally inside a stream.
    pub(crate) fn new(ty: u64, sync: u64, stream_id: Option<u64>) -> Self {
        let mut buf = Vec::with_capacity(96);
        buf.extend_from_slice(&[0xce, 0, 0, 0, 0]);
        let header_len = 2 + u32::from(stream_id.is_some());
        rmp::encode::write_map_len(&mut buf, header_len).expect("vec write");
        put_uint(&mut buf, key::REQUEST_TYPE, ty);
        put_uint(&mut buf, key::SYNC, sync);
        if let Some(stream_id) = stream_id {
            put_uint(&mut buf, key::STREAM_ID, stream_id);
        }
        let body_marker = buf.len();
        buf.push(0x80);
        Self { buf, body_marker, entries: 0 }
    }

    fn key(&mut self, k: u8) {
        self.entries += 1;
        rmp::encode::write_uint(&mut self.buf, u64::from(k)).expect("vec write");
    }

    pub(crate) fn uint(mut self, k: u8, v: u64) -> Self {
        self.key(k);
        rmp::encode::write_uint(&mut self.buf, v).expect("vec write");
        self
    }

    pub(crate) fn str(mut self, k: u8, v: &str) -> Self {
        self.key(k);
        rmp::encode::write_str(&mut self.buf, v).expect("vec write");
        self
    }

    pub(crate) fn bool(mut self, k: u8, v: bool) -> Self {
        self.key(k);
        rmp::encode::write_bool(&mut self.buf, v).expect("vec write");
        self
    }

    pub(crate) fn f64(mut self, k: u8, v: f64) -> Self {
        self.key(k);
        rmp::encode::write_f64(&mut self.buf, v).expect("vec write");
        self
    }

    /// Write `value` with serde. `expect_array` demands that it serialised to
    /// an `MP_ARRAY`, which is what every tuple-, key- and argument-shaped
    /// field must be; a scalar there is a mistake worth catching client-side.
    pub(crate) fn serialized<T: Serialize + ?Sized>(
        mut self,
        k: u8,
        value: &T,
        expect_array: bool,
    ) -> Result<Self> {
        self.key(k);
        let start = self.buf.len();
        rmp_serde::encode::write(&mut self.buf, value).map_err(Error::encode)?;
        if expect_array && !is_array_marker(self.buf.get(start).copied()) {
            return Err(Error::encode(NotAnArray));
        }
        Ok(self)
    }

    /// Write `payload` as the `MessagePack` extension `tag`.
    pub(crate) fn ext(mut self, k: u8, tag: i8, payload: &[u8]) -> Result<Self> {
        self.key(k);
        let len = u32::try_from(payload.len())
            .map_err(|_| Error::protocol("extension payload exceeds 4 GiB"))?;
        rmp::encode::write_ext_meta(&mut self.buf, len, tag).expect("vec write");
        self.buf.extend_from_slice(payload);
        Ok(self)
    }

    /// Write a tuple-, key- or argument-shaped value straight into the body,
    /// with no intermediate buffer.
    pub(crate) fn array<T: ArrayLike + ?Sized>(self, k: u8, value: &T) -> Result<Self> {
        self.array_checked(k, value, |_| Ok(()))
    }

    /// Validate the exact bytes encoded for a field, without a temporary buffer.
    pub(crate) fn array_checked<T: ArrayLike + ?Sized>(
        mut self,
        k: u8,
        value: &T,
        check: impl FnOnce(&[u8]) -> Result<()>,
    ) -> Result<Self> {
        self.key(k);
        let start = self.buf.len();
        value.encode(&mut self.buf)?;
        check(&self.buf[start..])?;
        Ok(self)
    }

    /// Encode a key in place and read back just its array header.
    pub(crate) fn counted_array<T: ArrayLike + ?Sized>(
        self,
        k: u8,
        value: &T,
    ) -> Result<(Self, u32)> {
        let mut count = 0;
        let request = self.array_checked(k, value, |mut bytes| {
            count =
                rmp::decode::read_array_len(&mut bytes).map_err(|_| Error::encode(NotAnArray))?;
            Ok(())
        })?;
        Ok((request, count))
    }

    /// Write an already-encoded `MessagePack` value verbatim.
    pub(crate) fn raw(mut self, k: u8, msgpack: &[u8]) -> Self {
        self.key(k);
        self.buf.extend_from_slice(msgpack);
        self
    }

    /// Write an array made of pre-encoded elements.
    pub(crate) fn raw_array(mut self, k: u8, (len, elements): (u32, Vec<u8>)) -> Self {
        self.key(k);
        rmp::encode::write_array_len(&mut self.buf, len).expect("vec write");
        self.buf.extend_from_slice(&elements);
        self
    }

    /// Seal the packet: patch the body-map marker and the length prefix.
    pub(crate) fn finish(mut self) -> Result<Bytes> {
        let entries = u8::try_from(self.entries)
            .ok()
            .filter(|&n| n <= 15)
            .ok_or_else(|| Error::protocol("too many request body fields"))?;
        self.buf[self.body_marker] = 0x80 | entries;
        let len = request_len(self.buf.len() - 5)?;
        self.buf[1..5].copy_from_slice(&len.to_be_bytes());
        Ok(Bytes::from(self.buf))
    }
}

fn request_len(size: usize) -> Result<u32> {
    u32::try_from(size)
        .ok()
        .filter(|_| size <= DEFAULT_MAX_PACKET)
        .ok_or_else(|| Error::protocol("request exceeds the 2 GiB packet limit"))
}

fn put_uint(buf: &mut Vec<u8>, k: u8, v: u64) {
    rmp::encode::write_uint(buf, u64::from(k)).expect("vec write");
    rmp::encode::write_uint(buf, v).expect("vec write");
}

fn raw_row_len(bytes: &[u8]) -> Result<usize> {
    if !is_array_marker(bytes.first().copied()) {
        return Err(Error::protocol("expected tuple array"));
    }
    crate::msgpack::value_len(bytes)
}

const fn is_array_marker(marker: Option<u8>) -> bool {
    matches!(marker, Some(0x90..=0x9f | 0xdc | 0xdd))
}

#[derive(Debug)]
struct NotAnArray;

impl std::fmt::Display for NotAnArray {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(
            "value must serialize to a MessagePack array (a tuple, a struct, a Vec or a slice); \
             a bare scalar is not a tuple — wrap it: `(value,)`",
        )
    }
}

impl std::error::Error for NotAnArray {}

/// What kind of packet a [`Response`] is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    /// A reply to a request, carrying `IPROTO_DATA`.
    Ok,
    /// An out-of-band `box.session.push()` chunk for a request still running.
    Chunk,
    /// A reply that failed; the error is in [`Response::error`].
    Error,
    /// A server-initiated event for a watched key; has no sync.
    Event,
}

/// A parsed packet: header fields plus located body slices.
#[derive(Debug, Clone)]
pub(crate) struct Response {
    pub(crate) kind: Kind,
    pub(crate) sync: u64,
    pub(crate) schema_version: Option<u64>,
    body: Bytes,
    data: Option<(usize, usize)>,
    position: Option<String>,
    // Boxed so an OK response — the common case — does not carry a 150-byte
    // `ServerError` inline; only the error path pays for the allocation.
    error: Option<Box<ServerError>>,
    event_key: Option<String>,
    event_data: Option<(usize, usize)>,
    metadata: Option<(usize, usize)>,
    bind_metadata: Option<(usize, usize)>,
    sql_info: Option<(usize, usize)>,
    bind_count: Option<u64>,
    stmt_id: Option<u64>,
}

impl Response {
    fn parse(packet: &Bytes) -> Result<Self> {
        let mut header = MapCursor::new(packet)?;
        let mut request_type = None;
        let mut sync = None;
        let mut schema_version = None;
        while let Some((k, _, v)) = header.next()? {
            match u8::try_from(k).unwrap_or(u8::MAX) {
                key::REQUEST_TYPE if request_type.is_some() => {
                    return Err(Error::protocol("duplicate request type"));
                }
                key::REQUEST_TYPE => request_type = Some(read_uint(v)?),
                key::SYNC if sync.is_some() => return Err(Error::protocol("duplicate sync")),
                key::SYNC => sync = Some(read_uint(v)?),
                key::SCHEMA_VERSION => schema_version = Some(read_uint(v)?),
                _ => {}
            }
        }
        let request_type =
            request_type.ok_or_else(|| Error::protocol("response header has no request type"))?;
        let header_len = header.end();

        let kind = match request_type {
            response::OK => Kind::Ok,
            response::CHUNK => Kind::Chunk,
            response::EVENT => Kind::Event,
            t if t & response::ERROR_FLAG != 0 && u16::try_from(t).is_ok() => Kind::Error,
            other => return Err(Error::protocol(format!("unknown response type {other:#x}"))),
        };

        let sync = match sync {
            Some(sync) => sync,
            None if kind == Kind::Event => 0,
            None => return Err(Error::protocol("response header has no sync")),
        };
        let mut this = Self {
            kind,
            sync,
            schema_version,
            body: packet.slice(header_len..),
            data: None,
            position: None,
            error: None,
            event_key: None,
            event_data: None,
            metadata: None,
            bind_metadata: None,
            sql_info: None,
            bind_count: None,
            stmt_id: None,
        };

        this.parse_body(request_type)?;
        Ok(this)
    }

    fn parse_body(&mut self, request_type: u64) -> Result<()> {
        let this = self;
        let kind = this.kind;
        let bytes = if this.body.is_empty() { &[0x80][..] } else { &this.body[..] };
        let mut body = MapCursor::new(bytes)?;
        let mut error_24 = None;
        let mut error_ext = None;
        let defer = (kind == Kind::Ok).then_some(key::DATA);
        while let Some((k, start, v)) = body.next_entry(defer)? {
            let range = (start, start + v.len());
            match u8::try_from(k).unwrap_or(u8::MAX) {
                key::DATA if this.data.is_some() => return Err(Error::protocol("duplicate DATA")),
                key::DATA => this.data = Some(range),
                key::POSITION => this.position = Some(read_str(v)?.to_owned()),
                key::ERROR_24 => error_24 = Some(v),
                key::ERROR => error_ext = Some(v),
                key::EVENT_KEY if this.event_key.is_some() => {
                    return Err(Error::protocol("duplicate event key"));
                }
                key::EVENT_KEY => this.event_key = Some(read_str(v)?.to_owned()),
                key::EVENT_DATA if this.event_data.is_some() => {
                    return Err(Error::protocol("duplicate event data"));
                }
                key::EVENT_DATA => this.event_data = Some(range),
                key::METADATA => this.metadata = Some(range),
                key::BIND_METADATA => this.bind_metadata = Some(range),
                key::SQL_INFO => this.sql_info = Some(range),
                key::BIND_COUNT => this.bind_count = Some(read_uint(v)?),
                key::STMT_ID => this.stmt_id = Some(read_uint(v)?),
                _ => {}
            }
        }

        if body.end() != bytes.len() {
            return Err(Error::protocol("trailing bytes after response body"));
        }
        if kind == Kind::Chunk && this.data.is_none() {
            return Err(Error::protocol("chunk without DATA"));
        }
        if kind == Kind::Event && this.event_key.is_none() {
            return Err(Error::protocol("event without key"));
        }
        if kind == Kind::Error {
            let code =
                u32::try_from(request_type & !response::ERROR_FLAG).expect("16-bit response type");
            let fallback = || {
                ServerError::from_message(
                    code,
                    error_24.and_then(|v| read_str_lossy(v).ok()).map_or_else(
                        || String::from("unknown server error"),
                        std::borrow::Cow::into_owned,
                    ),
                )
            };
            this.error = Some(Box::new(match error_ext {
                // A malformed IPROTO_ERROR must not take the packet down
                // with it; the 0x31 string carries the same message.
                Some(bytes) => match decode_error_map(bytes, code) {
                    Ok(err) => err,
                    Err(err) => {
                        debug!(error = %err, "malformed MP_ERROR; using IPROTO_ERROR_24");
                        fallback()
                    }
                },
                None => fallback(),
            }));
        }
        Ok(())
    }

    /// The `IPROTO_DATA` payload, decoded as `T`.
    pub(crate) fn data<T: DeserializeOwned>(&self) -> Result<T> {
        let mut decoder = rmp_serde::Deserializer::new(self.data_bytes());
        let result = T::deserialize(&mut decoder).map_err(Error::decode)?;
        if !decoder.get_ref().is_empty() {
            return Err(Error::protocol("trailing bytes after DATA"));
        }
        Ok(result)
    }

    fn raw_data(self) -> Result<(u32, Bytes)> {
        let (start, end) = self.data.ok_or_else(|| Error::protocol("missing DATA"))?;
        let mut tail = self.body;
        tail.truncate(end);
        tail.advance(start);
        let mut cursor = &tail[..];
        let count = rmp::decode::read_array_len(&mut cursor)
            .map_err(|_| Error::protocol("expected DATA array"))?;
        tail.advance(tail.len() - cursor.len());
        Ok((count, tail))
    }

    /// Take a single raw row without a result vector or an extra shared buffer handle.
    pub(crate) fn into_raw_one(self) -> Result<Option<Bytes>> {
        let (count, tail) = self.raw_data()?;
        match count {
            0 if tail.is_empty() => Ok(None),
            1 if raw_row_len(&tail)? == tail.len() => Ok(Some(tail)),
            _ => Err(Error::protocol("expected zero or one complete tuple in DATA")),
        }
    }

    /// Split DATA without re-encoding tuple fields or dropping their array markers.
    pub(crate) fn into_raw_rows(self) -> Result<Vec<Bytes>> {
        let (count, mut tail) = self.raw_data()?;
        let mut rows = Vec::new();
        for _ in 0..count {
            let len = raw_row_len(&tail)?;
            rows.push(tail.split_to(len));
        }
        if !tail.is_empty() {
            return Err(Error::protocol("trailing bytes after DATA"));
        }
        Ok(rows)
    }

    /// The whole body as a map of `(key, value)`, materialised. For the rare
    /// packets whose body is small and irregular (`IPROTO_ID`), not for data.
    pub(crate) fn body_map(&self) -> Result<HashMap<u64, Value>> {
        let mut map = HashMap::new();
        if self.body.is_empty() {
            return Ok(map);
        }
        let mut cursor = MapCursor::new(&self.body)?;
        while let Some((k, _, v)) = cursor.next()? {
            let value = rmpv::decode::read_value(&mut &v[..])
                .map_err(|e| Error::protocol(format!("malformed body value: {e}")))?;
            map.insert(k, value);
        }
        Ok(map)
    }

    /// The `IPROTO_DATA` payload as raw `MessagePack` (`nil` if absent).
    pub(crate) fn data_bytes(&self) -> &[u8] {
        self.slice(self.data).unwrap_or(&[0xc0])
    }

    /// The `IPROTO_DATA` payload as a zero-copy slice of the packet, for a
    /// `box.session.push()` chunk that is consumed right away.
    pub(crate) fn chunk_bytes(&self) -> Option<Bytes> {
        let (start, end) = self.data?;
        Some(self.body.slice(start..end))
    }

    /// Whether the body carries `IPROTO_DATA` at all.
    pub(crate) const fn has_data(&self) -> bool {
        self.data.is_some()
    }

    /// SQL: the `IPROTO_METADATA` array describing result columns.
    pub(crate) fn metadata_bytes(&self) -> Option<&[u8]> {
        self.slice(self.metadata)
    }

    /// SQL: the `IPROTO_BIND_METADATA` array describing parameters.
    pub(crate) fn bind_metadata_bytes(&self) -> Option<&[u8]> {
        self.slice(self.bind_metadata)
    }

    /// SQL: the `IPROTO_SQL_INFO` map of a data-changing statement.
    pub(crate) fn sql_info_bytes(&self) -> Option<&[u8]> {
        self.slice(self.sql_info)
    }

    /// SQL: how many parameters a prepared statement takes.
    pub(crate) const fn bind_count(&self) -> Option<u64> {
        self.bind_count
    }

    /// SQL: the id of a freshly prepared statement.
    pub(crate) const fn stmt_id(&self) -> Option<u64> {
        self.stmt_id
    }

    fn slice(&self, range: Option<(usize, usize)>) -> Option<&[u8]> {
        let (start, end) = range?;
        Some(&self.body[start..end])
    }

    /// The pagination position returned when `fetch_position` was set.
    pub(crate) const fn take_position(&mut self) -> Option<String> {
        self.position.take()
    }

    /// The watched key and its data for an event packet.
    pub(crate) fn event(&self) -> Option<(&str, &[u8])> {
        let key = self.event_key.as_deref()?;
        Some((key, self.slice(self.event_data).unwrap_or(&[0xc0])))
    }

    /// Turn an error packet into its [`ServerError`].
    pub(crate) fn into_error(self) -> ServerError {
        self.error.map_or_else(|| ServerError::from_message(0, "unknown server error"), |err| *err)
    }
}

/// Decode the map under `IPROTO_ERROR` (or the payload of an `MP_ERROR` ext).
///
/// Layout: `{ MP_ERROR_STACK: [ frame, frame, ... ] }`, first frame outermost.
fn decode_error_map(bytes: &[u8], code: u32) -> Result<ServerError> {
    let mut cursor = bytes;
    let value = rmpv::decode::read_value(&mut cursor)
        .map_err(|e| Error::protocol(format!("malformed MP_ERROR: {e}")))?;
    let stack = value
        .as_map()
        .and_then(|entries| {
            entries
                .iter()
                .find(|(k, _)| k.as_u64() == Some(u64::from(error_key::STACK)))
                .map(|(_, v)| v)
        })
        .and_then(Value::as_array)
        .ok_or_else(|| Error::protocol("MP_ERROR without a stack"))?;

    let (first, causes) =
        stack.split_first().ok_or_else(|| Error::protocol("empty error stack"))?;
    let mut outer = decode_error_frame(first)?;
    if outer.code != ErrorCode(code) {
        return Err(Error::protocol("MP_ERROR code disagrees with header"));
    }
    outer.cause = causes.iter().map(decode_error_frame).collect::<Result<_>>()?;
    Ok(outer)
}

fn decode_error_frame(frame: &Value) -> Result<ServerError> {
    let entries = frame.as_map().ok_or_else(|| Error::protocol("MP_ERROR frame is not a map"))?;
    let mut err = ServerError::from_message(0, "");
    let mut code = None;
    let mut message = None;
    for (k, v) in entries {
        match k.as_u64().and_then(|k| u8::try_from(k).ok()) {
            Some(error_key::TYPE) => err.kind = lossy_str(v),
            Some(error_key::FILE) => err.file = v.as_str().map(str::to_owned),
            Some(error_key::LINE) => err.line = v.as_u64(),
            Some(error_key::MESSAGE) if matches!(v, Value::String(_)) => {
                message = Some(lossy_str(v));
            }
            Some(error_key::ERRNO) => err.errno = v.as_u64().unwrap_or(0),
            Some(error_key::ERRCODE) => {
                code = v.as_u64().and_then(|c| u32::try_from(c).ok());
            }
            Some(error_key::FIELDS) => {
                err.fields = v
                    .as_map()
                    .map(|fields| {
                        fields
                            .iter()
                            .filter_map(|(k, v)| Some((k.as_str()?.to_owned(), v.clone())))
                            .collect::<BTreeMap<_, _>>()
                    })
                    .unwrap_or_default();
            }
            _ => {}
        }
    }
    err.code = ErrorCode(code.ok_or_else(|| Error::protocol("missing MP_ERROR code"))?);
    err.message = message.ok_or_else(|| Error::protocol("missing MP_ERROR message"))?;
    Ok(err)
}

/// A text field from an error frame: valid UTF-8 verbatim, anything else
/// lossily from the raw bytes rather than dropped.
fn lossy_str(value: &Value) -> String {
    match value {
        Value::String(text) => match text.as_str() {
            Some(text) => text.to_owned(),
            None => String::from_utf8_lossy(text.as_bytes()).into_owned(),
        },
        _ => String::new(),
    }
}

/// Serialise `value` to a standalone `MessagePack` buffer.
pub(crate) fn to_msgpack<T: Serialize + ?Sized>(value: &T) -> Result<Vec<u8>> {
    let mut buf = Vec::new();
    rmp_serde::encode::write(&mut buf, value).map_err(Error::encode)?;
    Ok(buf)
}

/// Like [`to_msgpack`], but the value must be tuple-shaped (an `MP_ARRAY`).
pub(crate) fn to_msgpack_array<T: Serialize + ?Sized>(value: &T) -> Result<Vec<u8>> {
    let buf = to_msgpack(value)?;
    if is_array_marker(buf.first().copied()) { Ok(buf) } else { Err(Error::encode(NotAnArray)) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iproto::request;

    /// A whole frame: the `0xce` length prefix, then header and body maps.
    fn packet(header: &Value, body: &Value) -> Bytes {
        let mut buf = Vec::new();
        rmpv::encode::write_value(&mut buf, header).unwrap();
        rmpv::encode::write_value(&mut buf, body).unwrap();
        let mut frame = Vec::with_capacity(buf.len() + 5);
        frame.push(0xce);
        frame.extend_from_slice(&u32::try_from(buf.len()).unwrap().to_be_bytes());
        frame.extend_from_slice(&buf);
        Bytes::from(frame)
    }

    fn map(entries: Vec<(u8, Value)>) -> Value {
        Value::Map(entries.into_iter().map(|(k, v)| (Value::from(k), v)).collect())
    }

    #[test]
    fn request_layout_matches_the_reference_select() {
        // The documented `select` packet: header {0: 1, 1: 4}, body of six keys.
        let bytes = Request::new(request::SELECT, 4, None)
            .uint(key::SPACE_ID, 512)
            .uint(key::INDEX_ID, 0)
            .uint(key::ITERATOR, 0)
            .uint(key::OFFSET, 0)
            .uint(key::LIMIT, u64::from(u32::MAX))
            .serialized(key::KEY, &(280u32,), true)
            .unwrap()
            .finish()
            .unwrap();
        let mut cursor = &bytes[5..];
        let header = rmpv::decode::read_value(&mut cursor).unwrap();
        let body = rmpv::decode::read_value(&mut cursor).unwrap();
        assert_eq!(header, map(vec![(0, Value::from(1)), (1, Value::from(4))]));
        assert_eq!(
            body,
            map(vec![
                (0x10, Value::from(512)),
                (0x11, Value::from(0)),
                (0x14, Value::from(0)),
                (0x13, Value::from(0)),
                (0x12, Value::from(u32::MAX)),
                (0x20, Value::Array(vec![Value::from(280)])),
            ])
        );
    }

    #[test]
    fn scalar_where_a_tuple_is_expected_is_rejected_client_side() {
        let err = Request::new(request::INSERT, 1, None)
            .uint(key::SPACE_ID, 512)
            .serialized(key::TUPLE, &5u32, true)
            .unwrap_err();
        assert!(matches!(err, Error::Encode(_)));
        assert!(err.to_string().contains("wrap it"));
    }

    #[test]
    fn stream_id_lands_in_the_header() {
        let bytes = Request::new(request::PING, 9, Some(3)).finish().unwrap();
        let mut cursor = &bytes[5..];
        let header = rmpv::decode::read_value(&mut cursor).unwrap();
        assert_eq!(
            header,
            map(vec![(0, Value::from(0x40)), (1, Value::from(9)), (0x0a, Value::from(3))])
        );
    }

    #[test]
    fn decodes_ok_response_and_data_lazily() {
        let packet = packet(
            &map(vec![(0x00, Value::from(0)), (0x01, Value::from(7)), (0x05, Value::from(100))]),
            &map(vec![(
                0x30,
                Value::Array(vec![Value::Array(vec![Value::from(1), Value::from("AAA")])]),
            )]),
        );
        let mut framed = BytesMut::new();
        Codec::new(DEFAULT_MAX_PACKET).encode(packet, &mut framed).unwrap();
        let mut codec = Codec::new(DEFAULT_MAX_PACKET);
        let response = codec.decode(&mut framed).unwrap().expect("a whole packet");
        assert_eq!(response.kind, Kind::Ok);
        assert_eq!(response.sync, 7);
        assert_eq!(response.schema_version, Some(100));
        let rows: Vec<(u64, String)> = response.data().unwrap();
        assert_eq!(rows, vec![(1, "AAA".to_owned())]);
        assert!(framed.is_empty());
    }

    #[test]
    fn large_frames_preserve_shared_data_and_batch_order() {
        let mut codec = Codec::new(DEFAULT_MAX_PACKET);
        let mut buf = BytesMut::new();
        let large = Bytes::from(vec![7; 16 * 1024]);
        codec.encode(large.clone(), &mut buf).unwrap();
        assert_eq!(buf, large);
        buf.advance(buf.len());
        codec.encode(Bytes::from_static(b"first"), &mut buf).unwrap();
        codec.encode(large, &mut buf).unwrap();
        assert_eq!(&buf[..5], b"first");
        assert_eq!(buf[5..], [7; 16 * 1024]);
    }

    #[test]
    fn partial_frames_wait_for_more_bytes() {
        let packet =
            packet(&map(vec![(0x00, Value::from(0)), (0x01, Value::from(1))]), &map(vec![]));
        let mut framed = BytesMut::new();
        Codec::new(DEFAULT_MAX_PACKET).encode(packet, &mut framed).unwrap();
        let cut = framed.split_off(4);
        let mut codec = Codec::new(DEFAULT_MAX_PACKET);
        assert!(codec.decode(&mut framed).unwrap().is_none());
        framed.unsplit(cut);
        assert!(codec.decode(&mut framed).unwrap().is_some());
    }

    #[test]
    fn decodes_the_documented_error_stack() {
        let frame = map(vec![
            (0x00, Value::from("ClientError")),
            (0x01, Value::from("builtin/box/schema.lua")),
            (0x02, Value::from(1234)),
            (0x03, Value::from("Space '_space' already exists")),
            (0x04, Value::from(0)),
            (0x05, Value::from(10)),
        ]);
        let packet = packet(
            &map(vec![(0x00, Value::from(0x800a)), (0x01, Value::from(5))]),
            &map(vec![
                (0x31, Value::from("Space '_space' already exists")),
                (0x52, map(vec![(0x00, Value::Array(vec![frame]))])),
            ]),
        );
        let mut framed = BytesMut::new();
        Codec::new(DEFAULT_MAX_PACKET).encode(packet, &mut framed).unwrap();
        let mut codec = Codec::new(DEFAULT_MAX_PACKET);
        let response = codec.decode(&mut framed).unwrap().unwrap();
        assert_eq!(response.kind, Kind::Error);
        let err = response.into_error();
        assert_eq!(err.code, ErrorCode::SPACE_EXISTS);
        assert_eq!(err.kind, "ClientError");
        assert_eq!(err.line, Some(1234));
        assert_eq!(err.to_string(), "Space '_space' already exists");
    }

    #[test]
    fn events_carry_key_and_data() {
        let packet = packet(
            &map(vec![(0x00, Value::from(0x4c))]),
            &map(vec![(0x57, Value::from("box.shutdown")), (0x58, Value::from(true))]),
        );
        let mut framed = BytesMut::new();
        Codec::new(DEFAULT_MAX_PACKET).encode(packet, &mut framed).unwrap();
        let mut codec = Codec::new(DEFAULT_MAX_PACKET);
        let response = codec.decode(&mut framed).unwrap().unwrap();
        assert_eq!(response.kind, Kind::Event);
        let (k, data) = response.event().unwrap();
        assert_eq!(k, "box.shutdown");
        assert_eq!(data, &[0xc3]);
    }

    #[test]
    fn request_carries_its_own_length_prefix() {
        let bytes = Request::new(request::PING, 1, None).finish().unwrap();
        assert_eq!(bytes[0], 0xce);
        let len = u32::from_be_bytes(bytes[1..5].try_into().unwrap());
        assert_eq!(len as usize, bytes.len() - 5);
    }

    #[test]
    fn non_utf8_error_text_decodes_lossily() {
        // { 0x31: <str of ff fe> }: the text is not UTF-8 but the error is.
        let body = [0x81, 0x31, 0xa2, 0xff, 0xfe];
        let packet =
            packet_bytes(&map(vec![(0x00, Value::from(0x8020)), (0x01, Value::from(5))]), &body);
        let mut framed = BytesMut::from(&packet[..]);
        let mut codec = Codec::new(DEFAULT_MAX_PACKET);
        let response = codec.decode(&mut framed).unwrap().unwrap();
        assert_eq!(response.kind, Kind::Error);
        let err = response.into_error();
        assert_eq!(err.code, ErrorCode(0x20));
        assert!(err.message.contains('\u{fffd}'), "{}", err.message);
    }

    #[test]
    fn malformed_error_extension_falls_back_to_error_24() {
        // 0x52 must be a map with a stack; an integer is not, but 0x31 is fine.
        let body = [0x82, 0x31, 0xa4, b'g', b'o', b'n', b'e', 0x52, 0x07];
        let packet =
            packet_bytes(&map(vec![(0x00, Value::from(0x8020)), (0x01, Value::from(5))]), &body);
        let mut framed = BytesMut::from(&packet[..]);
        let mut codec = Codec::new(DEFAULT_MAX_PACKET);
        let response = codec.decode(&mut framed).unwrap().unwrap();
        let err = response.into_error();
        assert_eq!(err.code, ErrorCode(0x20));
        assert_eq!(err.message, "gone");
    }

    #[test]
    fn a_claimed_length_does_not_preallocate() {
        // A frame header claiming 1 GiB, and nothing more.
        let mut framed = BytesMut::from(&[0xce, 0x40, 0x00, 0x00, 0x00][..]);
        let mut codec = Codec::new(DEFAULT_MAX_PACKET);
        assert!(codec.decode(&mut framed).unwrap().is_none());
        assert!(framed.capacity() <= 128 * 1024, "capacity grew to {}", framed.capacity());
    }

    #[test]
    fn a_length_above_the_configured_limit_is_an_error() {
        let mut framed = BytesMut::from(&[0xce, 0x00, 0x00, 0x08, 0x00][..]);
        let mut codec = Codec::new(1024);
        let err = codec.decode(&mut framed).unwrap_err();
        assert!(err.to_string().contains("1024"), "{err}");
    }

    #[test]
    fn reconnect_requirements_distinguish_stream_and_body_options() {
        use crate::iproto::Feature;
        let mask = |req: Request| Request::requirements(&req.finish().unwrap()).unwrap();
        let bit = |feature: Feature| 1_u64 << feature.code();
        assert_eq!(mask(Request::new(request::CALL, 1, None)), 0);
        assert_eq!(
            mask(Request::new(request::BEGIN, 1, Some(1)).bool(key::IS_SYNC, true)),
            bit(Feature::Streams) | bit(Feature::Transactions) | bit(Feature::IsSync)
        );
        let (select, count) = Request::new(request::SELECT, 1, None)
            .str(key::SPACE_NAME, "s")
            .bool(key::FETCH_POSITION, true)
            .counted_array(key::KEY, &(1, 2))
            .unwrap();
        assert_eq!(count, 2);
        assert_eq!(mask(select), bit(Feature::SpaceAndIndexNames) | bit(Feature::Pagination));
    }

    #[test]
    fn length_limits_do_not_wrap() {
        let mut framed = BytesMut::from(&[0xcf, 255, 255, 255, 255, 255, 255, 255, 255][..]);
        assert!(Codec::new(usize::MAX).decode(&mut framed).is_err());
        assert!(request_len(DEFAULT_MAX_PACKET + 1).is_err());
    }

    fn reply(bytes: &'static [u8]) -> Result<Response> {
        Response::parse(&Bytes::from_static(bytes))
    }

    #[test]
    fn routing_requires_explicit_sync_and_valid_payloads() {
        assert!(reply(&[0x81, 0, 0]).is_err());
        assert_eq!(reply(&[0x82, 0, 0, 1, 0]).unwrap().sync, 0);
        assert!(reply(&[0x83, 0, 0, 1, 0, 1, 1]).is_err());
        assert!(reply(&[0x82, 0, 0xcc, 0x80, 1, 0, 0x80]).is_err());
        assert!(reply(&[0x81, 0, 0x4c, 0x81, 0x57, 0xa1, 0xff]).is_err());
        assert!(reply(&[0x82, 0, 0, 1, 0, 0x80, 0xc0]).is_err());
    }

    #[test]
    fn incomplete_error_frames_preserve_header_code() {
        let error = reply(&[0x82, 0, 0xcd, 0x80, 32, 1, 0]).unwrap().into_error();
        assert_eq!(error.code, ErrorCode(32));
        let error = reply(&[
            0x82, 0, 0xcd, 0x80, 32, 1, 0, 0x82, 0x31, 0xa1, b'x', 0x52, 0x81, 0, 0x91, 0x80,
        ])
        .unwrap()
        .into_error();
        assert_eq!(error.code, ErrorCode(32));
        assert_eq!(error.message, "x");
    }

    #[test]
    fn single_raw_row_checks_cardinality_and_exact_tuple_boundaries() {
        let decode = |data: &[u8]| {
            let mut packet = vec![0x82, 0, 0, 1, 1, 0x81, 0x30];
            packet.extend_from_slice(data);
            Response::parse(&Bytes::from(packet))?.into_raw_one()
        };
        assert_eq!(decode(&[0x90]).unwrap(), None);
        assert_eq!(
            decode(&[0x91, 0xdc, 0, 1, 0xa1, 0xff]).unwrap().unwrap().as_ref(),
            &[0xdc, 0, 1, 0xa1, 0xff]
        );
        for bad in [
            &[0x90, 0][..],
            &[0x91, 1],
            &[0x91, 0x91],
            &[0x91, 0x90, 0],
            &[0x92, 0x90, 0x90],
            &[0xdd, 255, 255, 255, 255],
        ] {
            assert!(matches!(decode(bad), Err(Error::Protocol(_))), "{bad:?}");
        }
    }

    #[test]
    fn final_data_is_consumed_exactly() {
        for bytes in [
            &[0x82, 0, 0, 1, 1, 0x81, 0x30, 0x91, 0x91],
            &[0x82, 0, 0, 1, 1, 0x81, 0x30, 0x90, 0xc0],
        ] {
            let response = reply(bytes).unwrap();
            assert!(response.data::<Vec<Vec<u64>>>().is_err());
            assert!(response.into_raw_rows().is_err());
        }
        let rows =
            reply(&[0x82, 0, 0, 1, 1, 0x81, 0x30, 0x92, 0xdc, 0, 1, 0xcc, 1, 0x91, 0xd4, 2, 3])
                .unwrap()
                .into_raw_rows()
                .unwrap();
        assert_eq!(rows[0].as_ref(), &[0xdc, 0, 1, 0xcc, 1]);
        assert_eq!(rows[1].as_ref(), &[0x91, 0xd4, 2, 3]);
    }

    /// A frame whose body is raw bytes rather than a `Value`.
    fn packet_bytes(header: &Value, body: &[u8]) -> Bytes {
        let mut buf = Vec::new();
        rmpv::encode::write_value(&mut buf, header).unwrap();
        buf.extend_from_slice(body);
        let mut frame = Vec::with_capacity(buf.len() + 5);
        frame.push(0xce);
        frame.extend_from_slice(&u32::try_from(buf.len()).unwrap().to_be_bytes());
        frame.extend_from_slice(&buf);
        Bytes::from(frame)
    }
}
