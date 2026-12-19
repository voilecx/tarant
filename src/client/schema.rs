//! Exact lookups: TREE's EQ accepts prefixes, so a successful SELECT is not
//! enough. Bind the arity to the actual reply's generation and schema version.

use std::collections::HashMap;
use std::sync::Mutex;

use super::Dml;
use crate::SchemaToken;
use crate::codec::{Request, Response};
use crate::error::{Error, Result};
use crate::iproto::{Iter, key, request};
use crate::msgpack::{read_str, read_uint, value_len};
use crate::tuple::Key;

#[derive(Debug, Default)]
pub(crate) struct KeyCache(Mutex<Arity>);

#[derive(Debug, Default)]
struct Arity {
    token: SchemaToken,
    spaces: HashMap<String, u32>,
}

impl KeyCache {
    fn lookup(&self, token: SchemaToken, space: &str) -> Option<u32> {
        let cache = self.0.lock().expect("key cache poisoned");
        if cache.token != token {
            return None;
        }
        cache.spaces.get(space).copied()
    }

    fn remember(&self, token: SchemaToken, space: &str, count: u32) {
        let mut cache = self.0.lock().expect("key cache poisoned");
        if cache.token != token {
            cache.spaces.clear();
            cache.token = token;
        }
        cache.spaces.insert(space.to_owned(), count);
    }
}

impl Dml<'_> {
    pub(super) async fn get(self, key: impl Key) -> Result<Response> {
        self.handle.within_timeout(self.lookup(key)).await
    }

    async fn lookup(self, key: impl Key) -> Result<Response> {
        let (sync, req) = self.request(request::SELECT)?;
        let (req, parts) = req
            .uint(key::INDEX_ID, 0)
            .uint(key::ITERATOR, Iter::Eq.code())
            .uint(key::LIMIT, 1)
            .counted_array(key::KEY, &key)?;
        if parts == 0 {
            return Err(Error::InvalidInput("get requires a nonempty primary key"));
        }
        // Read by name first. This preserves the server's missing-space, access
        // and type errors and never rejects a valid key based on stale metadata.
        let generation = self
            .scope
            .and_then(|scope| scope.generation)
            .unwrap_or_else(|| self.handle.generation());
        let response = self.handle.request_in(sync, req.finish()?, Some(generation)).await?;
        let version = response
            .schema_version
            .filter(|v| *v != 0)
            .ok_or_else(|| Error::protocol("get reply missing schema version"))?;
        let token = SchemaToken { generation, version };
        let cache = self.handle.keys();
        let count = if let Some(count) = cache.lookup(token, self.name) {
            count
        } else {
            let count = self.primary_parts(token).await?;
            cache.remember(token, self.name, count);
            count
        };
        if count != parts {
            return Err(Error::InvalidInput("get requires the complete primary key"));
        }
        Ok(response)
    }

    async fn primary_parts(self, token: SchemaToken) -> Result<u32> {
        // These are the public, privilege-filtered views, not the system
        // spaces. Resolve exactly one name, then exactly its primary index.
        let space = self.metadata(token, "_vspace", 2, self.name).await?;
        let id = space_id(space.data_bytes(), self.name)?;
        let index = self.metadata(token, "_vindex", 0, (id, 0_u32)).await?;
        part_count(index.data_bytes(), id)
    }

    async fn metadata(
        self,
        token: SchemaToken,
        view: &str,
        index: u64,
        key: impl Key,
    ) -> Result<Response> {
        let sync = self.handle.next_sync();
        let packet = Request::new(request::SELECT, sync, self.scope.map(|s| s.id))
            .str(key::SPACE_NAME, view)
            .uint(key::INDEX_ID, index)
            .uint(key::ITERATOR, Iter::Eq.code())
            .uint(key::LIMIT, 1)
            .array(key::KEY, &key)?
            .finish()?;
        let response = self.handle.request_in(sync, packet, Some(token.generation)).await?;
        if response.schema_version != Some(token.version) {
            return Err(Error::protocol("schema changed during primary-key lookup"));
        }
        Ok(response)
    }
}

fn array_len(data: &mut &[u8]) -> Result<u32> {
    rmp::decode::read_array_len(data).map_err(|_| Error::protocol("expected metadata array"))
}

fn field<'a>(data: &mut &'a [u8]) -> Result<&'a [u8]> {
    let (value, rest) = data.split_at(value_len(data)?);
    *data = rest;
    Ok(value)
}

fn row(mut data: &[u8], min_fields: u32) -> Result<&[u8]> {
    if array_len(&mut data)? != 1
        || value_len(data)? != data.len()
        || array_len(&mut data)? < min_fields
    {
        return Err(Error::protocol("missing or malformed primary-key metadata"));
    }
    Ok(data)
}

fn space_id(data: &[u8], name: &str) -> Result<u64> {
    let mut fields = row(data, 3)?;
    let id = read_uint(field(&mut fields)?)?;
    field(&mut fields)?; // owner
    if read_str(field(&mut fields)?)? != name {
        return Err(Error::protocol("space name mismatch in _vspace"));
    }
    Ok(id)
}

fn part_count(data: &[u8], id: u64) -> Result<u32> {
    let mut fields = row(data, 6)?;
    if read_uint(field(&mut fields)?)? != id || read_uint(field(&mut fields)?)? != 0 {
        return Err(Error::protocol("primary index mismatch in _vindex"));
    }
    for _ in 0..3 {
        // name, type, options
        field(&mut fields)?;
    }
    let parts = array_len(&mut fields)?;
    if parts == 0 {
        return Err(Error::protocol("empty primary index in _vindex"));
    }
    Ok(parts)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_wrong_index_and_truncated_parts() {
        let mut index = vec![0x91, 0x96, 10, 0, 0xa0, 0xa0, 0x80, 0x92, 0x81, 1, 1, 0x81, 1, 2];
        assert_eq!(part_count(&index, 10).unwrap(), 2);
        assert!(part_count(&index, 11).is_err());
        index.pop();
        assert!(part_count(&index, 10).is_err());
    }

    #[test]
    fn same_name_cannot_reuse_arity_after_reconnect_or_ddl() {
        let cache = KeyCache::default();
        let token = SchemaToken { generation: 3, version: 17 };
        cache.remember(token, "events", 2);
        assert_eq!(cache.lookup(token, "events"), Some(2));
        assert_eq!(cache.lookup(SchemaToken { generation: 4, ..token }, "events"), None);
        assert_eq!(cache.lookup(SchemaToken { version: 18, ..token }, "events"), None);
    }
}
