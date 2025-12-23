use std::{
    fs::{File, read},
    io::Read,
    path::Path,
};

use crate::common::{ByteReader, Error};

#[derive(Debug)]
pub(crate) enum CMRecordValueContent {
    FeatureLevelRecord { name: String, feature_level: i16 },
    TopicRecord { name: String, uuid: [u8; 16] },
    PartitionRecord { id: i32, topic_uuid: [u8; 16] },
}

#[derive(Debug)]
pub(crate) struct CMRecordValue {
    frame_version: u8,
    kind: u8,
    version: u8,
    content: CMRecordValueContent,
}

#[derive(Debug)]
pub(crate) struct CMRecord {
    timestamp: u64,
    key: Option<Vec<u8>>,
    value: CMRecordValue,
}

#[derive(Debug)]
pub(crate) struct CMRecordBatch {
    partition_leader_epoch: u32,
    magic_byte: u8,
    crc: i32,
    attributes: u16,
    producer_id: i64,
    producer_epoch: i16,
    records: Vec<CMRecord>,
}

#[derive(Debug)]
pub(crate) struct ClusterMetadata {
    batches: Vec<CMRecordBatch>,
}

impl ClusterMetadata {
    pub(crate) fn new_from_file<P: AsRef<Path>>(path: P) -> Result<Self, Error> {
        let mut file = File::open(path)?;
        let mut buf = vec![];
        file.read_to_end(&mut buf)?;
        let mut reader = ByteReader::new(&buf[..]);

        let mut batches = vec![];
        while !reader.is_eof() {
            batches.push(Self::read_batch(&mut reader)?);
        }

        Ok(ClusterMetadata { batches })
    }

    fn read_batch(reader: &mut ByteReader<'_>) -> Result<CMRecordBatch, Error> {
        let _base_offset = reader.pop_u64();
        let _base_length = reader.pop_u32();
        let partition_leader_epoch = reader.pop_u32();
        let magic_byte = reader.pop_u8();
        let crc = reader.pop_i32();
        let attributes = reader.pop_u16();
        let _last_offset_delta = reader.pop_u32();
        let base_timestamp = reader.pop_u64();
        let _max_timestamp = reader.pop_u64();
        let producer_id = reader.pop_i64();
        let producer_epoch = reader.pop_i16();
        let _base_seq = reader.pop_i32();
        let records_len = reader.pop_u32();

        let mut records = vec![];
        for _ in 0..records_len {
            records.push(Self::read_record(reader, base_timestamp)?);
        }

        Ok(CMRecordBatch {
            partition_leader_epoch,
            magic_byte,
            crc,
            attributes,
            producer_id,
            producer_epoch,
            records,
        })
    }

    fn read_record(reader: &mut ByteReader<'_>, base_timestamp: u64) -> Result<CMRecord, Error> {
        let _len = reader.pop_varint();
        let _attributes = reader.pop_u8();
        let timestamp_delta = reader.pop_varint();
        let _offset_delta = reader.pop_varint();
        let key_len = reader.pop_varint();

        let key = if key_len >= 0 {
            Some(reader.pop(key_len as usize).to_vec())
        } else {
            None
        };

        let _value_length = reader.pop_varint();
        let value = Self::read_record_value(reader)?;

        let timestamp = base_timestamp + timestamp_delta as u64;

        assert_eq!(0, reader.pop_u8()); // headers array count

        Ok(CMRecord {
            timestamp,
            key,
            value,
        })
    }

    fn read_record_value(reader: &mut ByteReader<'_>) -> Result<CMRecordValue, Error> {
        let frame_version = reader.pop_u8();
        let kind = reader.pop_u8();
        let version = reader.pop_u8();

        let content = match kind {
            2 => {
                // Topic record.
                let name = reader.pop_compact_str();
                let uuid: [u8; 16] = reader.pop(16)[..].try_into().unwrap();

                CMRecordValueContent::TopicRecord { name, uuid }
            }
            3 => {
                // Partition record.
                let id = reader.pop_i32();
                let topic_uuid = reader.pop(16)[..].try_into().unwrap();

                let replica_array_len_plus1 = reader.pop_unsigned_varint();
                for _ in 0..replica_array_len_plus1 - 1 {
                    let _replica_array = reader.pop_u32();
                }

                let in_sync_replica_array_len_plus1 = reader.pop_unsigned_varint();
                for _ in 0..in_sync_replica_array_len_plus1 - 1 {
                    let _in_sync_replica_array = reader.pop_u32();
                }

                let removing_replicas_array_len_plus1 = reader.pop_unsigned_varint();
                assert!(removing_replicas_array_len_plus1 <= 1);

                let adding_replicas_array_len_plus1 = reader.pop_unsigned_varint();
                assert!(adding_replicas_array_len_plus1 <= 1);

                let _leader = reader.pop_u32();
                let _leader_epoch = reader.pop_u32();
                let _partition_epoch = reader.pop_u32();

                let dir_array_len_plus1 = reader.pop_unsigned_varint();
                for _ in 0..dir_array_len_plus1 - 1 {
                    let _dir_uuid = reader.pop(16);
                }

                CMRecordValueContent::PartitionRecord { id, topic_uuid }
            }
            12 => {
                // Feature level record.
                let name = reader.pop_compact_str();
                let feature_level = reader.pop_i16();

                CMRecordValueContent::FeatureLevelRecord {
                    feature_level,
                    name,
                }
            }
            other => return Err(format!("Invalid value type: {}", other).into()),
        };

        assert_eq!(0, reader.pop_u8()); // _tagged_fields

        Ok(CMRecordValue {
            frame_version,
            kind,
            version,
            content,
        })
    }
}

#[cfg(test)]
mod test {
    use crate::cluster_metadata::ClusterMetadata;

    #[test]
    fn test_reading_simple_file() {
        let cm = ClusterMetadata::new_from_file("./misc/cluster_metadata.bin").unwrap();
        dbg!(cm);
    }
}
