use std::{collections::HashMap, fs::File, io::Read, path::Path};

use crate::common::{ByteReader, Error};

#[derive(Debug, Clone)]
pub(crate) struct CMTopicRecord {
    pub(crate) name: String,
    pub(crate) uuid: [u8; 16],
}

#[derive(Debug, Clone)]
pub(crate) struct CMPartitionRecord {
    pub(crate) id: i32,
    pub(crate) topic_uuid: [u8; 16],
    pub(crate) leader_id: i32,
    pub(crate) leader_epoch: i32,
    pub(crate) replica_nodes: Vec<i32>,
    pub(crate) in_sync_replica_nodes: Vec<i32>,
}

#[derive(Debug)]
pub(crate) enum CMRecordValueContent {
    FeatureLevelRecord { _name: String, _feature_level: i16 },
    TopicRecord(CMTopicRecord),
    PartitionRecord(CMPartitionRecord),
}

#[derive(Debug)]
pub(crate) struct CMRecordValue {
    _frame_version: u8,
    _kind: u8,
    _version: u8,
    pub(crate) content: CMRecordValueContent,
}

#[derive(Debug)]
pub(crate) struct CMRecord {
    _timestamp: u64,
    _key: Option<Vec<u8>>,
    pub(crate) value: CMRecordValue,
}

#[derive(Debug)]
pub(crate) struct CMRecordBatch {
    _partition_leader_epoch: u32,
    _magic_byte: u8,
    _crc: i32,
    _attributes: u16,
    _producer_id: i64,
    _producer_epoch: i16,
    pub(crate) records: Vec<CMRecord>,
}

#[derive(Debug)]
pub(crate) struct TopicInfo {
    pub(crate) topic_record: CMTopicRecord,
    pub(crate) partition_records: Vec<CMPartitionRecord>,
}

#[derive(Debug)]
pub(crate) struct ClusterMetadata {
    pub(crate) batches: Vec<CMRecordBatch>,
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

    pub(crate) fn topic_info(&self) -> HashMap<[u8; 16], TopicInfo> {
        let mut out = HashMap::new();

        for batch in &self.batches {
            for record in &batch.records {
                match &record.value.content {
                    CMRecordValueContent::FeatureLevelRecord { .. } => { /* noop */ }
                    CMRecordValueContent::TopicRecord(topic_record) => {
                        out.insert(
                            topic_record.uuid.clone(),
                            TopicInfo {
                                topic_record: topic_record.clone(),
                                partition_records: vec![],
                            },
                        );
                    }
                    CMRecordValueContent::PartitionRecord(partition_rec) => {
                        out.get_mut(&partition_rec.topic_uuid)
                            .unwrap()
                            .partition_records
                            .push(partition_rec.clone());
                    }
                }
            }
        }

        out
    }

    pub(crate) fn topic_info_by_topic_names(&self) -> HashMap<String, TopicInfo> {
        let mut out = HashMap::new();
        let mut topic_lookup: HashMap<&[u8; 16], &String> = HashMap::new();

        for batch in &self.batches {
            for record in &batch.records {
                match &record.value.content {
                    CMRecordValueContent::FeatureLevelRecord { .. } => { /* noop */ }
                    CMRecordValueContent::TopicRecord(topic_record) => {
                        topic_lookup.insert(&topic_record.uuid, &topic_record.name);

                        out.insert(
                            topic_record.name.clone(),
                            TopicInfo {
                                topic_record: topic_record.clone(),
                                partition_records: vec![],
                            },
                        );
                    }
                    CMRecordValueContent::PartitionRecord(partition_rec) => {
                        out.get_mut(*topic_lookup.get(&partition_rec.topic_uuid).unwrap())
                            .unwrap()
                            .partition_records
                            .push(partition_rec.clone());
                    }
                }
            }
        }

        out
    }

    fn read_batch(reader: &mut ByteReader<'_>) -> Result<CMRecordBatch, Error> {
        let _base_offset = reader.pop_u64();
        let _base_length = reader.pop_u32();
        let _partition_leader_epoch = reader.pop_u32();
        let _magic_byte = reader.pop_u8();
        let _crc = reader.pop_i32();
        let _attributes = reader.pop_u16();
        let _last_offset_delta = reader.pop_u32();
        let base_timestamp = reader.pop_u64();
        let _max_timestamp = reader.pop_u64();
        let _producer_id = reader.pop_i64();
        let _producer_epoch = reader.pop_i16();
        let _base_seq = reader.pop_i32();
        let records_len = reader.pop_u32();

        let mut records = vec![];
        for _ in 0..records_len {
            records.push(Self::read_record(reader, base_timestamp)?);
        }

        Ok(CMRecordBatch {
            _partition_leader_epoch,
            _magic_byte,
            _crc,
            _attributes,
            _producer_id,
            _producer_epoch,
            records,
        })
    }

    fn read_record(reader: &mut ByteReader<'_>, base_timestamp: u64) -> Result<CMRecord, Error> {
        let _len = reader.pop_varint();
        let _attributes = reader.pop_u8();
        let timestamp_delta = reader.pop_varint();
        let _offset_delta = reader.pop_varint();
        let key_len = reader.pop_varint();

        let _key = if key_len >= 0 {
            Some(reader.pop(key_len as usize).to_vec())
        } else {
            None
        };

        let _value_length = reader.pop_varint();
        let value = Self::read_record_value(reader)?;

        let _timestamp = base_timestamp + timestamp_delta as u64;

        assert_eq!(0, reader.pop_u8()); // headers array count

        Ok(CMRecord {
            _timestamp,
            _key,
            value,
        })
    }

    fn read_record_value(reader: &mut ByteReader<'_>) -> Result<CMRecordValue, Error> {
        let _frame_version = reader.pop_u8();
        let _kind = reader.pop_u8();
        let _version = reader.pop_u8();

        let content = match _kind {
            2 => {
                // Topic record.
                let name = reader.pop_compact_str();
                let uuid: [u8; 16] = reader.pop(16)[..].try_into().unwrap();

                CMRecordValueContent::TopicRecord(CMTopicRecord { name, uuid })
            }
            3 => {
                // Partition record.
                let id = reader.pop_i32();
                let topic_uuid = reader.pop(16)[..].try_into().unwrap();

                let replica_array_len_plus1 = reader.pop_unsigned_varint();
                let mut replica_nodes = vec![];
                for _ in 0..replica_array_len_plus1 - 1 {
                    replica_nodes.push(reader.pop_i32());
                }

                let in_sync_replica_array_len_plus1 = reader.pop_unsigned_varint();
                let mut in_sync_replica_nodes = vec![];
                for _ in 0..in_sync_replica_array_len_plus1 - 1 {
                    in_sync_replica_nodes.push(reader.pop_i32());
                }

                let removing_replicas_array_len_plus1 = reader.pop_unsigned_varint();
                assert!(removing_replicas_array_len_plus1 <= 1);

                let adding_replicas_array_len_plus1 = reader.pop_unsigned_varint();
                assert!(adding_replicas_array_len_plus1 <= 1);

                let leader_id = reader.pop_i32();
                let leader_epoch = reader.pop_i32();
                let _partition_epoch = reader.pop_u32();

                let dir_array_len_plus1 = reader.pop_unsigned_varint();
                for _ in 0..dir_array_len_plus1 - 1 {
                    let _dir_uuid = reader.pop(16);
                }

                CMRecordValueContent::PartitionRecord(CMPartitionRecord {
                    id,
                    topic_uuid,
                    replica_nodes,
                    in_sync_replica_nodes,
                    leader_id,
                    leader_epoch,
                })
            }
            12 => {
                // Feature level record.
                let _name = reader.pop_compact_str();
                let _feature_level = reader.pop_i16();

                CMRecordValueContent::FeatureLevelRecord {
                    _feature_level,
                    _name,
                }
            }
            other => panic!("Invalid cluster metadata value type: {}", other),
        };

        assert_eq!(0, reader.pop_u8()); // _tagged_fields

        Ok(CMRecordValue {
            _frame_version,
            _kind,
            _version,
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
        dbg!(&cm);
        dbg!(&cm.topic_info());
    }

    #[test]
    fn test_reading_simple_file_2() {
        let cm = ClusterMetadata::new_from_file("./misc/cluster_metadata_2.bin").unwrap();
        dbg!(&cm);
        dbg!(&cm.topic_info());
    }
}
