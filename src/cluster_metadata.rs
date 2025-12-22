use std::{fs::File, io::Read, path::Path};

use crate::common::{ByteReader, Error};

pub(crate) struct CMRecordValue {
    frame_version: u8,
    kind: u8,
    version: u8,
    name: String,
    feature_level: i16,
}

pub(crate) struct CMRecord {
    timestamp: u64,
    offset: i32,
    key: Option<Vec<u8>>,
    value: CMRecordValue,
}

pub(crate) struct CMRecordBatch {
    partition_leader_epoch: u32,
    magic_byte: u8,
    crc: u32,
    attributes: u16,
    producer_id: i64,
    producer_epoch: i16,
    records: Vec<CMRecord>,
}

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
        let crc = reader.pop_u32();
        let attributes = reader.pop_u16();
        let _last_offset_delta = reader.pop_u32();
        let _base_timestamp = reader.pop_u64();
        let _max_timestamp = reader.pop_u64();
        let producer_id = reader.pop_i64();
        let producer_epoch = reader.pop_i16();
        let _base_seq = reader.pop_i32();
        let records_len = reader.pop_u32();

        let mut records = vec![];
        for _ in 0..records_len {
            records.push(Self::read_record(reader)?);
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

    fn read_record(reader: &mut ByteReader<'_>) -> Result<CMRecord, Error> {
        unimplemented!()
    }
}
