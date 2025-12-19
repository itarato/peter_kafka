pub(crate) type Error = Box<dyn std::error::Error + Send + Sync>;

pub(crate) const API_KEY_API_VERSIONS: i16 = 18;
pub(crate) const API_KEY_DESCRIBE_TOPIC_PARTITIONS: i16 = 75;

pub(crate) const ERR_CODE_UNSUPPORTED_VERSION: i16 = 35;

pub(crate) fn encode_unsigned_varint(mut v: u64) -> Vec<u8> {
    let mut bytes = vec![];
    loop {
        let byte = (v & 0b0111_1111) as u8;
        v >>= 7;

        let sign = if v == 0 { 0 } else { 0b1000_0000 };
        bytes.push(sign | byte);

        if v == 0 {
            break;
        }
    }

    bytes
}

#[cfg(test)]
mod test {
    use crate::common::encode_unsigned_varint;

    #[test]
    fn test_encode_unsigned_varint() {
        assert_eq!(encode_unsigned_varint(0b0000_1010), vec![0b0000_1010]);
        assert_eq!(
            encode_unsigned_varint(0b1000_1010),
            vec![0b1000_1010, 0b0000_0001]
        );
    }
}
