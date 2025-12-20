pub(crate) type Error = Box<dyn std::error::Error + Send + Sync>;

pub(crate) const API_KEY_API_VERSIONS: i16 = 18;
pub(crate) const API_KEY_DESCRIBE_TOPIC_PARTITIONS: i16 = 75;

pub(crate) const ERR_CODE_UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
pub(crate) const ERR_CODE_UNSUPPORTED_VERSION: i16 = 35;

pub(crate) enum Primitive {
    Int16(i16),
    Int32(i32),
    Uuid([u8; 16]),
    UVarint(u64),
    Array(Vec<Primitive>),
    Sequence(Vec<Primitive>),
    NullArray,
    Null,
    CompactNullableString(String),
    Boolean(bool),
}

impl Primitive {
    pub(crate) fn to_be_bytes(&self) -> Vec<u8> {
        match self {
            Self::Int16(n) => n.to_be_bytes().to_vec(),
            Self::Int32(n) => n.to_be_bytes().to_vec(),
            Self::Uuid(v) => v.to_vec(),
            Self::UVarint(v) => {
                let mut v = *v;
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
            Self::Array(l) => {
                let mut bytes = Self::UVarint(l.len() as u64 + 1).to_be_bytes();
                for elem in l {
                    bytes.append(&mut elem.to_be_bytes());
                }
                bytes
            }
            Self::Sequence(l) => {
                let mut bytes = vec![];
                for elem in l {
                    bytes.append(&mut elem.to_be_bytes());
                }
                bytes
            }
            Self::NullArray => vec![0],
            Self::Null => vec![0xff],
            Self::CompactNullableString(s) => {
                let mut bytes = Self::UVarint(s.len() as u64 + 1).to_be_bytes();
                bytes.extend_from_slice(s.as_bytes());
                bytes
            }
            Self::Boolean(v) => {
                if *v {
                    vec![1]
                } else {
                    vec![0]
                }
            }
        }
    }
}

#[cfg(test)]
mod test {
    use crate::common::Primitive;

    #[test]
    fn test_unsigned_varint_to_be_bytes() {
        assert_eq!(
            Primitive::UVarint(0b0000_1010).to_be_bytes(),
            vec![0b0000_1010]
        );
        assert_eq!(
            Primitive::UVarint(0b1000_1010).to_be_bytes(),
            vec![0b1000_1010, 0b0000_0001]
        );
    }
}
