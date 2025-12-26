pub(crate) type Error = Box<dyn std::error::Error + Send + Sync>;

pub(crate) const API_KEY_PRODUCE: i16 = 0;
pub(crate) const API_KEY_FETCH: i16 = 1;
pub(crate) const API_KEY_API_VERSIONS: i16 = 18;
pub(crate) const API_KEY_DESCRIBE_TOPIC_PARTITIONS: i16 = 75;

pub(crate) const ERR_CODE_UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
pub(crate) const ERR_CODE_UNSUPPORTED_VERSION: i16 = 35;
pub(crate) const ERR_CODE_UNKNOWN_TOPIC_ID: i16 = 100;

pub(crate) enum Primitive {
    Int16(i16),
    Int32(i32),
    Int64(i64),
    // I8(i8),
    Uuid([u8; 16]),
    UVarint(u64),
    Array(Vec<Primitive>),
    Sequence(Vec<Primitive>),
    NullArray,
    Null,
    CompactNullableString(Option<String>),
    CompactString(String),
    Boolean(bool),
    RawBytes(Vec<u8>),
}

impl Primitive {
    pub(crate) fn to_be_bytes(&self) -> Vec<u8> {
        match self {
            Self::Int16(n) => n.to_be_bytes().to_vec(),
            Self::Int32(n) => n.to_be_bytes().to_vec(),
            Self::Int64(n) => n.to_be_bytes().to_vec(),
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
            Self::CompactNullableString(s) => match s {
                Some(s) => {
                    let mut bytes = Self::UVarint(s.len() as u64 + 1).to_be_bytes();
                    bytes.extend_from_slice(s.as_bytes());
                    bytes
                }
                None => {
                    vec![0]
                }
            },
            Self::CompactString(s) => {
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
            // Self::I8(v) => vec![*v as u8],
            Self::RawBytes(bytes) => bytes.clone(),
        }
    }
}

pub(crate) struct ByteReader<'a> {
    pub(crate) bytes: &'a [u8],
}

impl<'a> ByteReader<'a> {
    pub(crate) fn new(bytes: &'a [u8]) -> Self {
        Self { bytes }
    }

    pub(crate) fn pop(&mut self, len: usize) -> &[u8] {
        let out = &self.bytes[..len];

        self.bytes = &self.bytes[len..];

        out
    }

    pub(crate) fn pop_uuid(&mut self) -> &[u8] {
        self.pop(16)
    }

    pub(crate) fn is_eof(&self) -> bool {
        self.bytes.len() == 0
    }

    pub(crate) fn pop_i16(&mut self) -> i16 {
        i16::from_be_bytes(self.pop(2).try_into().unwrap())
    }

    pub(crate) fn pop_u16(&mut self) -> u16 {
        u16::from_be_bytes(self.pop(2).try_into().unwrap())
    }

    pub(crate) fn pop_i32(&mut self) -> i32 {
        i32::from_be_bytes(self.pop(4).try_into().unwrap())
    }

    pub(crate) fn pop_u32(&mut self) -> u32 {
        u32::from_be_bytes(self.pop(4).try_into().unwrap())
    }

    pub(crate) fn pop_i64(&mut self) -> i64 {
        i64::from_be_bytes(self.pop(8).try_into().unwrap())
    }

    pub(crate) fn pop_u64(&mut self) -> u64 {
        u64::from_be_bytes(self.pop(8).try_into().unwrap())
    }

    pub(crate) fn pop_i8(&mut self) -> i8 {
        self.pop(1)[0] as i8
    }

    pub(crate) fn pop_u8(&mut self) -> u8 {
        self.pop(1)[0]
    }

    pub(crate) fn pop_unsigned_varint(&mut self) -> u64 {
        let mut n = 0u64;
        let mut i = 0;

        loop {
            if i >= 5 {
                panic!("unsigned varint over 5 bytes");
            }

            let byte = self.pop_u8();

            n += ((byte & 0b0111_1111) as u64) << (i * 7);

            if byte & 0b1000_0000 == 0 {
                break;
            }

            i += 1;
        }

        n
    }

    pub(crate) fn pop_varint(&mut self) -> i64 {
        let unsigned_number = self.pop_unsigned_varint();
        (unsigned_number >> 1) as i64 ^ -(unsigned_number as i64 & 1)
    }

    pub(crate) fn pop_str_n(&mut self, len: usize) -> String {
        String::from_utf8(self.pop(len).to_vec()).expect("Convert bytes to string")
    }

    pub(crate) fn pop_compact_str(&mut self) -> String {
        let len_plus1 = self.pop_unsigned_varint();
        String::from_utf8(self.pop(len_plus1 as usize - 1).to_vec())
            .expect("Convert bytes to string")
    }

    pub(crate) fn pop_compact_nullable_str(&mut self) -> Option<String> {
        let len_plus1 = self.pop_unsigned_varint();
        if len_plus1 <= 1 {
            None
        } else {
            Some(
                String::from_utf8(self.pop(len_plus1 as usize - 1).to_vec())
                    .expect("Convert bytes to string"),
            )
        }
    }

    pub(crate) fn pop_nullable_str(&mut self) -> Option<String> {
        let len = self.pop_i16();
        if len != -1 {
            Some(self.pop_str_n(len as usize))
        } else {
            None
        }
    }
}

#[cfg(test)]
mod test {
    use crate::common::{ByteReader, Primitive};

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

    #[test]
    fn test_read_signed_varint() {
        assert_eq!(2, ByteReader::new(&[0x04]).pop_varint());
        assert_eq!(24, ByteReader::new(&[0x30]).pop_varint());
    }

    #[test]
    fn test_read_unsigned_varint() {
        let bytes = vec![0b1000_1010, 0b0000_0001];
        assert_eq!(
            0b1000_1010,
            ByteReader::new(&bytes[..]).pop_unsigned_varint()
        );
    }
}
