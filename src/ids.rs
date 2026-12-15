use std::fmt;
use std::str::FromStr;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TdlibMessageId(pub i64);

impl TdlibMessageId {
    pub fn server_id(self) -> Option<MtpMessageId> {
        (self.0 > 0 && self.0 % (1 << 20) == 0 && self.0 >> 20 <= i32::MAX as i64)
            .then(|| self.into())
    }
}

impl fmt::Display for TdlibMessageId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.server_id() {
            Some(id) if id.0 % (1 << 20) == 0 => write!(f, "mtp:{id}"),
            Some(id) => id.fmt(f),
            None => write!(f, "tdlib:{}", self.0),
        }
    }
}

/// Accept the compact IDs in human output and raw IDs in JSON consistently.
/// Explicit prefixes disambiguate compact IDs divisible by 2^20 and local IDs.
impl FromStr for TdlibMessageId {
    type Err = String;

    fn from_str(input: &str) -> Result<Self, Self::Err> {
        let (default_kind, input) = match input.strip_prefix('#') {
            Some(compact) => ("mtp", compact),
            None => ("auto", input),
        };
        let (kind, number) = input.split_once(':').unwrap_or((default_kind, input));
        let id: i64 = number
            .parse()
            .map_err(|_| "expected a message ID, mtp:<id>, or tdlib:<id>".to_string())?;
        if id <= 0 {
            return Err("message ID must be positive".to_string());
        }
        match kind {
            "tdlib" => Ok(Self(id)),
            "auto" if id > i32::MAX as i64 || id % (1 << 20) == 0 => Ok(Self(id)),
            "auto" | "mtp" if id <= i32::MAX as i64 => Ok(Self(id << 20)),
            "mtp" => Err("MTP message ID exceeds the signed 32-bit range".to_string()),
            _ => Err("expected a message ID, mtp:<id>, or tdlib:<id>".to_string()),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TdlibDialogId(pub i64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MtpMessageId(pub i64);

impl fmt::Display for MtpMessageId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Keep the sign and channel prefix so printed chat IDs can be used as input.
impl TdlibDialogId {
    pub fn looks_like_id(input: &str) -> bool {
        input.starts_with(['#', '-', '+'])
            || input.starts_with("tdlib:")
            || (!input.is_empty() && input.bytes().all(|b| b.is_ascii_digit()))
    }
}

impl FromStr for TdlibDialogId {
    type Err = &'static str;

    fn from_str(input: &str) -> Result<Self, Self::Err> {
        let number = input
            .strip_prefix('#')
            .or_else(|| input.strip_prefix("tdlib:"))
            .unwrap_or(input);
        number
            .parse::<i64>()
            .ok()
            .filter(|&id| id != 0 && id.unsigned_abs() < 1 << 53)
            .map(Self)
            .ok_or("Expected a nonzero signed TDLib chat ID")
    }
}

impl From<TdlibMessageId> for MtpMessageId {
    fn from(id: TdlibMessageId) -> Self {
        MtpMessageId(id.0 >> 20)
    }
}

impl From<MtpMessageId> for TdlibMessageId {
    fn from(id: MtpMessageId) -> Self {
        TdlibMessageId(id.0 << 20)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_message_ids_without_guessing_at_the_call_site() {
        for input in ["3482", "mtp:3482", "3651141632", "tdlib:3651141632"] {
            assert_eq!(input.parse::<TdlibMessageId>().unwrap().0, 3651141632);
        }
        assert_eq!("1048576".parse::<TdlibMessageId>().unwrap().0, 1048576);
        assert_eq!("mtp:1048576".parse::<TdlibMessageId>().unwrap().0, 1 << 40);
        assert_eq!("tdlib:123".parse::<TdlibMessageId>().unwrap().0, 123);
        assert!(TdlibMessageId(123).server_id().is_none());
        assert_eq!(TdlibMessageId(42 << 20).server_id(), Some(MtpMessageId(42)));
        assert_eq!(
            "3651141633".parse::<TdlibMessageId>().unwrap().0,
            3651141633
        );
        for input in ["0", "-1", "mtp:2147483648", "raw:42", "9223372036854775808"] {
            assert!(input.parse::<TdlibMessageId>().is_err(), "{input}");
        }
    }

    #[test]
    fn message_id_conversion() {
        let tdlib = TdlibMessageId(123 << 20);
        let mtp: MtpMessageId = tdlib.into();
        assert_eq!(mtp.0, 123);
    }

    #[test]
    fn message_id_reverse_conversion() {
        let mtp = MtpMessageId(123);
        let tdlib: TdlibMessageId = mtp.into();
        assert_eq!(tdlib.0, 123 << 20);
    }

    #[test]
    fn message_id_roundtrip() {
        let original = MtpMessageId(456);
        let tdlib: TdlibMessageId = original.into();
        let back: MtpMessageId = tdlib.into();
        assert_eq!(back.0, original.0);
    }

    #[test]
    fn printed_chat_ids_keep_their_peer_type() {
        for id in [
            12345_i64,
            -12345,
            -1_000_000_012_345,
            -2_000_000_000_000 + 42,
        ] {
            for input in [id.to_string(), format!("#{id}"), format!("tdlib:{id}")] {
                assert!(TdlibDialogId::looks_like_id(&input));
                assert_eq!(input.parse::<TdlibDialogId>().unwrap().0, id);
            }
        }
        for invalid in ["", "0", "tdlib:0", "#", "tdlib:foo", "9223372036854775807"] {
            assert!(invalid.parse::<TdlibDialogId>().is_err());
        }
    }

    #[test]
    fn printed_message_ids_round_trip_even_when_ambiguous_or_local() {
        for raw in [42 << 20, 1 << 40, 123, 3651141633, 1 << 52] {
            let id = TdlibMessageId(raw);
            for text in [id.to_string(), format!("#{id}")] {
                assert_eq!(text.parse::<TdlibMessageId>(), Ok(id));
            }
        }
        assert_eq!(
            "#1048576".parse::<TdlibMessageId>(),
            Ok(TdlibMessageId(1 << 40))
        );
    }
}
