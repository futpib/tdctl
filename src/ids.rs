use std::fmt;
use std::str::FromStr;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TdlibMessageId(pub i64);

impl TdlibMessageId {
    pub fn server_id(self) -> Option<MtpMessageId> {
        (self.0 > 0 && self.0 % (1 << 20) == 0).then(|| self.into())
    }
}

impl fmt::Display for TdlibMessageId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "tdlib:{}", self.0)
    }
}

/// Accept the compact IDs in human output and raw IDs in JSON consistently.
/// Explicit prefixes disambiguate compact IDs divisible by 2^20 and local IDs.
impl FromStr for TdlibMessageId {
    type Err = String;

    fn from_str(input: &str) -> Result<Self, Self::Err> {
        let (kind, number) = input.split_once(':').unwrap_or(("auto", input));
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MtpUserId(pub i64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MtpBasicGroupId(pub i64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MtpChannelId(pub i64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MtpSecretChatId(pub i64);

pub enum MtpPeerId {
    User(MtpUserId),
    BasicGroup(MtpBasicGroupId),
    Channel(MtpChannelId),
    SecretChat(MtpSecretChatId),
}

impl fmt::Display for MtpMessageId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl fmt::Display for MtpUserId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl fmt::Display for MtpBasicGroupId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl fmt::Display for MtpChannelId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl fmt::Display for MtpSecretChatId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl fmt::Display for MtpPeerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            MtpPeerId::User(id) => write!(f, "{id}"),
            MtpPeerId::BasicGroup(id) => write!(f, "{id}"),
            MtpPeerId::Channel(id) => write!(f, "{id}"),
            MtpPeerId::SecretChat(id) => write!(f, "{id}"),
        }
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

const ZERO_CHANNEL_ID: i64 = -1_000_000_000_000;
const ZERO_SECRET_CHAT_ID: i64 = -2_000_000_000_000;

impl From<TdlibDialogId> for MtpPeerId {
    fn from(id: TdlibDialogId) -> Self {
        if id.0 > 0 {
            MtpPeerId::User(MtpUserId(id.0))
        } else if id.0 >= -999_999_999_999 {
            MtpPeerId::BasicGroup(MtpBasicGroupId(-id.0))
        } else {
            let secret_chat_id = id.0 - ZERO_SECRET_CHAT_ID;
            if secret_chat_id >= i32::MIN as i64
                && secret_chat_id <= i32::MAX as i64
                && secret_chat_id != 0
            {
                MtpPeerId::SecretChat(MtpSecretChatId(secret_chat_id))
            } else {
                MtpPeerId::Channel(MtpChannelId(ZERO_CHANNEL_ID - id.0))
            }
        }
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
    fn user_id_conversion() {
        let tdlib = TdlibDialogId(12345);
        let mtp: MtpPeerId = tdlib.into();
        assert!(matches!(mtp, MtpPeerId::User(MtpUserId(12345))));
    }

    #[test]
    fn basic_group_id_conversion() {
        let tdlib = TdlibDialogId(-12345);
        let mtp: MtpPeerId = tdlib.into();
        assert!(matches!(mtp, MtpPeerId::BasicGroup(MtpBasicGroupId(12345))));
    }

    #[test]
    fn channel_id_conversion() {
        let tdlib = TdlibDialogId(-1_000_000_012_345);
        let mtp: MtpPeerId = tdlib.into();
        assert!(matches!(mtp, MtpPeerId::Channel(MtpChannelId(12345))));
    }

    #[test]
    fn secret_chat_id_conversion() {
        let tdlib = TdlibDialogId(-2_000_000_000_000 + 42);
        let mtp: MtpPeerId = tdlib.into();
        assert!(matches!(mtp, MtpPeerId::SecretChat(MtpSecretChatId(42))));
    }

    #[test]
    fn display_formatting() {
        assert_eq!(format!("{}", MtpMessageId(42)), "42");
        assert_eq!(format!("{}", MtpPeerId::User(MtpUserId(123))), "123");
        assert_eq!(format!("{}", MtpPeerId::Channel(MtpChannelId(456))), "456");
    }
}
