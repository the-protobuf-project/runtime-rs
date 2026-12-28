//! The MQTT 5 reason codes that the binding sends, tests or reports, and the conversion from the client library's names.

use rumqttc::v5::mqttbytes::v5::{ConnectReturnCode, PubAckReason, SubscribeReasonCode};

/// DISCONNECT: normal disconnection.
pub const NORMAL: u8 = 0x00;
/// DISCONNECT: protocol error, told for a Receive Maximum of 0.
pub const PROTOCOL_ERROR: u8 = 0x82;
/// DISCONNECT: session taken over, after which the binding does not reconnect.
pub const TAKEN_OVER: u8 = 0x8E;
/// Told when the Maximum Packet Size of the CONNACK leaves no room for a unit of 20 bytes.
pub const PACKET_TOO_LARGE: u8 = 0x95;
/// Told when the broker has no wildcard subscription and a host has no list of devices.
pub const NO_WILDCARD: u8 = 0xA2;
/// A PUBACK reason code from here on says the broker refused the unit.
pub const REFUSED_FROM: u8 = 0x80;

/// The reason code of a PUBACK.
pub(crate) fn puback(r: &PubAckReason) -> u8 {
    match r {
        PubAckReason::Success => 0x00,
        PubAckReason::NoMatchingSubscribers => 0x10,
        PubAckReason::UnspecifiedError => 0x80,
        PubAckReason::ImplementationSpecificError => 0x83,
        PubAckReason::NotAuthorized => 0x87,
        PubAckReason::TopicNameInvalid => 0x90,
        PubAckReason::PacketIdentifierInUse => 0x91,
        PubAckReason::QuotaExceeded => 0x97,
        PubAckReason::PayloadFormatInvalid => 0x99,
    }
}

/// The reason code of one subscription of a SUBACK (0x01 is a grant of QoS 1).
pub(crate) fn suback(r: &SubscribeReasonCode) -> u8 {
    match r {
        SubscribeReasonCode::Success(q) => *q as u8,
        SubscribeReasonCode::Failure | SubscribeReasonCode::Unspecified => 0x80,
        SubscribeReasonCode::ImplementationSpecific => 0x83,
        SubscribeReasonCode::NotAuthorized => 0x87,
        SubscribeReasonCode::TopicFilterInvalid => 0x8F,
        SubscribeReasonCode::PkidInUse => 0x91,
        SubscribeReasonCode::QuotaExceeded => 0x97,
        SubscribeReasonCode::SharedSubscriptionsNotSupported => 0x9E,
        SubscribeReasonCode::SubscriptionIdNotSupported => 0xA1,
        SubscribeReasonCode::WildcardSubscriptionsNotSupported => NO_WILDCARD,
    }
}

/// The reason code of a CONNACK that refused the connection, when it has one in the numbering of MQTT 5.
pub(crate) fn connack(c: ConnectReturnCode) -> Option<u8> {
    Some(match c {
        ConnectReturnCode::Success => 0x00,
        ConnectReturnCode::UnspecifiedError => 0x80,
        ConnectReturnCode::MalformedPacket => 0x81,
        ConnectReturnCode::ProtocolError => 0x82,
        ConnectReturnCode::ImplementationSpecificError => 0x83,
        ConnectReturnCode::UnsupportedProtocolVersion => 0x84,
        ConnectReturnCode::ClientIdentifierNotValid => 0x85,
        ConnectReturnCode::BadUserNamePassword => 0x86,
        ConnectReturnCode::NotAuthorized => 0x87,
        ConnectReturnCode::ServerUnavailable => 0x88,
        ConnectReturnCode::ServerBusy => 0x89,
        ConnectReturnCode::Banned => 0x8A,
        ConnectReturnCode::BadAuthenticationMethod => 0x8C,
        ConnectReturnCode::TopicNameInvalid => 0x90,
        ConnectReturnCode::PacketTooLarge => 0x95,
        ConnectReturnCode::QuotaExceeded => 0x97,
        _ => return None,
    })
}
