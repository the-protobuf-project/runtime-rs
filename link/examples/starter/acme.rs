//! The payload messages of the starter: the messages of acme/thermo/v1/thermo.proto as prost types.
//!
//! Hand-written, not made by prost-build: each struct has the fields of its message of
//! examples/starter/proto/acme/thermo/v1/thermo.proto in the link repository, with the same
//! numbers and types, in the places where prost-build puts them (the generated service code
//! names them as `crate::acme::thermo::v1::Name`, so the root of a program declares this file
//! as `mod acme`). `google.protobuf.Duration` is `prost_types::Duration`, as prost-build maps
//! it. The test `payload` decodes the descriptor set of the starter (thermo.binpb) and checks
//! every message and every field against these types.

/// The package acme.
pub mod thermo {
    /// The package acme.thermo.v1.
    pub mod v1 {
        use prost_types::Duration;

        /// One temperature reading.
        #[derive(Clone, PartialEq, prost::Message)]
        pub struct Reading {
            /// The temperature in hundredths of a degree Celsius, -5000 to 15000.
            #[prost(sint32, tag = "1")]
            pub centi_celsius: i32,
            /// The uptime of the device when the reading was taken.
            #[prost(message, optional, tag = "2")]
            pub uptime: Option<Duration>,
        }

        /// The message of the topic PublishReading.
        #[derive(Clone, PartialEq, prost::Message)]
        pub struct PublishReadingRequest {
            /// The reading.
            #[prost(message, optional, tag = "1")]
            pub reading: Option<Reading>,
        }

        /// The response type of PublishReading, which no one sends: the method is a topic.
        #[derive(Clone, PartialEq, prost::Message)]
        pub struct PublishReadingResponse {}

        /// The request of ConfigureReporting.
        #[derive(Clone, PartialEq, prost::Message)]
        pub struct ConfigureReportingRequest {
            /// How often the device is to publish a reading, 100 ms to 60 s.
            #[prost(message, optional, tag = "1")]
            pub interval: Option<Duration>,
        }

        /// The response of ConfigureReporting.
        #[derive(Clone, PartialEq, prost::Message)]
        pub struct ConfigureReportingResponse {
            /// The interval now in use, which is the one asked: the device never changes a value. A
            /// value outside the range of the request is refused with INVALID_ARGUMENT, and then
            /// there is no response.
            #[prost(message, optional, tag = "1")]
            pub interval: Option<Duration>,
        }

        /// The request of ReplayReadings.
        #[derive(Clone, PartialEq, prost::Message)]
        pub struct ReplayReadingsRequest {
            /// How many of the last readings to send, 1 to 60.
            #[prost(int32, tag = "1")]
            pub count: i32,
        }

        /// One item of the stream of ReplayReadings.
        #[derive(Clone, PartialEq, prost::Message)]
        pub struct ReplayReadingsResponse {
            /// The reading.
            #[prost(message, optional, tag = "1")]
            pub reading: Option<Reading>,
        }
    }
}
