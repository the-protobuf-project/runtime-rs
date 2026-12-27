//! The generated files of the role device.

/// The table unit: the ids, the digests and the settings of the link.
pub mod link_table;

/// The packages of the service.
pub mod acme {
    /// The package acme.thermo.
    pub mod thermo {
        /// The package acme.thermo.v1.
        pub mod v1 {
            /// The service object of acme.thermo.v1.Thermometer.
            pub mod thermometer_link;
        }
    }
}
