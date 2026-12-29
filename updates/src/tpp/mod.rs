//! The generated messages and the table of the service `tpp.updates.v1.Updates`. The test `generated`
//! compares them with a fresh run, and with `UPDATE=1` it writes them again.

/// The table of a link that carries this service alone.
pub mod link_table;

/// The packages below `tpp`.
pub mod updates {
    /// The package `tpp.updates.v1`.
    #[allow(missing_docs, clippy::all)]
    pub mod v1 {
        include!("messages.rs");
        /// The ids, the channels and the deadlines of the methods.
        pub mod updates_link;
    }
}
