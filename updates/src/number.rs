//! Numbers of the wire with names. A newer device may send one that this version does not know, so each is a number and not an enum.

macro_rules! numbers {
    ($(#[$m:meta])* $name:ident { $($(#[$d:meta])* $c:ident = $v:literal $t:literal,)* }) => {
        $(#[$m])*
        #[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
        pub struct $name(pub u8);

        impl $name {
            $($(#[$d])* pub const $c: Self = Self($v);)*
        }

        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                match self.0 {
                    $($v => f.write_str($t),)*
                    n => write!(f, "{n}"),
                }
            }
        }

        impl $name {
            pub(crate) fn of(n: i32) -> Self {
                Self(u8::try_from(n).unwrap_or(u8::MAX))
            }
        }
    };
}
pub(crate) use numbers;
