//! Why a device refused, failed or went back.

use crate::number::numbers;

numbers! {
/// Why a device refused an offer, failed an attempt or went back to the old image. 1 to 19 are
/// refusals, 20 to 26 failures, 30 to 35 rollbacks.
Reason {
    /// Nothing was refused and nothing failed.
    NONE = 0 "none",
    /// The application on the device says not now.
    BUSY = 1 "busy",
    /// The battery is too low.
    BATTERY_LOW = 2 "battery low",
    /// Another attempt has not ended.
    ATTEMPT_ACTIVE = 3 "attempt active",
    /// The running image is still on trial.
    TRIAL_PENDING = 4 "trial pending",
    /// Too many attempts failed since the device started.
    TOO_MANY_FAILURES = 5 "too many failures",
    /// The manifest is malformed.
    BAD_MANIFEST = 6 "bad manifest",
    /// The signature does not verify.
    BAD_SIGNATURE = 7 "bad signature",
    /// The device has no key of that id.
    UNKNOWN_KEY = 8 "unknown key",
    /// The release is for another product.
    WRONG_PRODUCT = 9 "wrong product",
    /// The release is not for this hardware revision.
    WRONG_HARDWARE = 10 "wrong hardware",
    /// The release is for other devices.
    WRONG_AUDIENCE = 11 "wrong audience",
    /// The image index is not 0.
    UNSUPPORTED_TARGET = 12 "unsupported target",
    /// The image does not fit the slot.
    TOO_LARGE = 13 "too large",
    /// The version is older than the one that runs.
    DOWNGRADE = 14 "downgrade",
    /// The security version is below the one of the device.
    SECURITY_VERSION_LOW = 15 "security version low",
    /// The device must run a newer version first.
    MIN_VERSION = 16 "min version",
    /// The device lacks the signature algorithm.
    UNSUPPORTED_ALGORITHM = 17 "unsupported alg",
    /// The device cannot start an image on trial.
    UNSUPPORTED_PLATFORM = 18 "unsupported platform",
    /// The device runs this image already.
    SAME_IMAGE = 19 "same image",
    /// The updater cancelled the attempt.
    CANCELLED = 20 "cancelled",
    /// The stored image differs from the manifest.
    DIGEST_MISMATCH = 21 "digest mismatch",
    /// The signature failed when it was checked again.
    SIGNATURE_RECHECK = 22 "signature recheck",
    /// The flash of the slot failed.
    SLOT_ERROR = 23 "slot error",
    /// The platform refused the image.
    PLATFORM_REJECTED = 24 "platform rejected",
    /// The device could not keep its record.
    STORE_ERROR = 25 "store error",
    /// The slot could not be marked for the next start.
    BOOT_ERROR = 26 "boot error",
    /// The device restarted before the confirm.
    TRIAL_RESET = 30 "trial reset",
    /// The health check of the application failed.
    HEALTH_FAILED = 31 "health failed",
    /// Nobody confirmed in time.
    CONFIRM_TIMEOUT = 32 "confirm timeout",
    /// The updater asked for the old image.
    HOST_ROLLBACK = 33 "host rollback",
    /// The new image never started.
    NOT_SWITCHED = 34 "not switched",
    /// The image that started is another version.
    VERSION_MISMATCH = 35 "version mismatch",
}
}

impl Reason {
    /// Whether a refusal is about the moment and not about the release.
    pub(crate) fn not_now(self) -> bool {
        self == Self::BUSY || self == Self::BATTERY_LOW
    }
}
