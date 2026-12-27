//! The counters of one end of a stream (spec section 7.7).

/// The window a stream may grant, at most 15.
const MAX_WINDOW: u8 = 15;

/// The counters of the end of a stream that a call entry plays. All counters are
/// `u8` and wrap.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Stream {
    pub sent: u8,
    pub limit: u8,
    pub received: u8,
    pub consumed: u8,
    pub granted: u8,
    pub ended: bool,
    pub end_wait: bool,
    pub grant_wait: bool,
    /// The message of the stream that is queued or in flight.
    pub out: Option<usize>,
}

impl Stream {
    /// Gives the initial credit: the peer's window to send, our own granted.
    pub fn start(peer_window: usize, own_window: usize) -> Self {
        Self {
            limit: peer_window as u8,
            granted: own_window as u8,
            ..Self::default()
        }
    }

    pub fn has_credit(&self) -> bool {
        self.sent != self.limit
    }

    pub fn unconsumed(&self) -> usize {
        usize::from(self.received.wrapping_sub(self.consumed))
    }

    fn current(&self, window: usize) -> u8 {
        self.consumed.wrapping_add(window as u8)
    }

    /// Counts `n` items as taken and says whether a grant is pending.
    pub fn consume(&mut self, n: usize, window: usize) -> bool {
        self.consumed = self.consumed.wrapping_add(n as u8);
        let free = usize::from(self.current(window).wrapping_sub(self.granted));
        if free >= window.div_ceil(2) {
            self.grant_wait = true;
        }
        self.grant_wait
    }

    /// The limit that a grant taken now carries.
    pub fn build_grant(&mut self, window: usize) -> u8 {
        self.granted = self.current(window);
        self.grant_wait = false;
        self.granted
    }

    /// Takes a limit from the peer and says whether it raised ours.
    pub fn apply_grant(&mut self, v: u8) -> bool {
        let d = v.wrapping_sub(self.sent);
        let raised = d <= MAX_WINDOW && d > self.limit.wrapping_sub(self.sent);
        if d <= MAX_WINDOW {
            self.limit = v;
        }
        raised
    }
}
