//! Connection provider trait — stub for future implementation.

// TODO: Determine if ConnectionProvider is needed. Currently a stub with no callers.
//       Candidates for this trait: connection creation, host-based routing, pooling.

use crate::HostSpec;

pub trait ConnectionProvider {
    fn accepts_url(url: String, host_spec: HostSpec) {}
}