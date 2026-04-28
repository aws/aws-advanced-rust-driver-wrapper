use crate::HostSpec;

pub trait ConnectionProvider {
    fn accepts_url(url: String, host_spec: HostSpec) {

    }
}