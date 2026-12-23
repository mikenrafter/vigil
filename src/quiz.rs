/// Resolve the fork deadline; the runner must use this value for its group timeout.
pub fn timeout_seconds(value: Option<&str>) -> u64 {
    unimplemented!("quiz timeout resolver: 900 s default and test override")
}
