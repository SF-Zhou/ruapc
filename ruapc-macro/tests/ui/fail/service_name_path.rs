//! Service names must survive URL path handling unchanged.

#[ruapc::service]
trait Écho {}

#[ruapc::service(name = ".")]
trait Current {}

#[ruapc::service(name = "..")]
trait Parent {}

#[ruapc::service(name = "A%20B")]
trait Escaped {}

fn main() {}
