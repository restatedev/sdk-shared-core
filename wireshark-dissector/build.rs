fn main() {
    // A Lua module doesn't link liblua: its symbols are resolved when Wireshark loads it.
    // Linux allows undefined symbols in shared libraries, macOS needs to be told.
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("macos") {
        println!("cargo:rustc-cdylib-link-arg=-undefined");
        println!("cargo:rustc-cdylib-link-arg=dynamic_lookup");
    }
}
