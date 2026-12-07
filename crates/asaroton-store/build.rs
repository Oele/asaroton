fn main() {
    // On stable Rust, sqlx::migrate! tracks each SQL file it embeds but cannot
    // notice a new migration until Cargo recompiles the crate.
    println!("cargo:rerun-if-changed=migrations");
    if std::env::var_os("CARGO_FEATURE_SQLITE").is_some() {
        println!("cargo:rerun-if-changed=migrations-sqlite");
    }
    if std::env::var_os("CARGO_FEATURE_MYSQL").is_some() {
        println!("cargo:rerun-if-changed=migrations-mysql");
    }
}
