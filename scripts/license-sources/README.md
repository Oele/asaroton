# Crates that omit their licence files

The Docker build reads Cargo's compiler-artifact records and copies attribution
from the actual package sources into `/usr/share/doc/asaroton`. The
`dependencies.json` index includes compiled build dependencies as well as runtime
crates. The image also includes the notices for the Rust standard library under
`rust-std/` and the complete published source archives for `as_variant` (MPL-2.0)
and `ring` (several of its ISC credits appear in individual source headers).

Some crates.io archives omit the licence text from the repository root.
[revisions.json](revisions.json) maps their `.cargo_vcs_info.json` commit to a
directory here. The files are verbatim copies from that commit in the corresponding
upstream repository:

| Directory | Upstream repository |
| --- | --- |
| `asn1-rs` | [rusticata/asn1-rs](https://github.com/rusticata/asn1-rs) |
| `pbjson` | [influxdata/pbjson](https://github.com/influxdata/pbjson) |
| `rtc` | [webrtc-rs/rtc](https://github.com/webrtc-rs/rtc) |
| `ruma` | [ruma/ruma](https://github.com/ruma/ruma) |
| `rust-alloc-no-stdlib` | [dropbox/rust-alloc-no-stdlib](https://github.com/dropbox/rust-alloc-no-stdlib) |
| `yasna.rs` | [qnighy/yasna.rs](https://github.com/qnighy/yasna.rs) |

Two crates declare `Apache-2.0 OR MIT` in their published manifests and had no
standalone licence file or notice at the recorded revisions:
[async-http-codec](https://github.com/FlorianUekermann/async-http-codec/tree/dcd3d7d3164f1f9a39329791d7304eacd0cfaaa7)
and [async-web-client](https://github.com/FlorianUekermann/async-web-client/tree/6ffbbf72030c2d3304f2b343b75e7d66a6a8af0b).
For these specific revisions the image uses the offered Apache-2.0 option and
includes the standard Apache licence text.

When updating a dependency whose new package still omits the licence, check its
upstream licence and notices at the new commit before updating the map. A new
unrecognised revision with no package licence text stops the build.
