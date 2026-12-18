//! Guard: this crate names engine metadata columns only through `MetaColumnNames`.

use dse_core::meta_columns::MetaColumn;
use std::path::Path;

#[test]
fn no_physical_metadata_name_in_sources() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut hits = Vec::new();
    for dir in ["src", "tests"] {
        for entry in std::fs::read_dir(root.join(dir)).unwrap() {
            let path = entry.unwrap().path();
            let text = std::fs::read_to_string(&path).unwrap().to_ascii_lowercase();
            for col in MetaColumn::ALL {
                let name = col.default_name();
                let mut from = 0;
                while let Some(pos) = text[from..].find(name) {
                    let at = from + pos;
                    let end = at + name.len();
                    let b = text.as_bytes();
                    let ident = |c: u8| c.is_ascii_alphanumeric() || c == b'_';
                    if (at == 0 || !ident(b[at - 1])) && (end >= b.len() || !ident(b[end])) {
                        hits.push(format!("{}: {name}", path.display()));
                    }
                    from = end;
                }
            }
        }
    }
    assert!(hits.is_empty(), "hard-coded metadata names: {hits:#?}");
}
