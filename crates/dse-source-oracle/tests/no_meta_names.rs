//! Guard: this crate must never hard-code a physical engine metadata column
//! name (`MetaColumn::default_name`). The engine names metadata columns through
//! `MetaColumnNames`; the source only tags CDC fields with their logical role.

use dse_core::meta_columns::MetaColumn;
use std::path::Path;

fn rust_files(dir: &Path, out: &mut Vec<std::path::PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            rust_files(&path, out);
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push(path);
        }
    }
}

#[test]
fn no_physical_metadata_name_in_sources() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut files = Vec::new();
    rust_files(&root.join("src"), &mut files);
    rust_files(&root.join("tests"), &mut files);
    assert!(files.len() > 5);
    let mut hits = Vec::new();
    for file in files {
        let text = std::fs::read_to_string(&file).unwrap().to_ascii_lowercase();
        for col in MetaColumn::ALL {
            let name = col.default_name();
            let bytes = text.as_bytes();
            let mut from = 0;
            while let Some(pos) = text[from..].find(name) {
                let at = from + pos;
                let end = at + name.len();
                let before_ok = at == 0 || !is_ident(bytes[at - 1]);
                let after_ok = end >= bytes.len() || !is_ident(bytes[end]);
                if before_ok && after_ok {
                    hits.push(format!("{}: {name}", file.display()));
                }
                from = end;
            }
        }
    }
    assert!(hits.is_empty(), "hard-coded metadata names: {hits:#?}");
}

fn is_ident(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}
