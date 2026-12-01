//! The release image builds from a Dockerfile that copies source folders one by
//! one, so a new `include_str!` directory must be copied too or deploys break.

use std::{collections::BTreeSet, fs};

#[test]
fn dockerfile_copies_every_embedded_directory() {
    let dockerfile = fs::read_to_string("Dockerfile").unwrap();
    let mut embedded = BTreeSet::new();
    for entry in fs::read_dir("src").unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_none_or(|e| e != "rs") {
            continue;
        }
        let code = fs::read_to_string(&path).unwrap();
        for part in code.split("include_str!(\"../").skip(1) {
            if let Some((dir, _)) = part.split_once('/') {
                embedded.insert(dir.to_string());
            }
        }
    }
    assert!(
        embedded.contains("starters")
            && embedded.contains("rules")
            && embedded.contains("functions")
    );
    for dir in embedded {
        assert!(
            dockerfile.contains(&format!("COPY {dir} ./{dir}")),
            "Dockerfile must `COPY {dir} ./{dir}`: src/ embeds files from it"
        );
    }
}
