//! The release image builds from a Dockerfile that copies source paths one by
//! one, so any new `include_str!` target outside `src/` must be copied too or
//! deploys break. This guards both embedded directories (`../rules/…`) and
//! embedded repo-root files (`../FUNCTIONS.md`).

use std::{collections::BTreeSet, fs};

#[test]
fn dockerfile_copies_every_embedded_path() {
    let dockerfile = fs::read_to_string("Dockerfile").unwrap();
    let mut embedded_dirs = BTreeSet::new();
    let mut embedded_root_files = BTreeSet::new();
    for entry in fs::read_dir("src").unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_none_or(|e| e != "rs") {
            continue;
        }
        let code = fs::read_to_string(&path).unwrap();
        for part in code.split("include_str!(\"../").skip(1) {
            let Some((target, _)) = part.split_once('"') else {
                continue;
            };
            match target.split_once('/') {
                // `../rules/tic-tac-toe.json` → the directory must be copied.
                Some((dir, _)) => {
                    embedded_dirs.insert(dir.to_string());
                }
                // `../FUNCTIONS.md` → the repo-root file must be copied.
                None => {
                    embedded_root_files.insert(target.to_string());
                }
            }
        }
    }

    assert!(
        embedded_dirs.contains("starters")
            && embedded_dirs.contains("rules")
            && embedded_dirs.contains("functions"),
        "expected the known embedded directories to be discovered"
    );
    for dir in embedded_dirs {
        assert!(
            dockerfile.contains(&format!("COPY {dir} ./{dir}")),
            "Dockerfile must `COPY {dir} ./{dir}`: src/ embeds files from it"
        );
    }

    assert!(
        embedded_root_files.contains("FUNCTIONS.md") && embedded_root_files.contains("RULES.md"),
        "expected the known embedded root files to be discovered"
    );
    for file in embedded_root_files {
        assert!(
            dockerfile.contains(&file),
            "Dockerfile must COPY the repo-root file `{file}`: src/ embeds it with include_str!"
        );
    }
}
