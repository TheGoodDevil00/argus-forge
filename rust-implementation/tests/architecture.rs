use std::collections::{BTreeMap, HashSet};
use std::path::Path;

/// Enforces the exact package dependency graph from `AGENTS.md` Section 1:
/// - `core/` never depends on any sibling module.
/// - `resilience/` depends only on `core/`.
/// - `concurrency/` depends only on `core/` and `resilience/`.
/// - `db/` depends only on `core/` and `resilience/` (never `concurrency/`, `mail/`, or `data/`).
/// - `data/` may depend on `core/`, `resilience/`, `concurrency/`, and `db/` (never `mail/`).
/// - `mail/` composes `core/`, `resilience/`, `concurrency/`, and `db/`.
#[test]
fn architecture_layer_boundaries() {
    let mut allowed: BTreeMap<&str, HashSet<&str>> = BTreeMap::new();
    allowed.insert("core", HashSet::new());
    allowed.insert("resilience", HashSet::from(["core"]));
    allowed.insert("concurrency", HashSet::from(["core", "resilience"]));
    allowed.insert("db", HashSet::from(["core", "resilience"]));
    allowed.insert(
        "data",
        HashSet::from(["core", "resilience", "concurrency", "db"]),
    );
    allowed.insert(
        "mail",
        HashSet::from(["core", "resilience", "concurrency", "db"]),
    );

    let all_layers: HashSet<&str> = allowed.keys().copied().collect();
    let src_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");

    for (layer, allowed_deps) in &allowed {
        let layer_dir = src_dir.join(layer);
        let entries = std::fs::read_dir(&layer_dir)
            .unwrap_or_else(|e| panic!("failed to read {}: {e}", layer_dir.display()));
        for entry in entries {
            let entry = entry.expect("dir entry");
            let path = entry.path();
            if path.extension().and_then(|e| e.to_str()) != Some("rs") {
                continue;
            }
            let content = std::fs::read_to_string(&path).expect("read rs");
            for (line_no, line) in content.lines().enumerate() {
                let trimmed = line.trim();
                if trimmed.starts_with("//") {
                    continue;
                }
                if let Some(rest) = trimmed.strip_prefix("use crate::") {
                    let target = rest.split(&[':', ';', ' '][..]).next().unwrap_or("");
                    if target == *layer || !all_layers.contains(target) {
                        continue;
                    }
                    assert!(
                        allowed_deps.contains(target),
                        "Layering violation in {}:{}: `{layer}` must not import `crate::{target}`",
                        path.display(),
                        line_no + 1
                    );
                }
                for sibling in &all_layers {
                    if sibling != layer && trimmed.contains(&format!("crate::{sibling}::")) {
                        assert!(
                            allowed_deps.contains(sibling),
                            "Layering violation in {}:{}: `{layer}` must not reference `crate::{sibling}::`",
                            path.display(),
                            line_no + 1
                        );
                    }
                }
            }
        }
    }
}
