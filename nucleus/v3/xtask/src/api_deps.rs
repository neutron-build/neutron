// New in card A-1a-B-F2 (verdicts/A-1a-B.md, bypass table, follow-up F2). The
// card's REWORK (verdicts/A-1a-B-F2.md) added the proc-macro and build-script rule.
//! The manifest half of the API-surface lint: what
//! `cargo metadata --no-deps --format-version 1` says about every standard-tier
//! crate. Cargo decodes the manifests, so a renamed core dependency is seen
//! whatever its quoting or escapes (the script's grep reads only
//! `package = "name"`), and path dependencies and targets are known by where
//! they really are.
//!
//! Four rules, for each crate directly under `crates/` that is not a core
//! crate (the lint's scope: `spikes/`, `bench/` and the rest are not read):
//! - a dependency renamed from a core crate (`package = "nucleus-store"` under
//!   any other name, of any kind and for any target): the lint matches crate names;
//! - a path dependency outside `crates/`: it can route standard-tier code
//!   through `spikes/`, `bench/` or a crate outside the workspace, which could
//!   re-export a core crate whole;
//! - a target whose source is outside the crate's own directory: a file the
//!   script's listing of `crates/<crate>/` would not reach;
//! - a `proc-macro` or `custom-build` target: what a macro expands to, and
//!   what a build script writes, are code the lint does not read. A proc-macro
//!   crate needs no dependency at all (`proc_macro` ships with the toolchain)
//!   and can return any path as Rust text.
//!
//! Paths are canonicalised on both sides, so a symbolic link cannot pass for a
//! directory inside `crates/`. A document this reader cannot read is an error:
//! never a guess, never an empty list.

use std::path::{Path, PathBuf};

/// One refusal, with the manifest it comes from (relative to the workspace root).
#[derive(Debug, PartialEq, Eq)]
pub struct Problem {
    pub place: String,
    pub msg: String,
}

/// The rules on one `cargo metadata` document: its refusals and the number of
/// standard-tier crates it holds. `core` names the core crates (hyphenated).
pub fn manifest_problems(meta: &str, core: &[String]) -> Result<(Vec<Problem>, usize), String> {
    let doc = Json::parse(meta)?;
    let root = doc
        .get("workspace_root")
        .and_then(Json::as_str)
        .ok_or("no workspace_root string")?
        .to_string();
    // None when there is no crates/ directory: then every path dependency is outside it.
    let crates_dir = canonical(&root).map(|r| std::fs::canonicalize(r.join("crates")).ok())?;
    let mut out = Vec::new();
    let mut crates = 0usize;
    for package in doc
        .get("packages")
        .and_then(Json::as_arr)
        .ok_or("no packages array")?
    {
        let manifest = package
            .get("manifest_path")
            .and_then(Json::as_str)
            .ok_or("a package without manifest_path")?;
        let dir = Path::new(manifest)
            .parent()
            .ok_or_else(|| format!("manifest_path `{manifest}` has no directory"))?;
        // A package whose manifest is not under crates/ (spikes/, bench/, …)
        // is not in the lint's scope: nothing of it is read, and its directory
        // need not be readable. One under crates/ is read whole or it is an error.
        let under_crates = dir
            .to_string_lossy()
            .starts_with(format!("{root}/crates/").as_str());
        let dir = match canonical(&dir.to_string_lossy()) {
            Ok(d) => d,
            Err(_) if !under_crates => continue,
            Err(e) => return Err(e),
        };
        // Only a crate directly under crates/ that is not a core crate is standard-tier code.
        let is_standard = crates_dir.as_deref() == dir.parent()
            && !dir
                .file_name()
                .is_some_and(|n| core.iter().any(|c| n == c.as_str()));
        if !is_standard {
            continue;
        }
        crates += 1;
        let place = relative(manifest, &root);
        for dep in package
            .get("dependencies")
            .and_then(Json::as_arr)
            .ok_or("a package without a dependencies array")?
        {
            let name = dep
                .get("name")
                .and_then(Json::as_str)
                .ok_or("a dependency without a name")?;
            let rename = dep.get("rename").and_then(Json::as_str);
            let local = rename.unwrap_or(name);
            let kind = match (
                dep.get("kind").and_then(Json::as_str),
                dep.get("target").and_then(Json::as_str),
            ) {
                (None, None) => String::new(),
                (None, Some(t)) => format!(" (target {t})"),
                (Some(k), None) => format!(" ({k})"),
                (Some(k), Some(t)) => format!(" ({k}, target {t})"),
            };
            if rename.is_some() && core.iter().any(|c| c == name) {
                out.push(Problem {
                    place: place.clone(),
                    msg: format!("dependency `{local}`{kind}: the core crate `{name}` renamed. Renamed core-crate dependencies are not allowed: the lint matches crate names"),
                });
            }
            match dep_path(dep)? {
                Some(p) => {
                    let real =
                        canonical(&p).map_err(|e| format!("dependency `{local}`{kind}: {e}"))?;
                    if !crates_dir.as_deref().is_some_and(|c| real.starts_with(c)) {
                        out.push(Problem {
                            place: place.clone(),
                            msg: format!("dependency `{local}`{kind}: a path dependency outside `crates/` (`{p}`). Standard-tier code may not be routed through spikes/, bench/ or a crate outside crates/"),
                        });
                    }
                }
                None => {
                    if dep.get("source").and_then(Json::as_str).is_none() {
                        out.push(Problem {
                            place: place.clone(),
                            msg: format!(
                                "dependency `{local}`{kind}: neither a path nor a registry source"
                            ),
                        });
                    }
                }
            }
        }
        for target in package
            .get("targets")
            .and_then(Json::as_arr)
            .ok_or("a package without a targets array")?
        {
            let name = target
                .get("name")
                .and_then(Json::as_str)
                .ok_or("a target without a name")?;
            let src = target
                .get("src_path")
                .and_then(Json::as_str)
                .ok_or("a target without src_path")?;
            let kinds = target
                .get("kind")
                .and_then(Json::as_arr)
                .ok_or("a target without a kind array")?
                .iter()
                .filter_map(Json::as_str)
                .collect::<Vec<_>>()
                .join("/");
            let real = canonical(src).map_err(|e| format!("target `{name}` ({kinds}): {e}"))?;
            // What a proc macro expands to, and what a build script writes,
            // is code this lint never reads as the crate's own files.
            if kinds
                .split('/')
                .any(|k| k == "proc-macro" || k == "custom-build")
            {
                out.push(Problem {
                    place: place.clone(),
                    msg: format!("target `{name}` ({kinds}): a proc-macro crate or a build script is not allowed in a standard-tier crate. What a macro expands to, and what a build script writes, is code the lint does not read"),
                });
            }
            if !real.starts_with(&dir) {
                out.push(Problem {
                    place: place.clone(),
                    msg: format!("target `{name}` ({kinds}): it compiles `{src}`, which is outside the crate's own directory. Standard-tier code is compiled from files under its own crate directory only"),
                });
            }
        }
    }
    Ok((out, crates))
}

/// The crate names the API-surface lint needs from the same document (card
/// A-1a-B-F2's fourth round): the standard-tier crates beside each other
/// (`siblings`, as Rust names them), and the crates they depend on that are
/// neither core crates nor packages of this workspace (`externals`, under the
/// name the code uses: a dependency's `rename`, else its name). Nothing is
/// read from the file system: a name is taken from the document or not at
/// all. A document this reader cannot read is an error, never an empty list.
pub fn crate_names(meta: &str, core: &[String]) -> Result<(Vec<String>, Vec<String>), String> {
    let doc = Json::parse(meta)?;
    let root = doc
        .get("workspace_root")
        .and_then(Json::as_str)
        .ok_or("no workspace_root string")?;
    let packages = doc
        .get("packages")
        .and_then(Json::as_arr)
        .ok_or("no packages array")?;
    let rust_name = |s: &str| s.replace('-', "_");
    let workspace: Vec<String> = packages
        .iter()
        .filter_map(|p| p.get("name").and_then(Json::as_str))
        .map(rust_name)
        .collect();
    let mut siblings = Vec::new();
    let mut externals = Vec::new();
    for package in packages {
        let manifest = package
            .get("manifest_path")
            .and_then(Json::as_str)
            .ok_or("a package without manifest_path")?;
        let Some(dir) = Path::new(manifest).parent() else {
            continue;
        };
        // Only a crate directly under crates/ that is not a core crate is
        // standard-tier code (`manifest_problems` reads the same boundary).
        if !dir
            .to_string_lossy()
            .starts_with(format!("{root}/crates/").as_str())
            || dir
                .file_name()
                .is_some_and(|n| core.iter().any(|c| n == c.as_str()))
        {
            continue;
        }
        if let Some(n) = package.get("name").and_then(Json::as_str)
            && !siblings.iter().any(|s| s == n)
        {
            siblings.push(rust_name(n));
        }
        for dep in package
            .get("dependencies")
            .and_then(Json::as_arr)
            .ok_or("a package without a dependencies array")?
        {
            let name = dep
                .get("name")
                .and_then(Json::as_str)
                .ok_or("a dependency without a name")?;
            let local = rust_name(dep.get("rename").and_then(Json::as_str).unwrap_or(name));
            // A core crate is one under whichever name it is depended on (the
            // manifest rules refuse a rename): never another crate's.
            let is_core = core.iter().any(|c| c == name || rust_name(c) == local);
            if !is_core && !workspace.contains(&local) && !externals.contains(&local) {
                externals.push(local);
            }
        }
    }
    Ok((siblings, externals))
}

/// The path of a dependency when it is a path dependency: cargo's `path`
/// member (`--no-deps`), or the directory in a `path+file://…` source.
fn dep_path(dep: &Json) -> Result<Option<String>, String> {
    if let Some(p) = dep.get("path").and_then(Json::as_str) {
        return Ok(Some(p.to_string()));
    }
    Ok(dep
        .get("source")
        .and_then(Json::as_str)
        .and_then(|s| s.strip_prefix("path+file://"))
        .map(|s| s.split('#').next().unwrap_or_default().to_string()))
}

fn canonical(p: &str) -> Result<PathBuf, String> {
    std::fs::canonicalize(p).map_err(|e| format!("cannot read `{p}` ({e})"))
}

fn relative(path: &str, root: &str) -> String {
    path.strip_prefix(&format!("{root}/"))
        .unwrap_or(path)
        .to_string()
}

/// A minimal JSON reader: objects, arrays, strings with every escape, numbers,
/// booleans and null. Enough for one `cargo metadata` document.
enum Json {
    Null,
    Bool,
    Num,
    Str(String),
    Arr(Vec<Json>),
    Obj(Vec<(String, Json)>),
}

impl Json {
    fn parse(s: &str) -> Result<Json, String> {
        let mut r = Reader {
            s: s.as_bytes(),
            i: 0,
        };
        r.ws();
        let v = r.value()?;
        r.ws();
        if r.i != r.s.len() {
            return Err(format!("trailing bytes at offset {}", r.i));
        }
        Ok(v)
    }

    fn get(&self, key: &str) -> Option<&Json> {
        match self {
            Json::Obj(fields) => fields.iter().find(|(k, _)| k == key).map(|(_, v)| v),
            _ => None,
        }
    }

    fn as_str(&self) -> Option<&str> {
        match self {
            Json::Str(s) => Some(s),
            _ => None,
        }
    }

    fn as_arr(&self) -> Option<&[Json]> {
        match self {
            Json::Arr(a) => Some(a),
            _ => None,
        }
    }
}

struct Reader<'a> {
    s: &'a [u8],
    i: usize,
}

impl Reader<'_> {
    fn ws(&mut self) {
        while self.s.get(self.i).is_some_and(u8::is_ascii_whitespace) {
            self.i += 1;
        }
    }

    fn peek(&self) -> Option<u8> {
        self.s.get(self.i).copied()
    }

    fn value(&mut self) -> Result<Json, String> {
        match self.peek() {
            Some(b'{') => self.object(),
            Some(b'[') => self.array(),
            Some(b'"') => Ok(Json::Str(self.string()?)),
            Some(b't') => self.lit("true", Json::Bool),
            Some(b'f') => self.lit("false", Json::Bool),
            Some(b'n') => self.lit("null", Json::Null),
            Some(b'-') | Some(b'0'..=b'9') => self.number(),
            Some(b) => Err(format!("unexpected byte 0x{b:02x} at offset {}", self.i)),
            None => Err("unexpected end of the document".to_string()),
        }
    }

    fn lit(&mut self, word: &str, v: Json) -> Result<Json, String> {
        if self.s[self.i..].starts_with(word.as_bytes()) {
            self.i += word.len();
            Ok(v)
        } else {
            Err(format!("malformed literal at offset {}", self.i))
        }
    }

    fn object(&mut self) -> Result<Json, String> {
        self.i += 1;
        let mut fields = Vec::new();
        self.ws();
        if self.peek() == Some(b'}') {
            self.i += 1;
            return Ok(Json::Obj(fields));
        }
        loop {
            self.ws();
            if self.peek() != Some(b'"') {
                return Err(format!("expected a key at offset {}", self.i));
            }
            let key = self.string()?;
            self.ws();
            if self.peek() != Some(b':') {
                return Err(format!("expected `:` at offset {}", self.i));
            }
            self.i += 1;
            self.ws();
            let value = self.value()?;
            fields.push((key, value));
            self.ws();
            match self.peek() {
                Some(b',') => self.i += 1,
                Some(b'}') => {
                    self.i += 1;
                    return Ok(Json::Obj(fields));
                }
                _ => return Err(format!("expected `,` or `}}` at offset {}", self.i)),
            }
        }
    }

    fn array(&mut self) -> Result<Json, String> {
        self.i += 1;
        let mut items = Vec::new();
        self.ws();
        if self.peek() == Some(b']') {
            self.i += 1;
            return Ok(Json::Arr(items));
        }
        loop {
            self.ws();
            items.push(self.value()?);
            self.ws();
            match self.peek() {
                Some(b',') => self.i += 1,
                Some(b']') => {
                    self.i += 1;
                    return Ok(Json::Arr(items));
                }
                _ => return Err(format!("expected `,` or `]` at offset {}", self.i)),
            }
        }
    }

    fn number(&mut self) -> Result<Json, String> {
        let start = self.i;
        if self.peek() == Some(b'-') {
            self.i += 1;
        }
        while self
            .peek()
            .is_some_and(|b| b.is_ascii_digit() || b"+.eE".contains(&b))
        {
            self.i += 1;
        }
        if self.i == start + usize::from(self.s[start] == b'-') {
            return Err(format!("malformed number at offset {start}"));
        }
        Ok(Json::Num)
    }

    /// From the opening quote; returns the decoded string.
    fn string(&mut self) -> Result<String, String> {
        self.i += 1;
        let mut out = Vec::new();
        loop {
            let Some(b) = self.peek() else {
                return Err("unterminated string".to_string());
            };
            self.i += 1;
            match b {
                b'"' => break,
                b'\\' => self.escape(&mut out)?,
                0..=0x1f => return Err(format!("a control character at offset {}", self.i - 1)),
                b => out.push(b),
            }
        }
        String::from_utf8(out).map_err(|_| "a string that is not UTF-8".to_string())
    }

    /// Just after a backslash inside a string.
    fn escape(&mut self, out: &mut Vec<u8>) -> Result<(), String> {
        let Some(e) = self.peek() else {
            return Err("unterminated escape".to_string());
        };
        self.i += 1;
        let at = self.i - 2;
        match e {
            b'"' => out.push(b'"'),
            b'\\' => out.push(b'\\'),
            b'/' => out.push(b'/'),
            b'b' => out.push(8),
            b'f' => out.push(12),
            b'n' => out.push(b'\n'),
            b'r' => out.push(b'\r'),
            b't' => out.push(b'\t'),
            b'u' => {
                let mut c = self.hex4()?;
                if (0xd800..0xdc00).contains(&c) {
                    // A surrogate pair.
                    if self.peek() != Some(b'\\') || self.s.get(self.i + 1) != Some(&b'u') {
                        return Err(format!("a lone high surrogate at offset {at}"));
                    }
                    self.i += 2;
                    let low = self.hex4()?;
                    if !(0xdc00..0xe000).contains(&low) {
                        return Err(format!("a lone high surrogate at offset {at}"));
                    }
                    c = 0x10000 + ((c - 0xd800) << 10) + (low - 0xdc00);
                }
                let mut buf = [0u8; 4];
                out.extend_from_slice(
                    char::from_u32(c)
                        .ok_or_else(|| format!("a non-character escape at offset {at}"))?
                        .encode_utf8(&mut buf)
                        .as_bytes(),
                );
            }
            _ => return Err(format!("unknown escape at offset {at}")),
        }
        Ok(())
    }

    fn hex4(&mut self) -> Result<u32, String> {
        let mut n = 0u32;
        for _ in 0..4 {
            let b = self
                .peek()
                .ok_or_else(|| format!("a truncated \\u escape at offset {}", self.i))?;
            let d = (b as char)
                .to_digit(16)
                .ok_or_else(|| format!("a non-hex digit in a \\u escape at offset {}", self.i))?;
            n = n * 16 + d;
            self.i += 1;
        }
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn meta(packages: &str) -> String {
        format!(
            r#"{{"packages":[{packages}],"workspace_members":[],"resolve":null,"target_directory":"/ws/target","version":1,"workspace_root":"/ws","metadata":null}}"#
        )
    }

    /// One package in cargo's field order: one lib target whose source is
    /// `{dir}/src/lib.rs` and whose name has cargo's underscores. Its
    /// `metadata` holds a decoy package header, which a reader that scanned the
    /// text instead of parsing it could take for the package.
    fn package(name: &str, dir: &str, deps: &str) -> String {
        format!(
            r#"{{"name":"{name}","version":"0.1.0","id":"path+file://{dir}#{name}@0.1.0","license":null,"description":"a \"quoted\" \\ description with {{braces}} and a decoy","source":null,"dependencies":[{deps}],"targets":[{{"kind":["lib"],"crate_types":["lib"],"name":"{}","src_path":"{dir}/src/lib.rs","edition":"2024"}}],"features":{{}},"manifest_path":"{dir}/Cargo.toml","metadata":{{"x":{{"name":"decoy","version":"9.9.9","manifest_path":"/ws/crates/nucleus-store/Cargo.toml","dependencies":[{{"name":"nucleus-store","rename":"decoy"}}]}}}},"publish":null}}"#,
            name.replace('-', "_")
        )
    }

    /// Dependencies in cargo's shape. Each name picks one: the real package
    /// name, the rename (JSON, so `"st"` or `null`), the kind, and the path
    /// (empty for a registry dependency).
    fn deps(list: &[&str]) -> String {
        list.iter()
            .map(|d| {
                let (name, rename, kind, path) = match *d {
                    "plain" => ("nucleus-env", "null", "null", "/ws/crates/nucleus-env"),
                    "single" => ("nucleus-store", "\"st\"", "null", "/ws/crates/nucleus-store"),
                    "escaped" => ("nucleus-store", "\"sx\"", "\"dev\"", "/ws/crates/nucleus-store"),
                    "targeted" => ("nucleus-env", "\"tu\"", "null", "/ws/crates/nucleus-env"),
                    "spike" => ("zz-shim", "null", "null", "/ws/spikes/zz-shim"),
                    "bench" => ("zz-bshim", "null", "\"build\"", "/ws/bench/zz-bshim"),
                    "outside" => ("shim", "null", "null", "/elsewhere/shim"),
                    "registry" => ("thiserror", "null", "null", ""),
                    _ => ("?", "null", "null", ""),
                };
                let mut d = format!(
                    r#"{{"name":"{name}","source":{},"req":"*","kind":{kind},"rename":{rename},"optional":false,"uses_default_features":true,"features":[],"target":{},"registry":null"#,
                    if path.is_empty() { r#""registry+https://github.com/rust-lang/crates.io-index""# } else { "null" },
                    if *d == "targeted" { r#""cfg(unix)""# } else { "null" },
                );
                if !path.is_empty() {
                    d.push_str(&format!(r#","path":"{path}""#));
                }
                d.push('}');
                d
            })
            .collect::<Vec<_>>()
            .join(",")
    }

    fn core() -> Vec<String> {
        ["nucleus-store", "nucleus-env", "nucleus-am", "nucleus-txn"]
            .iter()
            .map(|s| s.to_string())
            .collect()
    }

    // The rules read the file system (canonicalise), so the fixture lives in a
    // temp directory of its own per call: the tests run in parallel threads.
    fn fixture(tag: &str, doc: &str) -> Result<(Vec<Problem>, usize), String> {
        fixture_with(tag, doc, &[])
    }

    // `extra`: directories (with a lib.rs, so a target there can be read) that
    // a case adds to the fixture.
    fn fixture_with(tag: &str, doc: &str, extra: &[&str]) -> Result<(Vec<Problem>, usize), String> {
        let dir = std::env::temp_dir().join(format!("xtask-api-deps-{}-{tag}", std::process::id()));
        let mut dirs: Vec<&str> = [
            "ws/crates/nucleus-store/src",
            "ws/crates/nucleus-env/src",
            "ws/crates/zz-std/src",
            "ws/crates/zz-two/src",
            "ws/shared",
            "ws/spikes/zz-shim/src",
            "ws/bench/zz-bshim/src",
            "elsewhere/shim/src",
        ]
        .to_vec();
        dirs.extend(extra.iter().copied());
        for p in dirs {
            std::fs::create_dir_all(dir.join(p)).expect("fixture directory");
        }
        let mut files: Vec<String> = [
            "ws/crates/nucleus-store/src/lib.rs",
            "ws/crates/nucleus-env/src/lib.rs",
            "ws/crates/zz-std/src/lib.rs",
            "ws/crates/zz-two/src/lib.rs",
            "ws/spikes/zz-shim/src/lib.rs",
            "elsewhere/shim/src/lib.rs",
            "ws/shared/lib.rs",
        ]
        .iter()
        .map(|f| f.to_string())
        .collect();
        files.extend(extra.iter().map(|d| format!("{d}/lib.rs")));
        // Every target's source: the rules read it (canonicalise), as a build would.
        for f in files {
            std::fs::write(dir.join(f), "").expect("fixture file");
        }
        let doc = doc
            .replace("/ws", &format!("{}", dir.join("ws").display()))
            .replace(
                "/elsewhere",
                &format!("{}", dir.join("elsewhere").display()),
            );
        let r = manifest_problems(&doc, &core());
        std::fs::remove_dir_all(&dir).expect("fixture removal");
        r
    }

    #[test]
    fn json_reader_decodes_escapes_nesting_and_numbers() {
        let doc = Json::parse(
            r#" {"a":[1,-2.5e3,true,false,null,"x\"y\\z\/\b\f\n\r\té😀"],"b":{"c":{"d":"}}"}},"e":{},"f":[]} "#,
        )
        .expect("a document");
        let a = doc.get("a").and_then(Json::as_arr).expect("an array");
        assert_eq!(a.len(), 6);
        assert_eq!(a[5].as_str(), Some("x\"y\\z/\u{8}\u{c}\n\r\té😀"));
        assert_eq!(
            doc.get("b")
                .and_then(|b| b.get("c"))
                .and_then(|c| c.get("d"))
                .and_then(Json::as_str),
            Some("}}")
        );
        assert!(doc.get("e").and_then(Json::as_arr).is_none());
        assert_eq!(
            doc.get("f").and_then(Json::as_arr).map(<[Json]>::len),
            Some(0)
        );
        assert!(doc.get("zzz").is_none());
        for bad in [
            "",
            "{",
            "{\"a\":}",
            "{\"a\":1,}",
            "{\"a\" 1}",
            "[1,]",
            "nul",
            "\"unterminated",
            "\"\\q\"",
            "\"\\u12\"",
            "\"\\ud800\"",
            "{\"a\":1} x",
            "- ",
            "01\u{7f}",
        ] {
            assert!(Json::parse(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn a_renamed_core_dependency_is_refused_however_it_was_written() {
        let std = format!(
            "{},{}",
            package(
                "nucleus-store",
                "/ws/crates/nucleus-store",
                &deps(&["plain"])
            ),
            package(
                "zz-std",
                "/ws/crates/zz-std",
                &deps(&["plain", "single", "escaped", "targeted"])
            )
        );
        let (m, n) = fixture("rename", &meta(&std)).expect("a readable document");
        assert_eq!(n, 1);
        assert_eq!(
            m.iter()
                .map(|p| format!("{}: {}", p.place, p.msg))
                .collect::<Vec<_>>(),
            [
                "crates/zz-std/Cargo.toml: dependency `st`: the core crate `nucleus-store` renamed. Renamed core-crate dependencies are not allowed: the lint matches crate names",
                "crates/zz-std/Cargo.toml: dependency `sx` (dev): the core crate `nucleus-store` renamed. Renamed core-crate dependencies are not allowed: the lint matches crate names",
                "crates/zz-std/Cargo.toml: dependency `tu` (target cfg(unix)): the core crate `nucleus-env` renamed. Renamed core-crate dependencies are not allowed: the lint matches crate names",
            ]
        );
    }

    #[test]
    fn a_path_dependency_outside_crates_is_refused() {
        let (m, n) = fixture(
            "outside",
            &meta(&format!(
                "{},{},{},{},{}",
                package("nucleus-env", "/ws/crates/nucleus-env", &deps(&[])),
                package(
                    "zz-std",
                    "/ws/crates/zz-std",
                    &deps(&["plain", "spike", "bench", "outside", "registry"]),
                ),
                package("zz-two", "/ws/crates/zz-two", &deps(&["plain"])),
                package("zz-shim", "/ws/spikes/zz-shim", &deps(&[])),
                package("shim", "/elsewhere/shim", &deps(&[])),
            )),
        )
        .expect("a readable document");
        assert_eq!(n, 2);
        // The three path dependencies outside crates/, in cargo's order; the
        // plain core dependency, the registry dependency and the second crate are clean.
        let ws =
            std::env::temp_dir().join(format!("xtask-api-deps-{}-outside", std::process::id()));
        let shown: Vec<String> = m
            .iter()
            .map(|p| format!("{}: {}", p.place, p.msg))
            .collect();
        assert_eq!(
            shown,
            [
                format!(
                    "crates/zz-std/Cargo.toml: dependency `zz-shim`: a path dependency outside `crates/` (`{}/ws/spikes/zz-shim`). Standard-tier code may not be routed through spikes/, bench/ or a crate outside crates/",
                    ws.display()
                ),
                format!(
                    "crates/zz-std/Cargo.toml: dependency `zz-bshim` (build): a path dependency outside `crates/` (`{}/ws/bench/zz-bshim`). Standard-tier code may not be routed through spikes/, bench/ or a crate outside crates/",
                    ws.display()
                ),
                format!(
                    "crates/zz-std/Cargo.toml: dependency `shim`: a path dependency outside `crates/` (`{}/elsewhere/shim`). Standard-tier code may not be routed through spikes/, bench/ or a crate outside crates/",
                    ws.display()
                ),
            ]
        );
    }

    fn spike_document() -> String {
        // The real spikes/e1-bench: a workspace member that depends on a crate
        // outside the workspace by path (there, the v2 crates).
        meta(&format!(
            "{},{},{}",
            package("nucleus-env", "/ws/crates/nucleus-env", &deps(&[])),
            package("zz-std", "/ws/crates/zz-std", &deps(&["plain"])),
            package("zz-spike", "/ws/spikes/zz-spike", &deps(&["outside"])),
        ))
    }

    #[test]
    fn a_crate_that_is_not_under_crates_is_not_read() {
        // A member under spikes/ is not standard-tier code. Its own path
        // dependency outside crates/ is not judged, and it is not counted.
        let (m, n) = fixture_with("spike", &spike_document(), &["ws/spikes/zz-spike/src"])
            .expect("a readable document");
        assert!(m.is_empty(), "{m:#?}");
        assert_eq!(n, 1);
    }

    #[test]
    fn an_unreadable_directory_outside_crates_is_not_an_error() {
        // Nothing of a package outside crates/ is read, not even its directory:
        // the fixture leaves the spike's out, and the document is still judged.
        let (m, n) = fixture("gone", &spike_document()).expect("a readable document");
        assert!(m.is_empty(), "{m:#?}");
        assert_eq!(n, 1);
    }

    #[test]
    fn a_target_outside_its_own_crate_directory_is_refused() {
        let inside = package("zz-two", "/ws/crates/zz-two", &deps(&[]));
        let mut outside = package("zz-std", "/ws/crates/zz-std", &deps(&["plain"]));
        outside = outside.replace("/ws/crates/zz-std/src/lib.rs", "/ws/shared/lib.rs");
        let (m, n) =
            fixture("target", &meta(&format!("{inside},{outside}"))).expect("a readable document");
        assert_eq!(n, 2);
        // The fixture directory is the rules' workspace root, so the message names it.
        let root =
            std::env::temp_dir().join(format!("xtask-api-deps-{}-target", std::process::id()));
        assert_eq!(
            m.iter()
                .map(|p| format!("{}: {}", p.place, p.msg))
                .collect::<Vec<_>>(),
            [format!(
                "crates/zz-std/Cargo.toml: target `zz_std` (lib): it compiles `{}/ws/shared/lib.rs`, which is outside the crate's own directory. Standard-tier code is compiled from files under its own crate directory only",
                root.display()
            )]
        );
    }

    #[test]
    fn a_proc_macro_or_build_script_target_is_refused() {
        let clean = package("zz-two", "/ws/crates/zz-two", &deps(&[]));
        // The crate's lib, as a proc-macro crate; and the crate with a build script.
        let r#macro = package("zz-std", "/ws/crates/zz-std", &deps(&["plain"]))
            .replace(r#""kind":["lib"]"#, r#""kind":["proc-macro"]"#);
        let build = package("zz-std", "/ws/crates/zz-std", &deps(&["plain"])).replace(
            r#""targets":[{"kind":["lib"],"#,
            r#""targets":[{"kind":["custom-build"],"crate_types":["bin"],"name":"build-script-build","src_path":"/ws/crates/zz-std/src/lib.rs"},{"kind":["lib"],"#,
        );
        assert_ne!(
            r#macro,
            package("zz-std", "/ws/crates/zz-std", &deps(&["plain"]))
        );
        assert_ne!(
            build,
            package("zz-std", "/ws/crates/zz-std", &deps(&["plain"]))
        );
        for (tag, std) in [("procmacro", r#macro), ("build", build)] {
            let (m, n) =
                fixture(tag, &meta(&format!("{clean},{std}"))).expect("a readable document");
            assert_eq!(n, 2);
            assert_eq!(m.len(), 1, "{m:#?}");
            assert_eq!(m[0].place, "crates/zz-std/Cargo.toml");
            assert!(
                m[0].msg.contains(": a proc-macro crate or a build script is not allowed in a standard-tier crate. What a macro expands to, and what a build script writes, is code the lint does not read"),
                "{m:#?}"
            );
        }
        // The other kinds of target are the crate's own code, which the lint reads.
        assert!(
            fixture(
                "kinds",
                &meta(&format!(
                    "{clean},{}",
                    package("zz-std", "/ws/crates/zz-std", &deps(&["plain", "registry"]))
                ))
            )
            .expect("a readable document")
            .0
            .is_empty()
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_symlink_into_crates_does_not_pass_for_a_directory_inside_it() {
        let dir = std::env::temp_dir().join(format!("xtask-api-deps-{}-link", std::process::id()));
        for p in [
            "ws/crates/zz-std/src",
            "ws/crates/nucleus-env/src",
            "ws/spikes/zz-shim",
        ] {
            std::fs::create_dir_all(dir.join(p)).expect("fixture directory");
        }
        for f in [
            "ws/crates/zz-std/src/lib.rs",
            "ws/crates/nucleus-env/src/lib.rs",
        ] {
            std::fs::write(dir.join(f), "").expect("fixture file");
        }
        // The link sits inside crates/; its target sits in spikes/.
        std::os::unix::fs::symlink(dir.join("ws/spikes/zz-shim"), dir.join("ws/crates/zz-link"))
            .expect("a symbolic link");
        let link = r#"{"name":"zz-shim","source":null,"req":"*","kind":null,"rename":null,"optional":false,"uses_default_features":true,"features":[],"target":null,"registry":null,"path":"/ws/crates/zz-link"}"#.to_string();
        let doc = meta(&format!(
            "{},{}",
            package("nucleus-env", "/ws/crates/nucleus-env", &deps(&[])),
            package("zz-std", "/ws/crates/zz-std", &link),
        ));
        let doc = doc.replace("/ws", &format!("{}", dir.join("ws").display()));
        let r = manifest_problems(&doc, &core());
        std::fs::remove_dir_all(&dir).expect("fixture removal");
        let (m, _) = r.expect("a readable document");
        assert_eq!(m.len(), 1, "{m:#?}");
        assert_eq!(m[0].place, "crates/zz-std/Cargo.toml");
        assert!(
            m[0].msg.contains(&format!(
                "dependency `zz-shim`: a path dependency outside `crates/` (`{}/crates/zz-link`).",
                dir.join("ws").display()
            )),
            "{m:#?}"
        );
    }

    #[test]
    fn a_document_this_reader_cannot_read_is_an_error() {
        assert!(manifest_problems("{}", &core()).is_err());
        assert!(manifest_problems("", &core()).is_err());
        assert!(manifest_problems(r#"{"workspace_root":"/ws","packages":{}}"#, &core()).is_err());
        assert!(
            manifest_problems(
                r#"{"workspace_root":"/ws","packages":[{"name":"x"}]}"#,
                &core()
            )
            .is_err()
        );
        assert!(
            manifest_problems(
                r#"{"workspace_root":"/no/such/dir","packages":[]}"#,
                &core()
            )
            .is_err()
        );
        assert!(
            manifest_problems(&meta(&package("zz", "/no/such/dir", &deps(&[]))), &core()).is_err()
        );
    }

    #[test]
    fn crate_names_are_read_from_the_metadata() {
        // Nothing is read from the file system: the document alone.
        let std = package(
            "zz-std",
            "/ws/crates/zz-std",
            &deps(&["plain", "registry", "spike", "bench"]),
        );
        let two = package("zz-two", "/ws/crates/zz-two", &deps(&[]));
        let core_pkg = package("nucleus-store", "/ws/crates/nucleus-store", &deps(&[]));
        let spike = package("zz-shim", "/ws/spikes/zz-shim", &deps(&[]));
        let bench = package("zz-bshim", "/ws/bench/zz-bshim", &deps(&[]));
        let (siblings, externals) = crate_names(
            &meta(&format!("{std},{two},{core_pkg},{spike},{bench}")),
            &core(),
        )
        .expect("a readable document");
        // The standard-tier crates, as Rust names them; the dependencies that
        // are neither core crates nor packages of the workspace.
        assert_eq!(siblings, ["zz_std", "zz_two"]);
        assert_eq!(externals, ["thiserror"]);
        // A dependency under the name the code uses: its rename.
        let renamed = std.replace(
            "\"name\":\"thiserror\",\"source\":\"registry+https://github.com/rust-lang/crates.io-index\",\"req\":\"*\",\"kind\":null,\"rename\":null",
            "\"name\":\"thiserror\",\"source\":\"registry+https://github.com/rust-lang/crates.io-index\",\"req\":\"*\",\"kind\":null,\"rename\":\"terr\"",
        );
        assert_ne!(renamed, std, "the replacement did not take");
        let (_, externals) = crate_names(
            &meta(&format!("{renamed},{two},{core_pkg},{spike},{bench}")),
            &core(),
        )
        .expect("a readable document");
        assert_eq!(externals, ["terr"]);
        // A core crate depended on under another name is a core crate still
        // (the manifest rules refuse that rename): never an external one.
        let (_, externals) = crate_names(
            &meta(&package("zz-std", "/ws/crates/zz-std", &deps(&["single"]))),
            &core(),
        )
        .expect("a readable document");
        assert!(externals.is_empty(), "{externals:?}");
        assert!(crate_names("{", &core()).is_err());
    }
}
