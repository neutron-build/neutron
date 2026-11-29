// Provenance (card A-1a): nucleus/v2/xtask/src/api_surface.rs at 187cb226a9bf57ab2a7ba6b2b90fb28cdaf27c6b.
// Card A-1a-B-F2 hardened it after verdicts/A-1a-B.md (its bypass table): the
// rules it added are the second list in the module docs. The eight original unit
// tests are unchanged.
//! API-surface lint (PLAN-v3 §6.1): standard-tier code may use only allowlisted
//! public items of the core crates nucleus-store, nucleus-env, nucleus-am and nucleus-txn.
//!
//! Syntactic: every path rooted at one of those crates and every `use` tree
//! below one is expanded and must fall under an allowlist entry: the entry is
//! the path or a prefix of it at a `::` boundary. Aliasing a crate root is
//! rejected because the alias would hide later paths. Comments and literals
//! are skipped. Which files are in scope is decided by
//! `scripts/check-api-surface.sh`.
//!
//! One boundary is not crossed by an entry (card A-1a-B-F2): the associated
//! fns and consts of a type an entry names. Each needs an entry of its own; a
//! listed type used to admit every method it has. Their names come from the
//! core crates' own sources (`inherent_items`), which the script passes with
//! `--core`; without them this rule is off.
//!
//! Also refused (card A-1a-B-F2; each let compiling code use a core item the
//! path rule never saw):
//! - a core crate name that is neither a path root nor a plain
//!   `use nucleus_store;` / `extern crate nucleus_store;` item: a bare name
//!   can only be handed to a macro, which builds the path out of sight;
//! - `::` followed by anything but a name, a brace tree, `*` or a turbofish: a
//!   macro variable, which reads as a glob over everything below;
//! - an `include!` or `#[path = …]` whose target is not a file this lint
//!   reads. The script reads a crate's `.rs` files by path, so a target is
//!   allowed only when it is a plain string literal, without escapes, naming
//!   an existing regular `.rs` file inside the crate's own directory; a
//!   non-`.rs` file, a file outside the crate, a non-literal target and a
//!   path with an escape in it are refused, wherever the directive is;
//! - a withheld associated item in the short form (`BTree::open`, also under
//!   another name the crate gives the type, through a re-export, qualified as
//!   `<nucleus_store::BTree>::open`, or behind a turbofish as
//!   `nucleus_store::BTree::<u8>::open`) and in the method form
//!   (`.root_page()`). The method form is matched by name after a dot, because
//!   a syntactic lint cannot see a receiver's type: a withheld name is refused
//!   on every receiver, in each file that names the type or one of its names
//!   (`Aliases`). A file that names neither cannot hold a value of the type
//!   except through another name, so there the name is free: `Env::open` and
//!   `BTree::open` are different items.

use std::process::ExitCode;

use crate::api_deps;

const CRATES: [&str; 4] = ["nucleus_store", "nucleus_env", "nucleus_am", "nucleus_txn"];
const USAGE: &str = "usage: xtask api-surface [--metadata FILE --core-crates NAME[,NAME]...] [--core FILE...] -- ALLOWLIST FILE...";
const INCLUDE: &str = "`include!`";
const PATH: &str = "`#[path = …]`";
const BARE_INCLUDE: &str = "`include` is used as a bare identifier: it may only be the `include!(…)` directive itself, whose target the lint judges, because under another name (`use std::include as inc;`) or as a macro argument (`m!(include)`, for a rule that calls `$i!(…)`) it builds a directive the lint does not see";
const VARIABLE_CALL: &str = "a macro call whose name is a macro variable (`$x!(…)`) is not allowed in standard-tier code: it can be `include!` under a name the lint does not see";
const VARIABLE_ATTR: &str = "an attribute whose name is a macro variable (`#[$x = …]`) is not allowed in standard-tier code: it can be `#[path = …]` under a name the lint does not see, also when its `=` is passed too";
const PATH_BY_VARIABLE: &str = "`path` in an attribute is followed by a macro variable: `#[path = …]` can be assembled from the name written here and a `=` a macro passes, which hides the directive from the lint";
/// Rust's strict and reserved keywords. None can name a macro, so `keyword!`
/// followed by a delimiter is not an invocation (`return !{ … }` is code).
const KEYWORDS: [&str; 52] = [
    "as",
    "break",
    "const",
    "continue",
    "crate",
    "else",
    "enum",
    "extern",
    "false",
    "fn",
    "for",
    "if",
    "impl",
    "in",
    "let",
    "loop",
    "match",
    "mod",
    "move",
    "mut",
    "pub",
    "ref",
    "return",
    "self",
    "Self",
    "static",
    "struct",
    "super",
    "trait",
    "true",
    "type",
    "unsafe",
    "use",
    "where",
    "while",
    "dyn",
    "abstract",
    "become",
    "box",
    "do",
    "final",
    "macro",
    "override",
    "priv",
    "typeof",
    "unsized",
    "virtual",
    "yield",
    "try",
    "async",
    "await",
    "macro_rules",
];

pub fn run(args: &[String]) -> ExitCode {
    let mut metadata: Option<String> = None;
    let mut core_crates: Vec<String> = Vec::new();
    let mut core_src: Vec<String> = Vec::new();
    let mut rest: &[String] = args;
    if args.first().is_some_and(|a| a.starts_with("--")) {
        let mut i = 0;
        while args.get(i).is_some_and(|a| a != "--") {
            let flag = &args[i];
            i += 1;
            let Some(value) = args.get(i) else {
                eprintln!("api-surface: {flag} needs a value. {USAGE}");
                return ExitCode::from(2);
            };
            match flag.as_str() {
                "--metadata" => metadata = Some(value.clone()),
                "--core-crates" => {
                    core_crates = value
                        .split(',')
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .collect();
                }
                "--core" => core_src.push(value.clone()),
                _ => {
                    eprintln!("api-surface: unknown option `{flag}`. {USAGE}");
                    return ExitCode::from(2);
                }
            }
            i += 1;
        }
        if args.get(i).is_none() {
            eprintln!("api-surface: no `--` before ALLOWLIST. {USAGE}");
            return ExitCode::from(2);
        }
        rest = &args[i + 1..];
    }
    if metadata.is_some() != !core_crates.is_empty() {
        eprintln!("api-surface: --metadata and --core-crates are given together. {USAGE}");
        return ExitCode::from(2);
    }
    let Some((allow_path, files)) = rest.split_first() else {
        eprintln!("{USAGE}");
        return ExitCode::from(2);
    };
    let mut inherent = Inherent::default();
    let mut bad = 0usize;
    for f in &core_src {
        match read(f) {
            Ok(src) => inherent.add(&src),
            Err(e) => return unreadable(e),
        }
    }
    if let Some(f) = &metadata {
        match read(f).and_then(|text| api_deps::manifest_problems(&text, &core_crates)) {
            Ok((problems, crates)) => {
                for p in &problems {
                    println!("{}: {}", p.place, p.msg);
                }
                bad += problems.len();
                println!(
                    "api-surface: dependencies and targets of {crates} standard-tier crate(s) checked"
                );
            }
            Err(e) => return unreadable(e),
        }
    }
    let allow = match read(allow_path).map(|s| parse_allowlist(&s)) {
        Ok(a) => a,
        Err(e) => return unreadable(e),
    };
    // Every file is read before any is judged: the names a crate gives a
    // listed type are read from all of its files.
    let sources: Vec<(String, String)> = match files
        .iter()
        .map(|f| read(f).map(|src| (f.clone(), src)))
        .collect::<Result<_, _>>()
    {
        Ok(s) => s,
        Err(e) => return unreadable(e),
    };
    let texts: Vec<(&str, &str)> = sources
        .iter()
        .map(|(f, src)| (f.as_str(), src.as_str()))
        .collect();
    for ((f, _), violations) in sources.iter().zip(check_files(&texts, &allow, &inherent)) {
        for v in violations {
            println!("{f}:{}: {}", v.line, v.msg);
            bad += 1;
        }
    }
    if bad > 0 {
        eprintln!(
            "api-surface: {bad} violation(s). Use an allowlisted item or move the work to a premium card ({allow_path})."
        );
        return ExitCode::FAILURE;
    }
    println!("api-surface: {} file(s) clean", files.len());
    ExitCode::SUCCESS
}

fn read(path: &str) -> Result<String, String> {
    std::fs::read_to_string(path).map_err(|e| format!("{path}: {e}"))
}

fn unreadable(e: String) -> ExitCode {
    eprintln!("api-surface: {e}");
    ExitCode::from(2)
}

/// One path per line; `#` comments; a trailing `::*` is the same as the bare path.
pub fn parse_allowlist(s: &str) -> Vec<String> {
    s.lines()
        .map(|l| l.split('#').next().unwrap_or_default().trim())
        .filter(|l| !l.is_empty())
        .map(|l| l.strip_suffix("::*").unwrap_or(l).to_string())
        .collect()
}

fn allowed(path: &str, allow: &[String]) -> bool {
    allow.iter().any(|a| {
        path.strip_prefix(a.as_str())
            .is_some_and(|r| r.is_empty() || r.starts_with("::"))
    })
}

/// Whether `path` may be used: the prefix rule (`allowed`), and, below the
/// entry that admits it, no name that is a type stepping into one of its
/// inherent associated items, each of which needs an entry of its own.
fn admits(path: &str, allow: &[String], inherent: &Inherent) -> bool {
    if !allowed(path, allow) {
        return false;
    }
    allow.iter().any(|a| {
        let Some(rest) = path
            .strip_prefix(a.as_str())
            .filter(|r| r.is_empty() || r.starts_with("::"))
        else {
            return false;
        };
        let mut owner = a.rsplit("::").next();
        for name in rest.split("::").skip(1) {
            if owner.is_some_and(|o| inherent.has(o, name)) {
                return false;
            }
            owner = Some(name);
        }
        true
    })
}

/// The inherent associated items the core crates declare, by type name.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Inherent {
    items: Vec<(String, String)>,
}

impl Inherent {
    /// Adds the inherent items of every `impl` block in `src`.
    fn add(&mut self, src: &str) {
        self.items.extend(inherent_items(src));
    }

    /// The inherent items of a type named `ty`.
    fn of(&self, ty: &str) -> impl Iterator<Item = &str> {
        self.items
            .iter()
            .filter(move |(t, _)| t == ty)
            .map(|(_, i)| i.as_str())
    }

    /// Whether `item` is an inherent associated item of a type named `ty`.
    fn has(&self, ty: &str, item: &str) -> bool {
        self.items.iter().any(|(t, i)| t == ty && i == item)
    }
}

/// For each allowlist entry, the inherent items of the type it names that no
/// entry admits.
fn withheld(allow: &[String], inherent: &Inherent) -> Vec<(String, Vec<String>)> {
    allow
        .iter()
        .filter_map(|entry| {
            let ty = entry.rsplit("::").next()?;
            let items: Vec<String> = inherent
                .of(ty)
                .filter(|w| !admits(&format!("{entry}::{w}"), allow, inherent))
                .map(str::to_string)
                .collect();
            (!items.is_empty()).then(|| (entry.clone(), items))
        })
        .collect()
}

/// The names a standard-tier crate gives to a listed type that has withheld
/// items: the type's own last segment; every name a `use` item binds its path
/// to (`use nucleus_store::BTree as T;`, a re-export in any module); and, by
/// name and across the crate's files, every name bound to one of those again:
/// a `use` of a re-export (`pub use a::Tree as T2;`), or a type alias whose
/// right side mentions one (`type T = BTree<MemStore>;`).
#[derive(Debug, Default)]
pub struct Aliases {
    names: Vec<(String, Vec<String>)>,
}

impl Aliases {
    /// The names of the type an entry names.
    fn of(&self, entry: &str) -> &[String] {
        self.names
            .iter()
            .find(|(e, _)| e == entry)
            .map_or(&[], |(_, n)| n.as_slice())
    }
}

/// `Aliases` for one crate, whose files are `sources`.
pub fn aliases(sources: &[&str], allow: &[String], inherent: &Inherent) -> Aliases {
    let held = withheld(allow, inherent);
    let entry_of = |path: &str| {
        held.iter()
            .find(|(e, _)| e == path)
            .map(|(e, _)| e.as_str())
    };
    let mut names: Vec<(String, Vec<String>)> = held
        .iter()
        .map(|(e, _)| {
            (
                e.clone(),
                vec![e.rsplit("::").next().unwrap_or_default().to_string()],
            )
        })
        .collect();
    // Every name bound to something other than a listed type's own path, with
    // the names that thing goes by: for a `use` item, the name it imports;
    // for a type alias, every name its right side mentions.
    let mut bindings: Vec<(String, Vec<String>)> = Vec::new();
    for src in sources {
        let t = lex(src);
        let ctx = contexts(&t);
        for i in 0..t.len() {
            if ctx[i] != Ctx::Code {
                continue;
            }
            if t[i].tok.is_kw("use") {
                let leading = usize::from(t.get(i + 1).is_some_and(|x| x.tok == Tok::Colons));
                let mut leaves = Vec::new();
                tree(&t, i + 1 + leading, "", &mut leaves);
                for (path, _, end) in leaves {
                    let path = path.strip_prefix(':').unwrap_or(&path);
                    let imported = path.rsplit("::").next().unwrap_or_default();
                    let local = alias_at(&t, end).unwrap_or(imported);
                    match entry_of(path) {
                        Some(entry) => bind(&mut names, entry, local),
                        None => bindings.push((local.to_string(), vec![imported.to_string()])),
                    }
                }
            } else if t[i].tok.is_kw("type") {
                // `type NAME<…> = …;`
                let mut k = i + 2;
                if t.get(k).is_some_and(|x| x.tok.is_punct('<')) {
                    k = skip_angles(&t, k + 1);
                }
                if !t.get(k).is_some_and(|x| x.tok.is_punct('=')) {
                    continue;
                }
                let Some(x) = t.get(i + 1).and_then(|x| x.tok.name()) else {
                    continue;
                };
                let stop = (k..t.len())
                    .find(|&j| t[j].tok.is_punct(';'))
                    .unwrap_or(t.len());
                let mentioned = t[k + 1..stop]
                    .iter()
                    .filter_map(|x| x.tok.name())
                    .map(str::to_string)
                    .collect();
                bindings.push((x.to_string(), mentioned));
            }
        }
    }
    // A name bound to a name: by name, across the files, until nothing new is bound.
    let mut changed = true;
    while changed {
        changed = false;
        for (local, mentioned) in &bindings {
            for (_, ns) in names.iter_mut() {
                if mentioned.iter().any(|m| ns.contains(m)) && !ns.contains(local) {
                    ns.push(local.clone());
                    changed = true;
                }
            }
        }
    }
    Aliases { names }
}

/// Binds `name` to the type an entry names, once.
fn bind(names: &mut [(String, Vec<String>)], entry: &str, name: &str) {
    if let Some((_, ns)) = names.iter_mut().find(|(e, _)| e == entry)
        && !ns.iter().any(|n| n == name)
    {
        ns.push(name.to_string());
    }
}

/// The name a `use` leaf at `end` is bound to by `as`, when it is.
fn alias_at(t: &[Token], end: usize) -> Option<&str> {
    t.get(end + 1)
        .filter(|x| x.tok.name() == Some("as"))
        .and_then(|_| t.get(end + 2))
        .and_then(|x| x.tok.name())
}

#[derive(Debug, PartialEq, Eq)]
pub struct Violation {
    pub line: usize,
    pub msg: String,
}

/// The lint on the files of one crate, in order: for each, its violations.
/// They are judged together: the names a listed type goes under are read
/// from all of them. Each path is as the caller names the file (relative to
/// the current directory or absolute); the target of an `include!` or
/// `#[path = …]` is judged against it (`target_problem`).
pub fn check_files(
    files: &[(&str, &str)],
    allow: &[String],
    inherent: &Inherent,
) -> Vec<Vec<Violation>> {
    let aliases = aliases(
        &files.iter().map(|(_, src)| *src).collect::<Vec<_>>(),
        allow,
        inherent,
    );
    files
        .iter()
        .map(|(path, src)| {
            let (mut violations, directives) = scan(src, allow, inherent, &aliases);
            for d in directives {
                let what = if d.path_attr { PATH } else { INCLUDE };
                let problem = match d.literal.as_deref() {
                    Some(target) => target_problem(path, Some(target)).map(|why| {
                        format!(
                            "{what} of `{target}` is not allowed in standard-tier code: the lint reads a crate's `.rs` files by path, and this target is {why}"
                        )
                    }),
                    // A target built from anything but a plain string literal cannot be followed.
                    None => Some(format!(
                        "{what} whose target is not a plain string literal is not allowed in standard-tier code: the lint reads a crate's `.rs` files by path, and cannot follow this target"
                    )),
                };
                if let Some(msg) = problem {
                    violations.push(Violation {
                        line: d.line,
                        msg,
                    });
                }
            }
            violations.sort_by_key(|v| v.line);
            violations
        })
        .collect()
}

/// An `include!(…)` or a `#[path = …]` in a scanned file, with the text of
/// its target between the quotes when that is a string literal.
#[derive(Debug, PartialEq, Eq)]
pub struct Directive {
    pub line: usize,
    pub path_attr: bool,
    pub literal: Option<String>,
}

/// Why the target of an `include!` or `#[path = …]` in `file` is not a file
/// this lint reads, or `None` when it is one. It is one when the target is a
/// plain string literal, without escapes, that names an existing regular
/// file ending in `.rs` inside the directory of `file`'s own crate
/// (`crates/<name>/`): the script lists every such file. The path is taken
/// from the directory of `file`, and also from `<that directory>/<file's
/// stem>/`, which is where rustc looks for a module inside an inline module
/// of a file that is not a `mod.rs`. A path with `..` that would leave the
/// crate directory from the directory of `file` is refused whatever lies
/// deeper. A target that cannot be found is refused too: never a guess.
fn target_problem(file: &str, literal: Option<&str>) -> Option<&'static str> {
    // A target that is not a plain string literal cannot be followed.
    let literal = literal?;
    if literal.starts_with('/') {
        return Some("an absolute path");
    }
    if literal.contains('\\') {
        return Some("a path with an escape in it");
    }
    if !literal.ends_with(".rs") {
        return Some("not a `.rs` file");
    }
    let absolute = file.starts_with('/');
    let mut parts: Vec<&str> = file.split('/').filter(|p| !p.is_empty()).collect();
    let unknown = "in a file that is not under crates/<crate>/, so its crate directory is unknown";
    let Some(k) = (0..parts.len().saturating_sub(1)).find(|&k| parts[k] == "crates") else {
        return Some(unknown);
    };
    let Some(stem) = parts.last().and_then(|f| f.strip_suffix(".rs")) else {
        return Some(unknown);
    };
    let depth = k + 2;
    parts.pop();
    // Ok(true): a regular file; Ok(false): no file there; Err: refused.
    let judge = |base: &[&str]| -> Result<bool, &'static str> {
        let mut out = Vec::from(base);
        for p in literal.split('/') {
            match p {
                "" | "." => {}
                ".." => {
                    if out.len() <= depth {
                        return Err("outside the crate's own directory");
                    }
                    out.pop();
                }
                _ => out.push(p),
            }
        }
        let path = out.join("/");
        let path = if absolute { format!("/{path}") } else { path };
        match std::fs::symlink_metadata(&path) {
            Ok(m) if m.file_type().is_symlink() => Err("a symbolic link"),
            Ok(m) if !m.file_type().is_file() => Err("not a regular file"),
            Ok(_) => Ok(true),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(_) => Err("a file that cannot be read"),
        }
    };
    let from_file = match judge(&parts) {
        Ok(found) => found,
        Err(why) => return Some(why),
    };
    let mut from_stem = parts.clone();
    from_stem.push(stem);
    let from_stem = match judge(&from_stem) {
        Ok(found) => found,
        Err(why) => return Some(why),
    };
    if from_file || from_stem {
        None
    } else {
        Some("a file that does not exist")
    }
}

/// The lint on one file that is the whole crate (the unit tests' entry point;
/// `run` judges a crate's files together, through `check_files`).
#[cfg(test)]
pub fn check_with(src: &str, allow: &[String], inherent: &Inherent) -> Vec<Violation> {
    scan(src, allow, inherent, &aliases(&[src], allow, inherent)).0
}

/// The lint without the core crates' sources: the associated-item rule is off.
/// The entry point of the eight original unit tests; the script always passes
/// the sources and goes through `check_files`.
#[cfg(test)]
pub fn check(src: &str, allow: &[String]) -> Vec<Violation> {
    check_with(src, allow, &Inherent::default())
}

/// One file: its violations, and the `include!` and `#[path = …]` it holds.
fn scan(
    src: &str,
    allow: &[String],
    inherent: &Inherent,
    aliases: &Aliases,
) -> (Vec<Violation>, Vec<Directive>) {
    let t = lex(src);
    let ctx = contexts(&t);
    let held = withheld(allow, inherent);
    // The listed types this file names, by their own segment or by another
    // name the crate gives them. A method call on one can only be in a file
    // that names it, so the method form is applied to those alone.
    let mut named = vec![false; held.len()];
    for tok in &t {
        let Some(n) = tok.tok.name() else { continue };
        for (k, (entry, _)) in held.iter().enumerate() {
            if !named[k] && aliases.of(entry).iter().any(|a| a == n) {
                named[k] = true;
            }
        }
    }
    let mut out = Vec::new();
    let mut directives = Vec::new();
    // The last token of every core-rooted path the path rule read whole.
    let mut read: Vec<usize> = Vec::new();
    for i in 0..t.len() {
        let tok = &t[i].tok;
        let next = t.get(i + 1).map(|x| &x.tok);
        let after = |n: usize| t.get(i + n).map(|x| &x.tok);
        let line = t[i].line;
        // `include!(…)`, under its own name or a raw one, wherever it is.
        if tok.name() == Some("include")
            && next == Some(&Tok::Punct('!'))
            && after(2).is_some_and(|x| x.delim().is_some())
        {
            directives.push(Directive {
                line,
                path_attr: false,
                literal: string_at(after(3)),
            });
        }
        // `include` by any other route: imported under another name
        // (`use std::include as inc;`), handed to a macro as an argument
        // (`m!(include)`), defined over. The directive is judged by its
        // target; a name for it would not be seen at all.
        else if tok.name() == Some("include") {
            out.push(Violation {
                line,
                msg: BARE_INCLUDE.to_string(),
            });
        }
        // A macro variable, `$x`.
        let variable = *tok == Tok::Punct('$') && after(1).is_some_and(|x| x.name().is_some());
        // A macro rule that calls a macro named by a variable: `$x!(…)` can be `include!`.
        if variable
            && after(2) == Some(&Tok::Punct('!'))
            && after(3).is_some_and(|x| x.delim().is_some())
        {
            out.push(Violation {
                line,
                msg: VARIABLE_CALL.to_string(),
            });
        }
        // A macro rule that names an attribute by a variable, inside an
        // attribute's brackets: `#[$x = …]`, `cfg_attr(…, $x = …)`. It can be
        // `#[path = …]`, whose name cannot be imported and renamed.
        if variable
            && ctx[i] == Ctx::Attr
            && after(2) == Some(&Tok::Punct('='))
            && after(3) != Some(&Tok::Punct('='))
        {
            out.push(Violation {
                line,
                msg: VARIABLE_ATTR.to_string(),
            });
        }
        // An attribute named `path`, with what follows its name supplied by a
        // macro variable (`#[path $e "hidden.txt"]`, called with `m!(=)`): the
        // `=` is not written next to the name, so the rule below reads nothing.
        if ctx[i] == Ctx::Attr && tok.name() == Some("path") && next == Some(&Tok::Punct('$')) {
            out.push(Violation {
                line,
                msg: PATH_BY_VARIABLE.to_string(),
            });
        }
        // An attribute named by a macro variable, whatever follows the name:
        // one that starts the attribute or follows a `,` inside it, and is not
        // a whole attribute forwarded (`#[$a]`, `cfg_attr(…, $a)`). Its name
        // and its `=` can both be passed (`#[$a $e "…"]`, called with
        // `m!(path, =)`), so the two rules above do not see it.
        if variable
            && ctx[i] == Ctx::Attr
            && after(2) != Some(&Tok::Punct('=')) // the rule above has that one
            && i.checked_sub(1)
                .and_then(|k| t.get(k))
                .is_some_and(|p| p.tok == Tok::Punct('[') || p.tok == Tok::Punct(','))
            && !matches!(
                after(2),
                Some(Tok::Punct(']') | Tok::Punct(')') | Tok::Punct(','))
            )
        {
            out.push(Violation {
                line,
                msg: VARIABLE_ATTR.to_string(),
            });
        }
        // `path =` inside a macro's token trees or an attribute's brackets. `==`
        // is not it: a `matches!` guard (`Foo { path, .. } if path == "x"`) is
        // ordinary code inside a macro's arguments.
        if ctx[i] != Ctx::Code
            && tok.name() == Some("path")
            && next == Some(&Tok::Punct('='))
            && after(2) != Some(&Tok::Punct('='))
        {
            directives.push(Directive {
                line,
                path_attr: true,
                literal: string_at(after(2)),
            });
        }
        // The associated items of a listed type that have no entry of their own.
        let withheld_name = |n: &str| {
            held.iter()
                .find_map(|(_, items)| items.iter().find(|w| w.as_str() == n))
        };
        let name = tok.name();
        // The method form: `.root_page`, matched by name (a receiver's type is not visible here).
        if *tok == Tok::Punct('.')
            && let Some(w) = t
                .get(i + 1)
                .and_then(|x| x.tok.name())
                .and_then(withheld_name)
            && let Some(k) = held
                .iter()
                .enumerate()
                .find(|(k, (_, items))| named[*k] && items.iter().any(|x| x == w))
                .map(|(k, _)| k)
        {
            out.push(Violation {
                line,
                msg: method_msg(&held[k].0, w),
            });
        }
        // The short form: `BTree::open`, `<BTree>::open`, `<nucleus_store::BTree>::open`,
        // `nucleus_store::BTree::<u8>::open`, and the same under another name the crate
        // gives the type (`T::open`). The path rule reports an item itself only when it
        // read the whole path up to it (`nucleus_store::BTree::open`): it stops at the
        // type before a `>` or a turbofish. So `read` tells whether it reached this item,
        // and an item is never reported twice.
        if let Some(k0) = held
            .iter()
            .position(|(e, _)| name.is_some_and(|n| aliases.of(e).iter().any(|a| a == n)))
        {
            let (entry, items) = &held[k0];
            let mut k = i + 1;
            if after(1) == Some(&Tok::Colons) && after(2) == Some(&Tok::Punct('<')) {
                k = skip_angles(&t, i + 3); // a turbofish on the type
            }
            if t.get(k).is_some_and(|x| x.tok == Tok::Punct('>')) {
                k += 1; // the closing angle of a qualified path
            }
            if t.get(k).is_some_and(|x| x.tok == Tok::Colons) && !read.contains(&(k + 1)) {
                match t.get(k + 1).map(|x| &x.tok) {
                    Some(Tok::Star) => out.push(Violation {
                        line,
                        msg: format!(
                            "`{entry}::*` imports the associated items of the listed type `{entry}`, and `{}` is not in the API allowlist (each needs its own entry)",
                            items.first().cloned().unwrap_or_default()
                        ),
                    }),
                    Some(x) => {
                        if let Some(w) = x.name().and_then(|n| items.iter().find(|w| w.as_str() == n)) {
                            out.push(Violation {
                                line,
                                msg: short_msg(entry, w),
                            });
                        }
                    }
                    None => {}
                }
            }
        }
        let Some(name) = name else { continue };
        if !CRATES.contains(&name) {
            continue;
        }
        // `m::nucleus_store` is checked like the crate: `use nucleus_store;` makes
        // `crate::nucleus_store::…` resolve, so a prefix must not exempt a path.
        match next {
            Some(x) if x.name() == Some("as") => out.push(Violation {
                line,
                msg: format!("aliasing `{name}` is not allowed (it hides paths from this lint)"),
            }),
            Some(Tok::Colons) => {
                let mut paths = Vec::new();
                if is_segment(t.get(i + 2).map(|x| &x.tok)) {
                    tree(&t, i + 2, name, &mut paths);
                } else {
                    // `nucleus_store::$x`: a macro variable reads as a glob.
                    paths.push((format!("{name}::*"), line, i));
                }
                read.extend(paths.iter().map(|(_, _, end)| *end));
                for (p, l, _) in paths {
                    report(&p, l, allow, inherent, &held, &mut out);
                }
            }
            _ => {
                if !bare_import(&t, &ctx, i) {
                    out.push(Violation {
                        line,
                        msg: format!(
                            "`{name}` is used as a bare identifier: a core crate name may only be a path root (`{name}::…`) or a plain `use {name};` / `extern crate {name};` item, because a bare name can only be handed to a macro, which hides every path it builds"
                        ),
                    });
                }
            }
        }
    }
    (out, directives)
}

/// The text between the quotes of a string-literal token.
fn string_at(tok: Option<&Tok>) -> Option<String> {
    match tok {
        Some(Tok::Str(s)) => Some(s.clone()),
        _ => None,
    }
}

fn associated(entry: &str, w: &str) -> String {
    format!("`{w}` is an associated item of the listed type `{entry}`; each needs its own entry")
}

fn short_msg(entry: &str, w: &str) -> String {
    format!(
        "`{}::{w}` is `{entry}::{w}`, which is not in the API allowlist ({})",
        entry.rsplit("::").next().unwrap_or_default(),
        associated(entry, w)
    )
}

fn method_msg(entry: &str, w: &str) -> String {
    format!(
        "method `{w}` of the listed type `{entry}` is not in the API allowlist (a syntactic lint cannot see a receiver's type, so a withheld name is refused after a dot in every file that names the type or one of its names)"
    )
}

/// Judges one path of a core-rooted use tree against the allowlist.
fn report(
    p: &str,
    line: usize,
    allow: &[String],
    inherent: &Inherent,
    held: &[(String, Vec<String>)],
    out: &mut Vec<Violation>,
) {
    if let Some((entry, items)) = p
        .strip_suffix("::*")
        .and_then(|owner| held.iter().find(|(e, _)| e == owner))
    {
        out.push(Violation {
            line,
            msg: format!(
                "`{p}` imports the associated items of the listed type `{entry}`, and `{}` is not in the API allowlist (each needs its own entry)",
                items.first().cloned().unwrap_or_default()
            ),
        });
        return;
    }
    if admits(p, allow, inherent) {
        return;
    }
    let step = held.iter().find_map(|(e, items)| {
        let w = p.strip_prefix(e.as_str())?.strip_prefix("::")?;
        (!w.is_empty() && !w.contains("::"))
            .then(|| items.iter().find(|i| i.as_str() == w))
            .flatten()
            .map(|w| (e.as_str(), w.as_str()))
    });
    let msg = match step {
        Some((entry, w)) => format!(
            "`{p}` is not in the API allowlist ({})",
            associated(entry, w)
        ),
        None => format!("`{p}` is not in the API allowlist"),
    };
    out.push(Violation { line, msg });
}

/// Whether the core crate name at `i` is a plain root import: `use nucleus_store;`,
/// `use ::nucleus_store;` or `extern crate nucleus_store;` (each optionally
/// `pub`), with the keyword a real one. Inside a macro's token trees or an
/// attribute, `use` is a token a macro can match (`via!(use nucleus_store)`).
fn bare_import(t: &[Token], ctx: &[Ctx], i: usize) -> bool {
    let tok = |k: usize| t.get(k).map(|x| &x.tok);
    let code = |k: usize| t.get(k).is_some_and(|_| ctx[k] == Ctx::Code);
    let kw = |k: usize, w: &str| tok(k).is_some_and(|x| x.is_kw(w));
    let before = |n: usize| i.checked_sub(n);
    ctx[i] == Ctx::Code
        && before(1).is_some_and(|k| {
            code(k)
                && (kw(k, "use")
                    || (tok(k) == Some(&Tok::Colons)
                        && before(2).is_some_and(|j| code(j) && kw(j, "use")))
                    || (kw(k, "crate") && before(2).is_some_and(|j| code(j) && kw(j, "extern"))))
        })
}

/// Expands the path or use tree at `i` under `prefix`; returns the next index.
/// Each leaf is (path, line, the index of the token the path ends at).
fn tree(t: &[Token], i: usize, prefix: &str, out: &mut Vec<(String, usize, usize)>) -> usize {
    let Some(tok) = t.get(i) else { return i };
    match &tok.tok {
        Tok::Star => {
            out.push((format!("{prefix}::*"), tok.line, i));
            i + 1
        }
        Tok::Open => {
            let mut j = i + 1;
            loop {
                match t.get(j).map(|x| &x.tok) {
                    None => return j,
                    Some(Tok::Close) => return j + 1,
                    Some(Tok::Ident(s)) if s == "self" => {
                        out.push((prefix.to_string(), t[j].line, j));
                        j = skip_alias(t, j + 1);
                    }
                    Some(_) => {
                        let k = tree(t, j, prefix, out);
                        j = if k == j { j + 1 } else { k };
                    }
                }
            }
        }
        Tok::Ident(s) | Tok::Raw(s) => {
            let path = format!("{prefix}::{s}");
            let more = t.get(i + 1).map(|x| &x.tok) == Some(&Tok::Colons)
                && is_segment(t.get(i + 2).map(|x| &x.tok));
            if more {
                tree(t, i + 2, &path, out)
            } else if macro_segment(t, i) {
                // `page::$x`: the rest of the path is a macro variable, which reads as a glob.
                out.push((format!("{path}::*"), tok.line, i));
                i + 1
            } else {
                out.push((path, tok.line, i));
                skip_alias(t, i + 1)
            }
        }
        _ => i,
    }
}

/// Whether the token can be a path segment or use tree below `::`.
fn is_segment(tok: Option<&Tok>) -> bool {
    matches!(
        tok,
        Some(Tok::Ident(_) | Tok::Raw(_) | Tok::Open | Tok::Star)
    )
}

/// Whether the name at `i` is followed by `::` and then by a token that is
/// neither a segment nor a turbofish: a macro variable (`$x`).
fn macro_segment(t: &[Token], i: usize) -> bool {
    t.get(i + 1).is_some_and(|x| x.tok == Tok::Colons)
        && t.get(i + 2)
            .is_some_and(|x| !is_segment(Some(&x.tok)) && x.tok != Tok::Punct('<'))
}

fn skip_alias(t: &[Token], i: usize) -> usize {
    match t.get(i).map(|x| &x.tok) {
        Some(x) if x.name() == Some("as") => i + 2,
        _ => i,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Tok {
    Ident(String),
    /// A raw identifier, `r#name`: a name, never a keyword.
    Raw(String),
    Colons,
    Open,
    Close,
    Star,
    /// One punctuation character that is none of the above.
    Punct(char),
    /// A string literal: its text between the quotes, as written (escapes
    /// are not decoded).
    Str(String),
    /// A char literal, a number, or anything else without a role here.
    Other,
}

impl Tok {
    /// The name of an identifier, raw or not.
    fn name(&self) -> Option<&str> {
        match self {
            Tok::Ident(s) | Tok::Raw(s) => Some(s),
            _ => None,
        }
    }

    /// Whether this is the keyword `kw`: a raw identifier is never a keyword.
    fn is_kw(&self, kw: &str) -> bool {
        matches!(self, Tok::Ident(s) if s == kw)
    }

    fn is_punct(&self, ch: char) -> bool {
        matches!(self, Tok::Punct(c) if *c == ch)
    }

    /// The delimiter a token opens, or the one it closes (the opening character).
    fn delim(&self) -> Option<(char, bool)> {
        match self {
            Tok::Open => Some(('{', true)),
            Tok::Close => Some(('{', false)),
            Tok::Punct('(') => Some(('(', true)),
            Tok::Punct(')') => Some(('(', false)),
            Tok::Punct('[') => Some(('[', true)),
            Tok::Punct(']') => Some(('[', false)),
            _ => None,
        }
    }
}

#[derive(Debug)]
struct Token {
    tok: Tok,
    line: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ctx {
    /// Ordinary code: an item here is the item it reads as.
    Code,
    /// Inside a macro's token trees (the arguments of an invocation, or the
    /// rules of `macro_rules!`). `use` and `path` here are tokens a macro can
    /// match or build.
    Tree,
    /// Inside an attribute's brackets (`#[…]`, `#![…]`).
    Attr,
}

/// For each token, where it sits (see `Ctx`).
fn contexts(t: &[Token]) -> Vec<Ctx> {
    let mut out = vec![Ctx::Code; t.len()];
    // Every unclosed delimiter, and the kind of group it opened.
    let mut open: Vec<(char, Ctx)> = Vec::new();
    for i in 0..t.len() {
        let inside = open.last().map(|s| s.1);
        out[i] = inside.unwrap_or(Ctx::Code);
        if let Some((d, true)) = t[i].tok.delim() {
            // A group is what it opens, or else what it sits in.
            open.push((d, group_kind(t, i).or(inside).unwrap_or(Ctx::Code)));
        } else if let Some((d, false)) = t[i].tok.delim() {
            // Delimiters are balanced in valid Rust; a stray close pops nothing.
            if let Some(k) = open.iter().rposition(|s| s.0 == d) {
                open.truncate(k);
            }
        }
    }
    out
}

/// The kind of group the delimiter opening at `i` opens: an attribute's
/// brackets, or a macro's token trees; `None` for an ordinary block, list or
/// tuple.
fn group_kind(t: &[Token], i: usize) -> Option<Ctx> {
    let tok = |k: usize| {
        t.get(i.checked_sub(k).unwrap_or(usize::MAX))
            .map(|x| &x.tok)
    };
    let punct = |k: usize, c: char| tok(k).is_some_and(|x| x.is_punct(c));
    let names_a_macro = |k: usize| match tok(k) {
        Some(Tok::Raw(_)) => true,
        Some(Tok::Ident(s)) => !KEYWORDS.contains(&s.as_str()),
        _ => false,
    };
    // An attribute, `#[` or `#![`, wherever it is.
    if punct(1, '#') || (punct(1, '!') && punct(2, '#')) {
        return Some(Ctx::Attr);
    }
    // An invocation, `name!(…)`, `name![…]`, `name!{…}`.
    if punct(1, '!') {
        return names_a_macro(2).then_some(Ctx::Tree);
    }
    // A definition, `macro_rules! name {…}`.
    (names_a_macro(1) && punct(2, '!') && tok(3).is_some_and(|x| x.is_kw("macro_rules")))
        .then_some(Ctx::Tree)
}

/// The `pub fn` and `pub const` items of every inherent `impl` block in `src`,
/// as (type name, item name). The type is the last segment of the `impl`'s
/// self type, so every `impl` of a type counts, in any file and with any
/// generic parameters. A block with `for` is a trait impl and is skipped: a
/// trait's methods come with the trait. Items without a plain `pub` are not
/// reachable from another crate and are skipped. Impl blocks a macro
/// generates are not seen.
pub fn inherent_items(src: &str) -> Vec<(String, String)> {
    let t = lex(src);
    let mut out = Vec::new();
    let mut i = 0;
    while i < t.len() {
        if t[i].tok.is_kw("impl") && !is_arrow_before(&t, i) {
            i = impl_block(&t, i + 1, &mut out);
        } else {
            i += 1;
        }
    }
    out
}

/// Whether the tokens before `i` are `->`: `-> impl Trait { … }` is a return
/// type whose block is the function's body, not an impl block.
fn is_arrow_before(t: &[Token], i: usize) -> bool {
    i >= 2 && t[i - 1].tok.is_punct('>') && t[i - 2].tok.is_punct('-')
}

/// One `impl` block, from just after `impl`; returns the index after it.
fn impl_block(t: &[Token], mut i: usize, out: &mut Vec<(String, String)>) -> usize {
    // Generic parameters, then the self type's path.
    if t.get(i).is_some_and(|x| x.tok.is_punct('<')) {
        i = skip_angles(t, i + 1);
    }
    let mut ty: Option<&str> = None;
    while let Some(n) = t.get(i).and_then(|x| x.tok.name()) {
        ty = Some(n);
        i += 1;
        if t.get(i).is_some_and(|x| x.tok == Tok::Colons) {
            i += 1;
        } else {
            break;
        }
    }
    let Some(ty) = ty else { return skip_impl(t, i) };
    // Generic arguments on the self type.
    if t.get(i).is_some_and(|x| x.tok.is_punct('<')) {
        i = skip_angles(t, i + 1);
    }
    match t.get(i).map(|x| &x.tok) {
        Some(x) if x.is_kw("for") => return skip_impl(t, i),
        Some(x) if x.is_kw("where") => i = body_start(t, i + 1),
        Some(Tok::Open) => {}
        _ => return skip_impl(t, i),
    }
    // The body: items at its top level only (a method's own items sit deeper).
    let mut depth = 1usize;
    i += 1;
    while i < t.len() && depth > 0 {
        match t[i].tok {
            Tok::Open => depth += 1,
            Tok::Close => depth -= 1,
            _ => {}
        }
        if depth == 1 && t[i].tok.is_kw("pub") {
            i = pub_item(t, i + 1, ty, out);
        } else {
            i += 1;
        }
    }
    i
}

/// One item after `pub`, at `i`; records a `fn` or a `const` by name and
/// returns the index after the name. `pub(crate)` and its like, and anything
/// else, are skipped without a record.
fn pub_item(t: &[Token], mut i: usize, ty: &str, out: &mut Vec<(String, String)>) -> usize {
    let mut record = |i: usize| {
        if let Some(n) = t.get(i).and_then(|x| x.tok.name()) {
            out.push((ty.to_string(), n.to_string()));
        }
    };
    loop {
        match t.get(i).map(|x| &x.tok) {
            Some(x) if x.is_kw("async") || x.is_kw("unsafe") => i += 1,
            Some(x) if x.is_kw("extern") => i += 2, // `extern "C" fn`
            Some(x) if x.is_kw("const") => {
                if t.get(i + 1).is_some_and(|x| x.tok.is_kw("fn")) {
                    i += 1; // `const fn`
                } else {
                    record(i + 1);
                    return i + 2;
                }
            }
            Some(x) if x.is_kw("fn") => {
                record(i + 1);
                return i + 2;
            }
            _ => return i,
        }
    }
}

/// The index of the block that follows a `where` clause: the first `{` outside
/// every `(`…`)` and `[…]` group of the clause, or the end of the tokens.
fn body_start(t: &[Token], mut i: usize) -> usize {
    let mut nest = 0usize;
    while i < t.len() {
        match &t[i].tok {
            Tok::Punct('(') | Tok::Punct('[') => nest += 1,
            Tok::Punct(')') | Tok::Punct(']') => nest = nest.saturating_sub(1),
            Tok::Open if nest == 0 => return i,
            _ => {}
        }
        i += 1;
    }
    i
}

/// Skips an impl this reader does not follow: past its block, or its `;`.
fn skip_impl(t: &[Token], mut i: usize) -> usize {
    while i < t.len() && t[i].tok != Tok::Open && !t[i].tok.is_punct(';') {
        i += 1;
    }
    if i < t.len() && t[i].tok == Tok::Open {
        skip_block(t, i + 1)
    } else {
        i + 1
    }
}

/// Just past the block that opens at `i - 1`.
fn skip_block(t: &[Token], mut i: usize) -> usize {
    let mut depth = 1usize;
    while i < t.len() && depth > 0 {
        match t[i].tok {
            Tok::Open => depth += 1,
            Tok::Close => depth -= 1,
            _ => {}
        }
        i += 1;
    }
    i
}

/// Just past the `>` that closes the `<` before `i`. `->` and `=>` are not closes.
fn skip_angles(t: &[Token], mut i: usize) -> usize {
    let mut depth = 1usize;
    while i < t.len() {
        let before = i.saturating_sub(1);
        match &t[i].tok {
            Tok::Punct('<') => depth += 1,
            Tok::Punct('>') if !t[before].tok.is_punct('-') && !t[before].tok.is_punct('=') => {
                depth -= 1;
                if depth == 0 {
                    return i + 1;
                }
            }
            _ => {}
        }
        i += 1;
    }
    i
}

/// Just enough of a Rust lexer to find paths: comments, string/char literals
/// (incl. raw and byte forms), lifetimes and raw identifiers are handled.
fn lex(src: &str) -> Vec<Token> {
    let c: Vec<char> = src.chars().collect();
    let mut out = Vec::new();
    let mut line = 1;
    let mut i = 0;
    while i < c.len() {
        let ch = c[i];
        let next = c.get(i + 1).copied();
        let tok = match ch {
            '\n' => {
                line += 1;
                i += 1;
                continue;
            }
            _ if ch.is_whitespace() => {
                i += 1;
                continue;
            }
            '/' if next == Some('/') => {
                while i < c.len() && c[i] != '\n' {
                    i += 1;
                }
                continue;
            }
            '/' if next == Some('*') => {
                i = block_comment(&c, i + 2, &mut line);
                continue;
            }
            '"' => {
                let end = string(&c, i + 1, &mut line);
                let tok = Tok::Str(c[i + 1..end.saturating_sub(1)].iter().collect());
                i = end;
                tok
            }
            '\'' => {
                i = quote(&c, i);
                Tok::Other
            }
            ':' if next == Some(':') => {
                i += 2;
                Tok::Colons
            }
            '{' | '}' | '*' => {
                i += 1;
                match ch {
                    '{' => Tok::Open,
                    '}' => Tok::Close,
                    _ => Tok::Star,
                }
            }
            _ if ch.is_ascii_digit() => {
                while i < c.len() && (c[i] == '_' || c[i].is_alphanumeric()) {
                    i += 1;
                }
                Tok::Other
            }
            _ if ch == '_' || ch.is_alphabetic() => {
                let start = i;
                while i < c.len() && (c[i] == '_' || c[i].is_alphanumeric()) {
                    i += 1;
                }
                let word: String = c[start..i].iter().collect();
                match (word.as_str(), c.get(i)) {
                    ("b" | "c", Some('"')) => {
                        let end = string(&c, i + 1, &mut line);
                        let tok = Tok::Str(c[i + 1..end.saturating_sub(1)].iter().collect());
                        i = end;
                        tok
                    }
                    ("r" | "br" | "cr", Some('"' | '#')) => {
                        let mut j = i;
                        while c.get(j) == Some(&'#') {
                            j += 1;
                        }
                        if c.get(j) == Some(&'"') {
                            let hashes = j - i;
                            let end = raw_string(&c, j + 1, hashes, &mut line);
                            let tok =
                                Tok::Str(c[j + 1..end.saturating_sub(hashes + 1)].iter().collect());
                            i = end;
                            tok
                        } else if word == "r"
                            && j - i == 1
                            && c.get(j).is_some_and(|k| *k == '_' || k.is_alphabetic())
                        {
                            // Raw identifier `r#name`: one token, a name that is never a keyword.
                            i = j;
                            let start = i;
                            while i < c.len() && (c[i] == '_' || c[i].is_alphanumeric()) {
                                i += 1;
                            }
                            Tok::Raw(c[start..i].iter().collect())
                        } else if word == "r" && j - i == 1 {
                            // Raw identifier (card A-1a): lex `name` next.
                            i = j;
                            continue;
                        } else {
                            Tok::Ident(word)
                        }
                    }
                    _ => Tok::Ident(word),
                }
            }
            _ if ch.is_ascii_punctuation() => {
                i += 1;
                Tok::Punct(ch)
            }
            _ => {
                i += 1;
                Tok::Other
            }
        };
        out.push(Token { tok, line });
    }
    out
}

fn block_comment(c: &[char], mut i: usize, line: &mut usize) -> usize {
    let mut depth = 1;
    while i < c.len() && depth > 0 {
        match (c[i], c.get(i + 1)) {
            ('/', Some('*')) => {
                depth += 1;
                i += 2;
            }
            ('*', Some('/')) => {
                depth -= 1;
                i += 2;
            }
            ('\n', _) => {
                *line += 1;
                i += 1;
            }
            _ => i += 1,
        }
    }
    i
}

/// From just after the opening quote; returns the index after the closing one.
fn string(c: &[char], mut i: usize, line: &mut usize) -> usize {
    while i < c.len() {
        match c[i] {
            '\\' => {
                if c.get(i + 1) == Some(&'\n') {
                    *line += 1;
                }
                i += 2;
            }
            '"' => return i + 1,
            '\n' => {
                *line += 1;
                i += 1;
            }
            _ => i += 1,
        }
    }
    i
}

fn raw_string(c: &[char], mut i: usize, hashes: usize, line: &mut usize) -> usize {
    while i < c.len() {
        if c[i] == '"' && (1..=hashes).all(|k| c.get(i + k) == Some(&'#')) {
            return i + 1 + hashes;
        }
        if c[i] == '\n' {
            *line += 1;
        }
        i += 1;
    }
    i
}

/// At a `'`: skips a char literal, or just the quote of a lifetime or label.
fn quote(c: &[char], i: usize) -> usize {
    if c.get(i + 1) == Some(&'\\') {
        let mut j = i + 3;
        while j < c.len() && c[j] != '\'' {
            j += 1;
        }
        return j + 1;
    }
    if c.get(i + 2) == Some(&'\'') {
        return i + 3;
    }
    i + 1
}

#[cfg(test)]
mod tests {
    use super::*;

    fn allow() -> Vec<String> {
        parse_allowlist(
            "# c\nnucleus_txn::Ts\nnucleus_store::KvError  # trailing\nnucleus_txn::visibility::Read::*\n",
        )
    }

    fn paths(src: &str) -> Vec<String> {
        check(src, &allow())
            .into_iter()
            .map(|v| v.msg.split('`').nth(1).unwrap_or_default().to_string())
            .collect()
    }

    #[test]
    fn allowlist_parsing_and_prefix_rule() {
        let a = allow();
        assert_eq!(
            a,
            [
                "nucleus_txn::Ts",
                "nucleus_store::KvError",
                "nucleus_txn::visibility::Read"
            ]
        );
        assert!(allowed("nucleus_txn::Ts", &a));
        assert!(allowed("nucleus_txn::Ts::ZERO", &a));
        assert!(!allowed("nucleus_txn::TsX", &a));
        assert!(!allowed("nucleus_txn::visibility", &a));
        assert!(!allowed("nucleus_txn::*", &a));
    }

    #[test]
    fn qualified_paths() {
        let src = "fn f() -> nucleus_store::Result<()> { let t = nucleus_txn::Ts::ZERO; nucleus_store::Batch::default(); }";
        assert_eq!(
            paths(src),
            ["nucleus_store::Result", "nucleus_store::Batch::default"]
        );
    }

    #[test]
    fn use_trees_expand() {
        let src = "use nucleus_txn::{Ts, visibility::{Read, read as r, self}, Intent as I};\n\
                   use nucleus_store::{KvError, Op::*};";
        assert_eq!(
            paths(src),
            [
                "nucleus_txn::visibility::read",
                "nucleus_txn::visibility",
                "nucleus_txn::Intent",
                "nucleus_store::Op::*"
            ]
        );
    }

    #[test]
    fn globs_need_the_parent_allowlisted() {
        assert_eq!(paths("use nucleus_txn::*;"), ["nucleus_txn::*"]);
        assert!(paths("use nucleus_txn::visibility::Read::*;").is_empty());
    }

    #[test]
    fn crate_aliases_rejected() {
        let src = "use nucleus_store as kv;\nextern crate nucleus_txn as t;\nuse nucleus_txn::{self as tx};";
        let v = check(src, &allow());
        assert_eq!(v.len(), 3);
        assert_eq!(v.iter().map(|v| v.line).collect::<Vec<_>>(), [1, 2, 3]);
        assert!(v[0].msg.contains("aliasing"));
        assert_eq!(
            paths("use nucleus_store;\nextern crate nucleus_txn;"),
            Vec::<String>::new()
        );
    }

    #[test]
    fn leading_colons_and_reexported_roots() {
        assert_eq!(
            paths("let x = ::nucleus_store::Op::Delete(k);"),
            ["nucleus_store::Op::Delete"]
        );
        assert_eq!(
            paths("use ::nucleus_store::Batch;"),
            ["nucleus_store::Batch"]
        );
        // `pub use nucleus_store;` in `shim` must not launder later paths.
        assert_eq!(
            paths(
                "mod shim { pub use nucleus_store; }\nuse crate::shim::nucleus_store::Batch;\nself::nucleus_store::Op; super::nucleus_txn::Ts;"
            ),
            ["nucleus_store::Batch", "nucleus_store::Op"]
        );
        assert_eq!(
            paths("use crate::{nucleus_store::Snapshot};"),
            ["nucleus_store::Snapshot"]
        );
        assert_eq!(check("use crate::nucleus_store as k;", &allow()).len(), 1);
    }

    #[test]
    fn comments_strings_lifetimes_skipped() {
        let src = r####"
            // nucleus_store::Batch
            /* nucleus_store::Op /* nested */ nucleus_store::Op */
            const S: &str = "nucleus_store::Op \" nucleus_store::Op";
            const R: &str = r#"nucleus_store::Op " nucleus_store::Op"#;
            const B: &[u8] = br##"nucleus_store::Op"##;
            fn f<'a>(x: &'a str) -> char { let q = '"'; let e = '\''; let b = b'{'; 'l: loop { break 'l; } }
            fn r#match() { nucleus_store::Snapshot; }
        "####;
        let v = check(src, &allow());
        assert_eq!(v.len(), 1);
        assert_eq!(v[0].line, 8);
        assert!(v[0].msg.contains("nucleus_store::Snapshot"));
    }

    #[test]
    fn turbofish_stops_the_path() {
        assert_eq!(
            paths("nucleus_store::Op::<u8>::new()"),
            ["nucleus_store::Op"]
        );
        assert!(paths("nucleus_txn::Ts::<>::default").is_empty());
    }

    // --- card A-1a-B-F2 -----------------------------------------------------

    #[test]
    fn raw_identifiers_are_names_never_keywords() {
        // A raw identifier reads as its name, as it did before it got a token of
        // its own, and a path is reported without `r#`: an entry never has it.
        assert_eq!(paths("use r#nucleus_store::page;"), ["nucleus_store::page"]);
        assert_eq!(paths("use nucleus_store::r#type;"), ["nucleus_store::type"]);
        assert_eq!(
            paths("use nucleus_store::{r#mod, r#fn};"),
            ["nucleus_store::mod", "nucleus_store::fn"]
        );
        assert!(
            check("use nucleus_store as r#as;", &allow())[0]
                .msg
                .contains("aliasing")
        );
        assert!(check("use nucleus_store::KvError as r#as;", &allow()).is_empty());
    }

    /// The fake core crate the self-test of scripts/check-api-surface.sh uses.
    const CORE: &str = "
        pub struct BTree { root: u64 }
        pub struct TreeStats { pub height: u32 }
        impl BTree {
            pub fn new() -> Self { Self { root: 0 } }
            pub fn open(root: u64) -> Self { Self { root } }
            pub const CAP: usize = 16;
            pub async fn load() -> u64 { 0 }
            pub unsafe fn raw() {}
            pub const fn cfn() -> u64 { 1 }
            pub(crate) fn hidden() {}
            fn private() {}
            pub fn root_page(&self) -> u64 { fn nested() -> u64 { 9 } self.root + nested() }
        }
        impl core::fmt::Debug for BTree {
            fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result { Ok(()) }
        }
        impl<S> Iterator for TreeStats where TreeStats: Sized {
            type Item = u32;
            fn next(&mut self) -> Option<u32> { None }
        }
        impl TreeStats { pub fn height(&self) -> u32 { self.height } }
    ";

    fn core() -> Inherent {
        let mut inherent = Inherent::default();
        inherent.add(CORE);
        inherent
    }

    fn list(entries: &[&str]) -> Vec<String> {
        entries.iter().map(|e| e.to_string()).collect()
    }

    #[test]
    fn inherent_items_reads_pub_fn_and_const_of_inherent_impls() {
        assert_eq!(
            inherent_items(CORE),
            [
                ("BTree", "new"),
                ("BTree", "open"),
                ("BTree", "CAP"),
                ("BTree", "load"),
                ("BTree", "raw"),
                ("BTree", "cfn"),
                ("BTree", "root_page"),
                ("TreeStats", "height"),
            ]
            .map(|(t, i)| (t.to_string(), i.to_string()))
        );
    }

    #[test]
    fn inherent_items_follows_the_impl_shapes_of_the_real_crates() {
        assert_eq!(
            inherent_items(
                "impl<H: File> Pool<H> where H: File { pub fn new(f: H) -> Self { loop {} } pub fn with(p: H, c: u8) -> Self {} }"
            ),
            [("Pool", "new"), ("Pool", "with")].map(|(t, i)| (t.to_string(), i.to_string()))
        );
        assert_eq!(
            inherent_items(
                "impl<'a, 'p, H: File, P: Primitives> Hold<'a, 'p, H, P> { pub fn mark(&mut self) {} }"
            ),
            [("Hold", "mark")].map(|(t, i)| (t.to_string(), i.to_string()))
        );
        assert_eq!(
            inherent_items(
                "impl<T: Fn() -> u8, U, const N: usize> Foo<T, U, N> { pub const K: [u8; N] = [0; N]; }"
            ),
            [("Foo", "K")].map(|(t, i)| (t.to_string(), i.to_string()))
        );
        // Trait impls, negative impls and return-position `impl Trait` are not inherent blocks.
        assert!(inherent_items("impl<H: File, P: Primitives, const FREESET: bool> Drop for FireOnDrop<'_, H, P, FREESET> { fn drop(&mut self) { pub(crate) struct S; } }").is_empty());
        assert!(inherent_items("impl<H: File, P: Primitives> core::fmt::Debug for GateHold<'_, H, P> { fn fmt(&self) {} }").is_empty());
        assert!(
            inherent_items("impl<H: File, P: Primitives> Copy for Hold<'_, '_, H, P> {}")
                .is_empty()
        );
        assert!(
            inherent_items(
                "impl !Send for X; impl<T> From<X> for Y<T> where T: Sized { pub fn f() {} }"
            )
            .is_empty()
        );
        assert!(
            inherent_items(
                "fn f() -> impl Iterator<Item = u8> { pub fn g() {} std::iter::empty() }"
            )
            .is_empty()
        );
    }

    #[test]
    fn a_listed_type_does_not_admit_its_associated_items() {
        let inherent = core();
        let both = list(&[
            "nucleus_store::BTree",
            "nucleus_store::BTree::open",
            "nucleus_store::page",
        ]);
        for p in [
            "nucleus_store::BTree",
            "nucleus_store::BTree::open",
            "nucleus_store::page::MAX_KEY",
        ] {
            assert!(admits(p, &both, &inherent), "{p}");
        }
        let tree_only = list(&["nucleus_store::BTree"]);
        for p in [
            "nucleus_store::BTree::open",
            "nucleus_store::BTree::root_page",
        ] {
            assert!(allowed(p, &tree_only), "the prefix rule alone allows {p}");
            assert!(!admits(p, &tree_only, &inherent), "{p}");
        }
        assert!(admits("nucleus_store::BTree", &tree_only, &inherent));
        // A crate-root entry withholds them too; a variant and a module below an entry do not.
        assert!(!admits(
            "nucleus_store::BTree::open",
            &list(&["nucleus_store"]),
            &inherent
        ));
        assert!(admits(
            "nucleus_txn::visibility::Read::Committed",
            &list(&["nucleus_txn::visibility::Read"]),
            &inherent
        ));
        assert!(admits(
            "nucleus_store::page::MAX_KEY",
            &list(&["nucleus_store::page"]),
            &inherent
        ));
        // Without the core sources the rule is off: `admits` is `allowed`.
        for p in [
            "nucleus_store::BTree",
            "nucleus_store::BTree::open",
            "nucleus_store::BTreeX",
        ] {
            assert_eq!(
                admits(p, &tree_only, &Inherent::default()),
                allowed(p, &tree_only),
                "{p}"
            );
        }
    }

    #[test]
    fn associated_items_need_their_own_entry_in_every_path_form() {
        let inherent = core();
        let a = list(&["nucleus_store::BTree"]);
        let msgs = |src: &str| {
            check_with(src, &a, &inherent)
                .into_iter()
                .map(|v| v.msg)
                .collect::<Vec<_>>()
        };
        // The long form.
        assert_eq!(
            msgs("pub fn f() -> BTree { nucleus_store::BTree::open(1) }"),
            ["`nucleus_store::BTree::open` is not in the API allowlist (`open` is an associated item of the listed type `nucleus_store::BTree`; each needs its own entry)".to_string()]
        );
        // The short form, through an import, a re-export, and qualified.
        for src in [
            "use nucleus_store::BTree;\npub fn f() -> BTree { BTree::open(1) }",
            "pub fn f(t: crate::shim::BTree) -> u64 { crate::shim::BTree::CAP }",
            "pub fn f() -> core::BTree { <core::BTree>::open(1) }",
        ] {
            let m = msgs(src);
            assert!(
                m.iter()
                    .any(|m| m.contains("is not in the API allowlist (`")
                        && m.contains("associated item of the listed type `nucleus_store::BTree`")),
                "{src}: {m:?}"
            );
        }
        // The path rule stops at the type before a `>` or a turbofish, so the
        // full path inside the brackets does not make these long forms.
        for (src, item) in [
            ("pub fn f() -> usize { <nucleus_store::BTree>::CAP }", "CAP"),
            (
                "pub fn f() -> usize { nucleus_store::BTree::<u8>::CAP }",
                "CAP",
            ),
            (
                "pub fn f() -> BTree { <nucleus_store::BTree>::open(1) }",
                "open",
            ),
            (
                "pub fn f() -> BTree { nucleus_store::BTree::<u8>::open(1) }",
                "open",
            ),
        ] {
            let m = msgs(src);
            assert_eq!(m.len(), 1, "{src}: {m:?}");
            assert!(
                m[0].contains(&format!(
                    "`{item}` is an associated item of the listed type `nucleus_store::BTree`"
                )),
                "{src}: {m:?}"
            );
        }
        // An item the path rule did read is reported once, whatever the use tree.
        assert_eq!(msgs("use nucleus_store::BTree::open;").len(), 1);
        assert_eq!(msgs("use nucleus_store::{BTree::open};").len(), 1);
        // The method form, by name after a dot.
        assert_eq!(
            msgs("pub fn f(t: &nucleus_store::BTree) -> u64 { t.root_page() }"),
            ["method `root_page` of the listed type `nucleus_store::BTree` is not in the API allowlist (a syntactic lint cannot see a receiver's type, so a withheld name is refused after a dot in every file that names the type or one of its names)".to_string()]
        );
    }

    #[test]
    fn a_listed_type_is_followed_under_the_names_the_crate_gives_it() {
        let inherent = core();
        let a = list(&["nucleus_store::BTree"]);
        // Another name for the type: `use … as`, a `type` alias, a re-export in
        // another module, and a glob under it.
        for (src, names_it) in [
            (
                "use nucleus_store::BTree as T;\npub fn f() -> T { T::open(1) }",
                "associated item of the listed type `nucleus_store::BTree`",
            ),
            (
                "use nucleus_store::{BTree as T};\npub fn f() -> usize { <T>::CAP }",
                "associated item of the listed type `nucleus_store::BTree`",
            ),
            (
                "type T = nucleus_store::BTree;\npub fn f() -> T { T::open(1) }",
                "associated item of the listed type `nucleus_store::BTree`",
            ),
            (
                "use nucleus_store::BTree;\ntype T = BTree;\npub fn f() -> T { T::open(1) }",
                "associated item of the listed type `nucleus_store::BTree`",
            ),
            (
                "type T<S> = nucleus_store::BTree<S>;\npub fn f() -> T<u8> { T::<u8>::open(1) }",
                "associated item of the listed type `nucleus_store::BTree`",
            ),
            (
                "mod shim { pub use nucleus_store::BTree as Tree; }\npub fn f() -> usize { shim::Tree::CAP }",
                "associated item of the listed type `nucleus_store::BTree`",
            ),
            (
                "use nucleus_store::BTree as T;\npub fn f() { let _ = T::*; }",
                "imports the associated items of the listed type `nucleus_store::BTree`",
            ),
        ] {
            let m = check_with(src, &a, &inherent);
            assert_eq!(m.len(), 1, "{src}: {m:?}");
            assert!(m[0].msg.contains(names_it), "{src}: {:?}", m[0].msg);
        }
        // Across files: the name is read where it is bound and refused where it
        // is used, through a re-export of a re-export.
        let lib = "mod a;\npub use a::Tree as T2;\n";
        let a_mod = "pub use nucleus_store::BTree as Tree;\n";
        let other = "pub fn f() -> crate::T2 { crate::T2::open(1) }";
        let v = check_files(
            &[
                ("crates/zz/src/lib.rs", lib),
                ("crates/zz/src/a.rs", a_mod),
                ("crates/zz/src/other.rs", other),
            ],
            &a,
            &inherent,
        );
        assert!(v[0].is_empty() && v[1].is_empty(), "{v:?}");
        assert_eq!(v[2].len(), 1);
        assert!(
            v[2][0]
                .msg
                .contains("associated item of the listed type `nucleus_store::BTree`")
        );
        // The crate's own files, judged one by one, see none of it: a listed
        // type's own segment is a name everywhere.
        assert_eq!(check_with(other, &a, &inherent).len(), 0);
    }

    #[test]
    fn the_method_form_applies_to_the_files_that_name_the_type() {
        let inherent = core();
        let a = list(&["nucleus_store::BTree"]);
        // A file that names neither the type nor a name the crate gives it can
        // call `.root_page()` on what it likes.
        let far = "pub struct Thing;\nimpl Thing { pub fn root_page(&self) -> u64 { 0 } }\npub fn g(t: &Thing) -> u64 { t.root_page() }";
        assert!(check_with(far, &a, &inherent).is_empty());
        // The same calls in a file that names the type are refused, on any receiver.
        let near = "pub fn f(t: &nucleus_store::BTree) -> u64 { t.root_page() }\npub fn g(x: &Thing) -> u64 { x.root_page() }";
        assert_eq!(check_with(near, &a, &inherent).len(), 2);
        // Naming it in one file does not reach another: here neither file is the whole crate.
        let v = check_files(
            &[
                (
                    "crates/zz/src/lib.rs",
                    "pub fn f(t: &nucleus_store::BTree) -> u64 { t.root_page() }",
                ),
                ("crates/zz/src/other.rs", far),
            ],
            &a,
            &inherent,
        );
        assert_eq!(v[0].len(), 1);
        assert!(v[1].is_empty(), "{v:?}");
    }

    #[test]
    fn a_bare_core_crate_name_is_refused_outside_a_plain_import() {
        let a = list(&["nucleus_store::page::SLOT"]);
        let bare = |src: &str| {
            let v = check(src, &a);
            assert!(
                v.iter().all(|v| v.msg.contains("bare identifier")),
                "{src}: {v:?}"
            );
            v.len()
        };
        // The six bypasses' forms, each compiled by the author.
        assert_eq!(
            bare(
                "macro_rules! via { ($c:ident) => { $c::page::SLOT } }\npub fn k() -> usize { via!(nucleus_store) }"
            ),
            1
        );
        assert_eq!(
            bare(
                "macro_rules! via2 { (use $c:ident) => { $c::page::SLOT } }\npub fn k() -> usize { via2!(use nucleus_store) }"
            ),
            1
        );
        assert_eq!(
            bare(
                "macro_rules! trap { (use $x:ident) => { $x } }\npub fn b() -> usize { let q = 1; let _ = trap!(use q); via!(nucleus_store) }"
            ),
            1
        );
        assert_eq!(
            bare("pub fn d() -> usize { let r#use = via!(nucleus_store); r#use }"),
            1
        );
        assert_eq!(bare("pub fn m() { let nucleus_store = 1; }"), 1);
        assert_eq!(bare("mod nucleus_store { pub fn x() {} }"), 1);
        // A plain root import is allowed, in code only.
        assert!(check("use nucleus_store;\nuse ::nucleus_store;\nextern crate nucleus_store;\npub use nucleus_store;\npub extern crate nucleus_txn;\n#[macro_use] extern crate nucleus_am;\nmod m { use nucleus_store; }", &a).is_empty());
        assert_eq!(bare("macro_rules! m { () => { use nucleus_store; } }"), 1);
        // An alias is still an alias, raw identifier or not.
        assert!(
            check(
                "use nucleus_store as r#as;\npub fn f() -> usize { r#as::page::SLOT }",
                &a
            )[0]
            .msg
            .contains("aliasing")
        );
        assert!(
            check("pub fn f() -> usize { r#nucleus_store::page::OTHER }", &a)[0]
                .msg
                .contains("`nucleus_store::page::OTHER`")
        );
    }

    #[test]
    fn token_trees_are_not_code() {
        let a = list(&[]);
        // `return !{ … }` is code: `return` is a keyword, so the `!` is an operator.
        assert!(
            check(
                "pub fn f() -> bool { return !{ use nucleus_store; true } }",
                &a
            )
            .is_empty()
        );
        assert!(check("pub fn f(x: bool) -> bool { let _ = if !{ use nucleus_store; true } { 1 } else { 2 }; x }", &a).is_empty());
        // A block opened by a macro argument is a token tree, also when it holds a block.
        assert!(check("macro_rules! m { ($b:block) => { $b } }\npub fn f() -> bool { m!({ use nucleus_store; true }) }", &a)[0].msg.contains("bare identifier"));
    }

    #[test]
    fn a_path_that_continues_into_a_macro_variable_reads_as_a_glob() {
        let a = list(&["nucleus_store::page::SLOT"]);
        let p = |src: &str| {
            check(src, &a)
                .into_iter()
                .map(|v| v.msg.split('`').nth(1).unwrap_or_default().to_string())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            p("macro_rules! m { ($x:ident) => { use nucleus_store::$x; } }"),
            ["nucleus_store::*"]
        );
        assert_eq!(
            p("macro_rules! m { ($x:ident) => { use nucleus_store::page::$x; } }"),
            ["nucleus_store::page::*"]
        );
        // The crate root listed: both globs fall under it, as anything below that entry does.
        let a = list(&["nucleus_store"]);
        assert!(
            check(
                "macro_rules! m { ($x:ident) => { use nucleus_store::$x; } }",
                &a
            )
            .is_empty()
        );
        assert!(
            check(
                "macro_rules! m { ($x:ident) => { use nucleus_store::page::$x; } }",
                &a
            )
            .is_empty()
        );
        // A deeper entry admits only its own glob.
        let a = list(&["nucleus_store::page"]);
        assert!(
            check(
                "macro_rules! m { ($x:ident) => { use nucleus_store::page::$x; } }",
                &a
            )
            .is_empty()
        );
        assert_eq!(
            check(
                "macro_rules! m { ($x:ident) => { use nucleus_store::$x; } }",
                &a
            )
            .len(),
            1
        );
        // A turbofish still stops the path: `Op` is reported, `new` is not.
        assert_eq!(
            p("let _ = nucleus_store::Op::<u8>::new();"),
            ["nucleus_store::Op"]
        );
    }

    #[test]
    fn include_and_path_directives_are_found_whatever_the_context() {
        let none = list(&[]);
        let empty = Inherent::default();
        let found = |src: &str| {
            scan(src, &none, &empty, &Aliases::default())
                .1
                .into_iter()
                .map(|d| (d.line, d.path_attr, d.literal))
                .collect::<Vec<_>>()
        };
        let d =
            |line, path_attr, literal: Option<&str>| (line, path_attr, literal.map(str::to_string));
        // `include!`: with a plain, a raw and a byte string, in every bracket.
        assert_eq!(
            found("include!(\"inc.txt\");"),
            [d(1, false, Some("inc.txt"))]
        );
        assert_eq!(
            found("std::include! { r\"inc.rs\" }"),
            [d(1, false, Some("inc.rs"))]
        );
        assert_eq!(
            found("#[doc = include!(\"x.rs\")]\nstruct A;"),
            [d(1, false, Some("x.rs"))]
        );
        // The text is kept as written, escapes included: one hides a path.
        assert_eq!(
            found("include!(\"a\\\"b.rs\");")[0].2.as_deref(),
            Some("a\\\"b.rs")
        );
        // A target that is not a plain string literal.
        assert_eq!(
            found("include!(concat!(\"a\", \".rs\"));"),
            [d(1, false, None)]
        );
        assert_eq!(
            found("macro_rules! m { ($f:literal) => { include!($f); } }"),
            [d(1, false, None)]
        );
        assert_eq!(
            found("mod a { #[cfg(unix)] include!(\"u.txt\"); }"),
            [d(1, false, Some("u.txt"))]
        );
        assert!(found("const S: &str = \"include!(\\\"x\\\")\"; // include!(\"x\")\nconst T: &str = include_str!(\"x.txt\");\nconst U: &[u8] = include_bytes!(\"x.bin\");\nfn include(x: u8) {}").is_empty());
        // `path = …` inside an attribute's brackets, directly and through `cfg_attr`.
        assert_eq!(
            found("#[path = \"hidden.txt\"]\nmod hidden;"),
            [d(1, true, Some("hidden.txt"))]
        );
        assert_eq!(
            found("#[cfg_attr(unix, path = \"u.rs\")] mod u;"),
            [d(1, true, Some("u.rs"))]
        );
        assert_eq!(found("#! [path = \"x.rs\"]"), [d(1, true, Some("x.rs"))]);
        assert_eq!(
            found("#[path = r\"x.rs\"] mod x;"),
            [d(1, true, Some("x.rs"))]
        );
        // Inside a macro's rules, with a macro variable or a meta variable for the target.
        assert_eq!(
            found("macro_rules! m { ($p:literal) => { #[path = $p] mod hidden; } }"),
            [d(1, true, None)]
        );
        assert_eq!(
            found(
                "macro_rules! load { (#[$a:meta] $m:ident) => { #$a mod $m; } } load!(#[path = \"x.txt\"] hidden);"
            ),
            [d(1, true, Some("x.txt"))]
        );
        assert_eq!(
            found(
                "macro_rules! load { ($a:meta $m:ident) => { #[$a] mod $m; } } load!(path = \"x.txt\" hidden);"
            ),
            [d(1, true, Some("x.txt"))]
        );
        // In code, a variable named `path` is free, a `matches!` guard on a field
        // named `path` is a comparison, and strings are skipped.
        assert!(found("pub fn f(path: &mut &str) { *path = \"x.rs\"; }\nlet mut path = \"y\";\n#[doc = \"path = x\"]\nstruct S;\nlet _ = matches!(e, Error::Io { path, .. } if path == \"x\" && path != y);").is_empty());
    }

    #[test]
    fn include_and_path_cannot_be_reached_under_another_name() {
        let none = list(&[]);
        let empty = Inherent::default();
        let v = |src: &str| check(src, &none);
        // `include` outside the directive: imported under another name, handed
        // to a macro as an argument, defined over, an item named after it,
        // raw or not.
        let bare = |src: &str| v(src).into_iter().filter(|v| v.msg == BARE_INCLUDE).count();
        assert_eq!(
            bare("use std::include as inc;\npub fn k() -> u64 { inc!(\"inc.txt\") }"),
            1
        );
        assert_eq!(bare("use std::{include as inc};"), 1);
        assert_eq!(
            bare(
                "macro_rules! m { ($i:ident) => { $i!(\"inc.txt\") } }\npub fn k() -> u64 { m!(include) }"
            ),
            1
        );
        assert_eq!(bare("macro_rules! include { ($f:expr) => { 1 } }"), 1);
        assert_eq!(bare("pub fn include(x: u8) -> u8 { x }"), 1);
        assert_eq!(bare("let r#include = 3;"), 1);
        assert_eq!(bare("pub fn k() -> u64 { ::core::include!(1) }"), 0);
        // The directive itself, raw or qualified, in every bracket: found, and judged by its target.
        let found = |src: &str| {
            scan(src, &none, &empty, &Aliases::default())
                .1
                .into_iter()
                .map(|d| d.literal)
                .collect::<Vec<_>>()
        };
        assert_eq!(
            found("r#include!(\"inc.txt\");"),
            [Some("inc.txt".to_string())]
        );
        assert_eq!(
            found("::core::include![\"inc.txt\"];"),
            [Some("inc.txt".to_string())]
        );
        assert_eq!(
            found("include! { \"inc.txt\" }"),
            [Some("inc.txt".to_string())]
        );
        // A macro call named by a macro variable: it can be `include!`.
        let calls = |src: &str| {
            v(src)
                .into_iter()
                .filter(|v| v.msg == VARIABLE_CALL)
                .count()
        };
        assert_eq!(
            calls("macro_rules! m { ($i:ident) => { $i!(\"inc.txt\") } }"),
            1
        );
        assert_eq!(
            calls("macro_rules! m { ($i:ident) => { $i![\"inc.txt\"] } }"),
            1
        );
        assert_eq!(calls("macro_rules! m { () => { $crate::m!(); } }"), 0);
        assert_eq!(
            calls("macro_rules! m { ($i:ident, $g:group) => { $i $g } }"),
            0
        );
        // An attribute named by a macro variable: it can be `#[path = …]`.
        let attrs = |src: &str| {
            v(src)
                .into_iter()
                .filter(|v| v.msg == VARIABLE_ATTR)
                .count()
        };
        assert_eq!(
            attrs("macro_rules! m { ($a:ident) => { #[$a = \"hidden.txt\"] pub mod hidden; } }"),
            1
        );
        assert_eq!(
            attrs(
                "macro_rules! m { ($a:ident) => { #[cfg_attr(all(), $a = \"hidden.txt\")] pub mod hidden; } }"
            ),
            1
        );
        // Forwarding a whole attribute is not naming one, and a macro variable assigned in code is not an attribute.
        assert_eq!(
            attrs("macro_rules! load { ($a:meta $m:ident) => { #[$a] mod $m; } }"),
            0
        );
        assert_eq!(
            attrs("macro_rules! set { ($v:ident, $e:expr) => { $v = $e; } }"),
            0
        );
        assert_eq!(
            attrs("macro_rules! m { ($a:ident) => { #[$a] fn $a() {} } }"),
            0
        );
        // A `path` attribute whose `=` a macro passes: the name is written, the `=` is not.
        let supplied = |src: &str| {
            v(src)
                .into_iter()
                .filter(|v| v.msg == PATH_BY_VARIABLE)
                .count()
        };
        assert_eq!(
            supplied(
                r#"macro_rules! m { ($e:tt) => { #[path $e "hidden.txt"] pub mod hidden; } }"#
            ),
            1
        );
        assert_eq!(
            supplied(
                r#"macro_rules! m { ($e:tt) => { #[cfg_attr(all(), path $e "hidden.txt")] pub mod hidden; } }"#
            ),
            1
        );
        assert_eq!(
            supplied(
                r#"macro_rules! m { ($($e:tt)*) => { #[path $($e)* "hidden.txt"] pub mod hidden; } }"#
            ),
            1
        );
        // The attribute written whole, a `path` in a macro's arguments, and
        // the name as a bare argument of another attribute.
        assert_eq!(
            supplied(r#"macro_rules! m { ($v:literal) => { #[path = $v] mod h; } }"#),
            0
        );
        assert_eq!(supplied("#[path = \"x.rs\"] mod x;"), 0);
        assert_eq!(
            supplied("matches!(e, Error::Io { path, .. } if path == \"x\")"),
            0
        );
        assert_eq!(
            supplied("#[doc(alias(\"path\"))] struct A; #[foo(path)] struct B;"),
            0
        );
        // The name and the `=` both passed to the attribute.
        assert_eq!(
            attrs(
                "macro_rules! m { ($a:ident, $e:tt) => { #[cfg_attr(all(), $a $e \"hidden.txt\")] pub mod hidden; } }"
            ),
            1
        );
        assert_eq!(
            attrs(
                "macro_rules! m { ($a:ident, $e:tt) => { #[$a $e \"hidden.txt\"] pub mod hidden; } }"
            ),
            1
        );
        // A whole attribute forwarded, and a variable as an attribute's value or argument.
        assert_eq!(
            attrs("macro_rules! m { ($a:meta) => { #[$a] struct S; } }"),
            0
        );
        assert_eq!(
            attrs("macro_rules! m { ($a:meta) => { #[cfg_attr(all(), $a)] struct S; } }"),
            0
        );
        assert_eq!(
            attrs(
                "macro_rules! m { ($a:meta, $b:meta) => { #[cfg_attr(all(), $a, $b)] struct S; } }"
            ),
            0
        );
        assert_eq!(
            attrs("macro_rules! m { ($x:expr) => { #[doc = $x] struct S; } }"),
            0
        );
        assert_eq!(
            attrs("macro_rules! m { ($x:expr) => { #[foo($x)] struct S; } }"),
            0
        );
        assert_eq!(
            attrs("macro_rules! m { ($x:expr) => { #[foo(a, $x)] struct S; } }"),
            0
        );
    }

    #[test]
    fn include_and_path_targets_are_judged_against_the_crate_directory() {
        // A crate as the script lists it: crates/zz/, with a module, a test
        // support module, an example that pulls it in (the shape of the first
        // real standard-tier crate, nucleus-wire), and a non-.rs file.
        let dir =
            std::env::temp_dir().join(format!("xtask-api-surface-targets-{}", std::process::id()));
        let crate_dir = dir.join("crates/zz");
        for (rel, text) in [
            ("src/lib.rs", ""),
            ("src/part.rs", "pub fn part() {}\n"),
            ("tests/support/mod.rs", "pub struct Backend;\n"),
            ("examples/smoke.rs", ""),
            ("inc.txt", "pub fn hidden() {}\n"),
        ] {
            let f = crate_dir.join(rel);
            std::fs::create_dir_all(f.parent().expect("a parent")).expect("a directory");
            std::fs::write(f, text).expect("a file");
        }
        std::fs::write(dir.join("outside.rs"), "pub fn outside() {}\n").expect("a file");
        let at = |rel: &str| format!("{}/{}", crate_dir.display(), rel);
        let none = list(&[]);
        let empty = Inherent::default();
        let judged = |path: &str, src: &str| {
            check_files(&[(path, src)], &none, &empty)
                .into_iter()
                .next()
                .unwrap_or_default()
        };
        // Allowed: a plain `.rs` literal inside the crate, from the file's
        // directory and from the file's stem directory (a module inside an
        // inline module of a file that is not a mod.rs).
        for (path, src) in [
            (
                at("examples/smoke.rs"),
                "#[path = \"../tests/support/mod.rs\"]\nmod support;",
            ),
            (at("src/lib.rs"), "#[path = \"part.rs\"]\nmod part;"),
            (at("src/lib.rs"), "#[path = \"./part.rs\"]\nmod part;"),
            (at("src/lib.rs"), "#[path = r\"part.rs\"]\nmod part;"),
            (at("src/lib.rs"), "include!(\"part.rs\");"),
            (
                at("src/other.rs"),
                "mod inline { #[path = \"part.rs\"] mod part; }",
            ),
        ] {
            assert!(judged(&path, src).is_empty(), "{src}");
        }
        // Refused, with the reason.
        for (path, src, why) in [
            (
                at("src/lib.rs"),
                "include!(\"inc.txt\");",
                "is not a `.rs` file",
            ),
            (
                at("src/lib.rs"),
                "#[path = \"hidden.txt\"]\nmod hidden;",
                "is not a `.rs` file",
            ),
            (
                at("src/lib.rs"),
                "#[path = \"nope.rs\"]\nmod nope;",
                "is a file that does not exist",
            ),
            // From src/lib.rs that names src/src/part.rs, which is not there.
            (
                at("src/lib.rs"),
                "#[path = \"src/part.rs\"]\nmod part;",
                "is a file that does not exist",
            ),
            (
                at("src/lib.rs"),
                "include!(\"../../../outside.rs\");",
                "is outside the crate's own directory",
            ),
            (
                at("src/lib.rs"),
                "#[path = \"../../../outside.rs\"] mod outside;",
                "is outside the crate's own directory",
            ),
            (
                at("examples/smoke.rs"),
                "#[path = \"../../../../../outside.rs\"] mod o;",
                "is outside the crate's own directory",
            ),
            (
                at("src/lib.rs"),
                &format!("#[path = \"{}\"] mod o;", dir.join("outside.rs").display()),
                "is an absolute path",
            ),
            (
                at("src/lib.rs"),
                "include!(concat!(\"part\", \".rs\"));",
                "and cannot follow this target",
            ),
            (
                at("src/lib.rs"),
                "include!($f);",
                "and cannot follow this target",
            ),
            (
                at("src/lib.rs"),
                "#[path = \"par\\u{74}.rs\"] mod p;",
                "is a path with an escape in it",
            ),
            (
                at("src/lib.rs"),
                "#[path = \"src\"] mod dir;",
                "is not a `.rs` file",
            ),
            (
                "elsewhere/lib.rs".to_string(),
                "#[path = \"part.rs\"] mod part;",
                "so its crate directory is unknown",
            ),
        ] {
            let v = judged(&path, src);
            assert_eq!(v.len(), 1, "{src}: {v:?}");
            assert!(
                v[0].msg.contains("is not allowed in standard-tier code"),
                "{:?}",
                v[0].msg
            );
            assert!(v[0].msg.ends_with(why), "{src}: {:?}", v[0].msg);
        }
        std::fs::remove_dir_all(&dir).expect("the removal");
    }
}
