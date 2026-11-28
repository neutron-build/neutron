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
//! Also refused (card A-1a-B-F2; each let compiling code use a core item the
//! path rule never saw):
//! - a core crate name that is neither a path root nor a plain
//!   `use nucleus_store;` / `extern crate nucleus_store;` item: a bare name
//!   can only be handed to a macro, which builds the path out of sight;
//! - `::` followed by anything but a name, a brace tree, `*` or a turbofish: a
//!   macro variable, which reads as a glob over everything below;
//! - `include!` and `#[path = …]`: the script is given `.rs` files by their
//!   module paths, so an included or redirected file is never read.

use std::process::ExitCode;

const CRATES: [&str; 4] = ["nucleus_store", "nucleus_env", "nucleus_am", "nucleus_txn"];

const INCLUDE_MSG: &str = "`include!` is not allowed in standard-tier code: the lint is given `.rs` files by their module paths and would not read the included file";
const PATH_MSG: &str = "`#[path = …]` is not allowed in standard-tier code: the lint is given `.rs` files by their module paths and would not read the redirected module";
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
    let Some((allow_path, files)) = args.split_first() else {
        eprintln!("usage: xtask api-surface ALLOWLIST FILE...");
        return ExitCode::from(2);
    };
    let allow = match std::fs::read_to_string(allow_path) {
        Ok(s) => parse_allowlist(&s),
        Err(e) => {
            eprintln!("api-surface: {allow_path}: {e}");
            return ExitCode::from(2);
        }
    };
    let mut bad = 0usize;
    for f in files {
        let src = match std::fs::read_to_string(f) {
            Ok(s) => s,
            Err(e) => {
                eprintln!("api-surface: {f}: {e}");
                return ExitCode::from(2);
            }
        };
        for v in check(&src, &allow) {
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

#[derive(Debug, PartialEq, Eq)]
pub struct Violation {
    pub line: usize,
    pub msg: String,
}

pub fn check(src: &str, allow: &[String]) -> Vec<Violation> {
    let t = lex(src);
    let ctx = contexts(&t);
    let mut out = Vec::new();
    for i in 0..t.len() {
        let tok = &t[i].tok;
        let next = t.get(i + 1).map(|x| &x.tok);
        let after = |n: usize| t.get(i + n).map(|x| &x.tok);
        let line = t[i].line;
        // `include!`, wherever it is.
        if tok.is_kw("include")
            && next == Some(&Tok::Punct('!'))
            && t.get(i + 2).is_some_and(|x| x.tok.delim().is_some())
        {
            out.push(Violation {
                line,
                msg: INCLUDE_MSG.to_string(),
            });
        }
        // `path =` inside a macro's token trees or an attribute's brackets. `==`
        // is not it: a `matches!` guard (`Foo { path, .. } if path == "x"`) is
        // ordinary code inside a macro's arguments.
        if ctx[i] == Ctx::Tree
            && tok.name() == Some("path")
            && next == Some(&Tok::Punct('='))
            && after(2) != Some(&Tok::Punct('='))
        {
            out.push(Violation {
                line,
                msg: PATH_MSG.to_string(),
            });
        }
        let Some(name) = tok.name() else { continue };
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
                    paths.push((format!("{name}::*"), line));
                }
                for (p, l) in paths {
                    if !allowed(&p, allow) {
                        out.push(Violation {
                            line: l,
                            msg: format!("`{p}` is not in the API allowlist"),
                        });
                    }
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
    out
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
fn tree(t: &[Token], i: usize, prefix: &str, out: &mut Vec<(String, usize)>) -> usize {
    let Some(tok) = t.get(i) else { return i };
    match &tok.tok {
        Tok::Star => {
            out.push((format!("{prefix}::*"), tok.line));
            i + 1
        }
        Tok::Open => {
            let mut j = i + 1;
            loop {
                match t.get(j).map(|x| &x.tok) {
                    None => return j,
                    Some(Tok::Close) => return j + 1,
                    Some(Tok::Ident(s)) if s == "self" => {
                        out.push((prefix.to_string(), t[j].line));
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
                out.push((format!("{path}::*"), tok.line));
                i + 1
            } else {
                out.push((path, tok.line));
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
    /// A literal, a number, or anything else without a role here.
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
    /// rules of `macro_rules!`) or inside an attribute's brackets. `use` and
    /// `path` here are tokens a macro can match or build.
    Tree,
}

/// For each token, where it sits (see `Ctx`).
fn contexts(t: &[Token]) -> Vec<Ctx> {
    let mut out = vec![Ctx::Code; t.len()];
    // Every unclosed delimiter, and whether the group it opened is a token tree.
    let mut open: Vec<(char, bool)> = Vec::new();
    for i in 0..t.len() {
        let inside = open.last().is_some_and(|s| s.1);
        out[i] = if inside { Ctx::Tree } else { Ctx::Code };
        if let Some((d, true)) = t[i].tok.delim() {
            open.push((d, inside || opens_tree(t, i)));
        } else if let Some((d, false)) = t[i].tok.delim() {
            // Delimiters are balanced in valid Rust; a stray close pops nothing.
            if let Some(k) = open.iter().rposition(|s| s.0 == d) {
                open.truncate(k);
            }
        }
    }
    out
}

/// Whether the delimiter opening at `i` opens an attribute's brackets or a
/// macro's token trees.
fn opens_tree(t: &[Token], i: usize) -> bool {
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
        return true;
    }
    // An invocation, `name!(…)`, `name![…]`, `name!{…}`.
    if punct(1, '!') {
        return names_a_macro(2);
    }
    // A definition, `macro_rules! name {…}`.
    names_a_macro(1) && punct(2, '!') && tok(3).is_some_and(|x| x.is_kw("macro_rules"))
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
                i = string(&c, i + 1, &mut line);
                Tok::Other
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
                        i = string(&c, i + 1, &mut line);
                        Tok::Other
                    }
                    ("r" | "br" | "cr", Some('"' | '#')) => {
                        let mut j = i;
                        while c.get(j) == Some(&'#') {
                            j += 1;
                        }
                        if c.get(j) == Some(&'"') {
                            i = raw_string(&c, j + 1, j - i, &mut line);
                            Tok::Other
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

    fn list(entries: &[&str]) -> Vec<String> {
        entries.iter().map(|e| e.to_string()).collect()
    }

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
    fn include_and_path_attributes_are_refused_whatever_the_context() {
        let a = list(&[]);
        let inc = |src: &str| {
            check(src, &a)
                .into_iter()
                .filter(|v| v.msg == INCLUDE_MSG)
                .count()
        };
        assert_eq!(inc("include!(\"inc.txt\");"), 1);
        assert_eq!(inc("std::include! { \"inc.rs\" }"), 1);
        assert_eq!(
            inc("macro_rules! m { ($f:literal) => { include!($f); } }"),
            1
        );
        assert_eq!(inc("mod a { #[cfg(unix)] include!(\"u.txt\"); }"), 1);
        assert_eq!(
            inc(
                "const S: &str = \"include!(\\\"x\\\")\"; // include!(\"x\")\nconst T: &str = include_str!(\"x.txt\");\nconst U: &[u8] = include_bytes!(\"x.bin\");\nfn include(x: u8) {}"
            ),
            0
        );
        let path = |src: &str| {
            check(src, &a)
                .into_iter()
                .filter(|v| v.msg == PATH_MSG)
                .count()
        };
        assert_eq!(path("#[path = \"hidden.txt\"]\nmod hidden;"), 1);
        assert_eq!(path("#[cfg_attr(unix, path = \"u.rs\")] mod u;"), 1);
        assert_eq!(path("#! [path = \"x.rs\"]"), 1);
        assert_eq!(
            path("macro_rules! m { ($p:literal) => { #[path = $p] mod hidden; } }"),
            1
        );
        assert_eq!(
            path(
                "macro_rules! load { (#[$a:meta] $m:ident) => { #$a mod $m; } } load!(#[path = \"x.txt\"] hidden);"
            ),
            1
        );
        assert_eq!(
            path(
                "macro_rules! load { ($a:meta $m:ident) => { #[$a] mod $m; } } load!(path = \"x.txt\" hidden);"
            ),
            1
        );
        // A `matches!` guard on a field named `path` is a comparison, not the attribute.
        assert_eq!(
            path("matches!(e, EnvError::Io { kind, path, .. } if path == \"page\" && path != x)"),
            0
        );
        // In code, a variable named `path` is free, and a string is skipped.
        assert_eq!(
            path(
                "pub fn f(path: &mut &str) { *path = \"x.rs\"; }\nlet mut path = \"y\";\n#[doc = \"path = x\"]\nstruct S;"
            ),
            0
        );
    }
}
