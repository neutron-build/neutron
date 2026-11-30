// Provenance (card A-1a): nucleus/v2/xtask/src/api_surface.rs at 187cb226a9bf57ab2a7ba6b2b90fb28cdaf27c6b.
// Card A-1a-B-F2 hardened it after verdicts/A-1a-B.md (its bypass table): the
// rules it added are the second list in the module docs. The eight original unit
// tests are unchanged. The card's REWORK (verdicts/A-1a-B-F2.md) closed the
// routes that verdict found, a directive reached under another name, a listed
// type under a name the lint did not follow, and the method form's scope, and
// the routes found while closing those: a directive assembled from a macro's
// variables, a listed type's name or `Self` handed to a macro, and an item's
// name passed to a macro that steps into it.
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
//! fns and consts of a listed type. Each needs an entry of its own; a listed
//! type used to admit every method it has. A type is listed when an entry
//! names it, and when a module or crate-root entry above it admits its path:
//! the module each type is declared in is read from the core crate's file
//! layout and its inline `mod` blocks. A type listed under several paths at
//! once is held once, and an item is withheld when none of them admits it.
//! The items' names come from the core crates' own sources (`inherent_in`),
//! which the script passes with `--core`; without them this rule is off.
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
//!   path with an escape in it are refused, wherever the directive is. A
//!   directive the lint would not see is refused before that rule is reached:
//!   the identifier `include`, raw or not, anywhere it is not the `include!(…)`
//!   directive itself (it could be imported under another name, or handed to
//!   a macro as an argument); and a macro rule that builds a macro call
//!   (`$x!(…)`) or an attribute (`#[$x = …]`, `cfg_attr(…, $x = …)`) from a
//!   macro variable, also when the `=` is one too (`#[$x $e "…"]`, and a
//!   whole attribute forwarded, `#[$x]`, is not that); and a `path` attribute
//!   whose `=` is left to a macro variable (`#[path $e "…"]`);
//! - a withheld associated item in the short form (`BTree::open`, also under
//!   another name the crate gives the type, through a re-export, qualified as
//!   `<nucleus_store::BTree>::open`, behind a turbofish as
//!   `nucleus_store::BTree::<u8>::open`, and as `Self::open` inside an
//!   `impl … for <listed type>` block) and in the method form (`.root_page()`).
//!   The method form is matched by name after a dot, because a syntactic lint
//!   cannot see a receiver's type: a withheld name is refused on every
//!   receiver, in all standard-tier code. A value of a listed type reaches a
//!   file that never names it through inference, so nothing narrower holds. A
//!   same-named method of another type is the collision, and listing the item
//!   is the remedy. The names a crate gives a listed type (`Aliases`) are read
//!   from `use` and `type` items wherever they are written, a macro body
//!   included; one whose name is a macro variable (`type $n = …;`) cannot be
//!   followed, and is refused. A type alias to `Self` inside an impl for the
//!   type is one (`type X = Self;`). Nor is the type handed to a macro as a
//!   name (`call!(BTree)`, `call!(Self)`): a macro can step from it into an
//!   item (`$t::open`) that is then written nowhere. A name that continues
//!   into a path, or is a generic argument, is ordinary use. And a `Self`
//!   written in a macro's rules is followed to where the macro is invoked:
//!   an invocation inside an impl for the type is followed by name through
//!   the crate's `macro_rules!`, to any depth, and refuses the invocation
//!   when a rule reaches a withheld item through `Self` or hands `Self` on.
//!   Nor is an item's name passed to a macro that steps into it: a listed
//!   type's name followed by `::` and a macro variable (`BTree::$f`), the
//!   same through `Self`. A `Self` written in a macro's rules is followed to
//!   where the macro is invoked: an invocation inside an impl for the type,
//!   or inside one whose self type the lint cannot resolve, is followed by
//!   name through the crate's `macro_rules!`, to any depth, and refuses the
//!   invocation when a rule reaches a withheld item through `Self` or hands
//!   `Self` on.
//!   A withheld name is refused wherever it stands in the invocation of a
//!   macro the crate defines (`x::root_page`, `< root_page`, `root_page::x`,
//!   and inside a macro of the toolchain that the crate macro takes whole):
//!   a rule can match a literal prefix or suffix, or take the tokens whole.
//!   One thing alone is not a name given: a metavariable's own name inside a
//!   rule whose matcher binds it (`$root_page` in a transcriber, for a
//!   metavariable exists only where a matcher binds it; a `$` in an
//!   invocation at the crate's level is a token given: `call!(t, $
//!   root_page)` for `$d:tt $m:ident`, and so is `$root_page` in a rule
//!   whose matcher binds no `root_page`: rustc transcribes the two tokens).
//!   The name of a nested invocation is given like any other (`call!(t,
//!   root_page!())`: a crate macro's matcher sees `root_page ! ( )` as
//!   tokens, and a rule can match `$m:ident !()`). A macro with no rules in
//!   the crate is the toolchain's, and is free.
//!   The same holds by construction in the rules of a macro of the crate: an
//!   identifier an expansion holds is a literal of the rule or a token of
//!   the invocation, and every withheld token of an invocation is refused
//!   just above. So a withheld literal of a rule is refused unless its whole
//!   path is one the lint can vouch for: after a `::` that follows a macro
//!   variable or a repetition (`$t::CAP`, `$($a)* :: CAP`), and right after a
//!   macro variable or a repetition (`BTree $a CAP`, called `m!(::)`).
//!   A type is also reached under a name the lint cannot see. So a withheld
//!   name after `::` is refused unless the path's head is proved to be
//!   something other than a listed type (`Heads`): the heads are allowlisted,
//!   the forms are not denied one at a time. Proven is
//!   - a type or a module the standard crates declare (`struct`, `enum`,
//!     `trait`, `union`, `mod`), and `crate`, `self`, `super`, with every
//!     segment between proven too: a path never dereferences, and what is
//!     below a declared name is the crate's own, unless it is an associated
//!     type, which is declared `type X` and so is not proven;
//!   - a name of the prelude; `std`, `core`, `alloc`; a dependency's root; or
//!     a name imported from there without `as` (`use std::thread;
//!     thread::Builder::new()`): theirs whole;
//!   - a sibling standard crate's root, with the segments between proven;
//!   - a core crate's root, when the allowlist admits the path whole and
//!     every segment after the root is a module or a type the core crates
//!     declare (a const of a listed type is a path root into it: `Ref::NULL`).
//!
//!   None of these is proven when a crate the lint reads binds a name to a
//!   type through a macro variable (`type $x`, `use … as $x` in a rule): the
//!   name is a token of an invocation, and can be a prelude name's or a crate
//!   root's (`pub type std<A> = A;` at a crate's root compiles). So a
//!   withheld name is then refused after `::` at every path, until the names
//!   are bound without a macro; and no segment below a core root is proven
//!   when a core crate does it. No real crate binds a name that way.
//!
//!   Not proven, so refused: a type alias (`Id::<BTree>::CAP`, `Y::CAP`), a
//!   name bound by `use … as`, a generic parameter (`T::Item::CAP` for `T:
//!   IntoIterator<Item = BTree>`), an associated type, a projection
//!   (`<BTree as Same>::Me::open`), a bracket (`<Id<BTree>>::CAP`), a macro
//!   variable, a name the lint cannot place, and anything below a listed
//!   type's own name beyond the first item (`BTree::Me::open`).
//!   With the generic parameters that is every binder of the type namespace:
//!   items (proven by their declaration, or bound by `type`), `use` and
//!   `extern crate` (by what they import), generic parameters and associated
//!   types (never proven). A generic parameter binds its name inside its
//!   scope and shadows whatever the name is elsewhere, so its name is never
//!   proven wherever the crate stands it, a crate root's included
//!   (`fn g<std: IntoIterator<Item = BTree>>()` makes `std::Item::CAP` the
//!   listed type's item): the lists after `fn`, `impl`, `struct`, `enum`,
//!   `union`, `trait`, `type` and an associated type are read
//!   (`generic_params`). One written as a macro variable (`fn g<$t: …>`)
//!   switches on the rule for a crate that binds names by macro, below.
//!   A turbofish, or generic arguments, on a proven head are free
//!   (`Vec::<u32>::new()`, `HashMap<K, V>::new()`, `Wrap::<u8>::CAP`): the
//!   first version refused them as a collision, six `Vec::<…>::new()` paths
//!   in nucleus-wire among them. What the path goes on to is judged again
//!   (`Vec::<u8>::IntoIter::new`). A path rooted in a bracket is refused whole.
//!   `Self` is judged by the same allowlist. In an impl whose self type is a
//!   listed type it is that type. In one whose self type is resolved to a
//!   type of its own it is that type: a compound type such as `&BTree` (rustc
//!   reaches no inherent item of the referent through it), a primitive, or a
//!   path with a proven head; and the segments between `Self` and a withheld
//!   name are judged like any (`Self::Me::CAP`). In any other impl
//!   (`Id<BTree>`, a generic parameter, a projection, a name the lint cannot
//!   place) it may be a listed type, and `Self::w`, `Self::$f`, `Self` handed
//!   to a macro, and a macro invoked there whose rules reach an item through
//!   `Self` are refused. `impl Trait` in a method's signature is no impl block.
//!   A macro of the crate is not renamed by `use` (`use go as gg;`, a rename
//!   of a rename, `use $p as x;`, `use go as $n;`): the lint follows a
//!   macro's rules by its name, and under another name the macro would be
//!   read as one of the toolchain's, with no rules to judge.

use std::collections::{HashMap, HashSet};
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
    let mut core: Vec<Vec<Token>> = Vec::new();
    let mut bad = 0usize;
    for f in &core_src {
        match read(f) {
            Ok(src) => {
                inherent.add_in(
                    module_of(f).as_ref().map(|(k, m)| (k.as_str(), m.as_str())),
                    &src,
                );
                core.push(lex(&src));
            }
            Err(e) => return unreadable(e),
        }
    }
    // The crates the sources alone cannot name: read before the rules, so
    // that a document this reader cannot read is an error and not a guess.
    let crates = match &metadata {
        Some(f) => match read(f).and_then(|text| api_deps::crate_names(&text, &core_crates)) {
            Ok((siblings, externals)) => Crates {
                siblings,
                externals,
            },
            Err(e) => return unreadable(e),
        },
        None => Crates::default(),
    };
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
    for ((f, _), violations) in sources
        .iter()
        .zip(check_files_with(&core, &texts, &allow, &inherent, &crates))
    {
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

/// The inherent associated items the core crates declare: one per `pub fn`
/// and `pub const` of an inherent `impl` block, as (crate, module, type,
/// item). The module is where the type is declared, below its crate root:
/// read from the place of the file that declares it and from the inline `mod`
/// blocks around the `impl`. It is `None` when the layout does not say: a
/// `#[path = …]` or an `include!` in the crate's sources, or a source read
/// without a place.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Inherent {
    items: Vec<(String, Option<String>, String, String)>,
    /// The crates whose module layout could not be read from their files.
    unmapped: Vec<String>,
}

impl Inherent {
    /// Adds the inherent items of every `impl` block in `src`, a source whose
    /// place is not known: its types are listed through a type entry alone.
    fn add(&mut self, src: &str) {
        let (items, _) = inherent_in(src);
        self.items.extend(
            items
                .into_iter()
                .map(|(_, ty, item)| (String::new(), None, ty, item)),
        );
    }

    /// Adds those of the file that is module `module` below the root of core
    /// crate `krate` (`""` is the root itself).
    fn add_in(&mut self, place: Option<(&str, &str)>, src: &str) {
        let Some((krate, module)) = place else {
            return self.add(src);
        };
        let (items, relocated) = inherent_in(src);
        // A file that includes another, or loads a module by `#[path]`, can
        // declare in a module that is not its place: nothing in the crate is
        // placed for certain.
        if relocated && !self.unmapped.iter().any(|k| k == krate) {
            self.unmapped.push(krate.to_string());
        }
        self.items
            .extend(items.into_iter().map(|(inline, ty, item)| {
                let path = [module, inline.as_str()]
                    .iter()
                    .filter(|s| !s.is_empty())
                    .copied()
                    .collect::<Vec<_>>()
                    .join("::");
                (krate.to_string(), Some(path), ty, item)
            }));
    }

    /// The inherent items of a type named `ty`.
    fn of(&self, ty: &str) -> impl Iterator<Item = &str> {
        self.items
            .iter()
            .filter(move |(_, _, t, _)| t == ty)
            .map(|(_, _, _, i)| i.as_str())
    }

    /// Whether `item` is an inherent associated item of a type named `ty`.
    fn has(&self, ty: &str, item: &str) -> bool {
        self.items.iter().any(|(_, _, t, i)| t == ty && i == item)
    }

    /// Every type of crate `krate` that has inherent items, once each, with
    /// the module it is declared in (`None`: the layout does not say).
    fn types_in(&self, krate: &str) -> Vec<(Option<&str>, &str)> {
        let unmapped = self.unmapped.iter().any(|k| k == krate);
        let mut out: Vec<(Option<&str>, &str)> = Vec::new();
        for (k, module, ty, _) in &self.items {
            if k != krate {
                continue;
            }
            let module = if unmapped { None } else { module.as_deref() };
            if out.iter().any(|(m, t)| *m == module && t == ty) {
                continue;
            }
            out.push((module, ty));
        }
        out
    }
}

/// Each listed type that has inherent items no entry admits: a path that
/// lists it, and those items. A type is listed through an entry that names
/// it, and through a module or crate-root entry above it, which admits its
/// path. (Any other entry of a core crate is read as one of those two: a fn
/// or a const has no type below it.) When the crate's layout does not say
/// where a type is declared, every entry of that crate lists it.
///
/// A type listed under several paths at once (its own entry, and a module's
/// above it) is held once: an item is withheld when none of the paths that
/// list the type admits it, so listing it under one of them is enough.
fn withheld(allow: &[String], inherent: &Inherent) -> Vec<(String, Vec<String>)> {
    // Each listed type once, by crate and name, with every path that lists
    // it, in the order of the allowlist.
    let mut listed: Vec<((String, String), Vec<String>)> = Vec::new();
    let mut list = |krate: &str, ty: &str, path: String| match listed
        .iter_mut()
        .find(|((k, t), _)| k == krate && t == ty)
    {
        Some((_, paths)) => {
            if !paths.contains(&path) {
                paths.push(path);
            }
        }
        None => listed.push(((krate.to_string(), ty.to_string()), vec![path])),
    };
    let mut types: HashMap<&str, Vec<(Option<&str>, &str)>> = HashMap::new();
    for entry in allow {
        let ty = entry.rsplit("::").next().unwrap_or_default();
        let (krate, below) = entry.split_once("::").unwrap_or((entry.as_str(), ""));
        if inherent.of(ty).next().is_some() {
            list(krate, ty, entry.clone());
            continue;
        }
        for (module, ty) in types
            .entry(krate)
            .or_insert_with(|| inherent.types_in(krate))
            .iter()
            .copied()
        {
            if let Some(m) = module
                && !below.is_empty()
                && m != below
                && !m.starts_with(&format!("{below}::"))
            {
                continue;
            }
            let path = match module {
                Some(m) => [krate, m]
                    .iter()
                    .filter(|s| !s.is_empty())
                    .copied()
                    .chain([ty])
                    .collect::<Vec<_>>()
                    .join("::"),
                None => format!("{entry}::{ty}"),
            };
            list(krate, ty, path);
        }
    }
    listed
        .into_iter()
        .filter_map(|((_, ty), paths)| {
            let items: Vec<String> = inherent
                .of(&ty)
                .filter(|w| {
                    !paths
                        .iter()
                        .any(|p| admits(&format!("{p}::{w}"), allow, inherent))
                })
                .map(str::to_string)
                .collect();
            (!items.is_empty()).then(|| (paths[0].clone(), items))
        })
        .collect()
}

/// The names a standard-tier crate gives to a listed type that has withheld
/// items: the type's own last segment; every name a `use` item binds its path
/// to (`use nucleus_store::BTree as T;`, a re-export in any module); and, by
/// name and across the crate's files, every name bound to one of those again:
/// a `use` of a re-export (`pub use a::Tree as T2;`), or a type alias whose
/// right side mentions one (`type T = BTree<MemStore>;`). The items are read
/// wherever they are written, a macro's body included.
#[derive(Debug, Default)]
pub struct Aliases {
    /// For each name, the first listed type that goes by it: an index into
    /// the held types the names were built beside.
    by_name: HashMap<String, usize>,
}

impl Aliases {
    /// For names in the order of the held types: an index into one is an index into the other, and a name of two types belongs to the first.
    fn from_names(names: &[(String, Vec<String>)]) -> Aliases {
        let mut by_name = HashMap::new();
        for (k, (_, ns)) in names.iter().enumerate() {
            for n in ns {
                by_name.entry(n.clone()).or_insert(k);
            }
        }
        Aliases { by_name }
    }

    /// The first listed type a name is a name of.
    fn listed(&self, name: &str) -> Option<usize> {
        self.by_name.get(name).copied()
    }
}

/// `Aliases` for one crate, whose files are `sources` and whose listed types
/// are `held` (`withheld`); and, for each file, its `use` and `type` items
/// that bind a name for a listed type to a macro variable (`pub type $n =
/// nucleus_store::BTree;`, `use … as $n;`). Such a name is whatever a macro
/// passes, so it cannot be followed: each is a violation.
///
/// The items are read in two passes. In the second, a `Self` that is a listed
/// type (an impl for it, `self_types`) is that type's own name where a type
/// alias's right side mentions it (`type X = Self;`); the impls are found
/// with the names of the first pass. Also returned: every `use` that renames
/// (`macro_renames` judges those). `core` is the core crates' sources: their
/// `use` and `type` items bind names too, and nothing of them is reported.
/// `heads` says which names are proved not to hide a listed type (`Heads`):
/// the `Self` of an impl whose self type is such a name is no listed type.
fn aliases(
    sources: &[Vec<Token>],
    core: &[Vec<Token>],
    held: &[(String, Vec<String>)],
    heads: &Heads,
) -> (Aliases, Vec<Vec<Violation>>, Vec<Rename>) {
    let read = |self_of: &[Vec<Option<usize>>]| {
        let mut names: Vec<(String, Vec<String>)> = held
            .iter()
            .map(|(e, _)| {
                (
                    e.clone(),
                    vec![e.rsplit("::").next().unwrap_or_default().to_string()],
                )
            })
            .collect();
        let mut items = Items::default();
        read_items(sources, held, self_of, &mut names, &mut items);
        // A name a core crate gives a listed type (`type File = MemFile;` in
        // one of its impls, a re-export under another name) is a name of the
        // type wherever the standard crate meets it.
        let mut given = Items::default();
        read_items(core, held, &[], &mut names, &mut given);
        items.bindings.extend(given.bindings);
        resolve(&mut names, &items.bindings);
        (names, items)
    };
    let (first, _) = read(&[]);
    let self_of: Vec<Vec<Option<usize>>> = sources
        .iter()
        .map(|t| self_types(t, &Aliases::from_names(&first), heads).0)
        .collect();
    let (names, items) = read(&self_of);
    let aliases = Aliases::from_names(&names);
    let mut unfollowable = vec![Vec::new(); sources.len()];
    for (f, line, kw, mentioned) in items.variable {
        let Some(k) = mentioned.iter().find_map(|m| aliases.listed(m)) else {
            continue;
        };
        unfollowable[f].push(Violation {
            line,
            msg: format!("a `{kw}` item whose name is a macro variable makes a name for the listed type `{}`: the lint cannot follow a name a macro passes, so the type needs a name of its own here, or each item its own entry", held[k].0),
        });
    }
    (aliases, unfollowable, items.renames)
}

/// What one pass reads of a crate's `use` and `type` items, besides the
/// names it binds directly to a listed type's own path.
#[derive(Default)]
struct Items {
    /// Every name bound to something other than a listed type's own path,
    /// with the names that thing goes by: for a `use` item, the name it
    /// imports; for a type alias, every name its right side mentions.
    bindings: Vec<(String, Vec<String>)>,
    /// A binding whose name is a macro variable: (file, line, keyword, the
    /// names the item mentions).
    variable: Vec<(usize, usize, &'static str, Vec<String>)>,
    /// Every `use` that renames.
    renames: Vec<Rename>,
}

/// A `use` that binds a name to another: the file, the line, what it
/// imports (empty when the path is a macro variable, `use $p as x;`), and
/// the name it binds it to (`None` when that is a macro variable,
/// `use a::b as $x;`).
type Rename = (usize, usize, String, Option<String>);

/// Reads every `use` and `type` item of the files, wherever it is written: a
/// name bound directly to a listed type's own path goes into `names`, the
/// rest into `items`. `self_of` says, per token, which listed type its `Self`
/// is; empty when that is not read yet.
fn read_items(
    sources: &[Vec<Token>],
    held: &[(String, Vec<String>)],
    self_of: &[Vec<Option<usize>>],
    names: &mut [(String, Vec<String>)],
    items: &mut Items,
) {
    let entry_of = |path: &str| {
        held.iter()
            .find(|(e, _)| e == path)
            .map(|(e, _)| e.as_str())
    };
    for (f, t) in sources.iter().enumerate() {
        for i in 0..t.len() {
            if t[i].tok.is_kw("use") {
                let leading = usize::from(t.get(i + 1).is_some_and(|x| x.tok == Tok::Colons));
                // A path that is a macro variable (`use $p as x;`) is no leaf:
                // it renames whatever a macro passes.
                if t.get(i + 1 + leading).is_some_and(|x| x.tok.is_punct('$'))
                    && let Some(local) = alias_at(t, i + 2 + leading)
                {
                    items.renames.push((
                        f,
                        t[i + 2 + leading].line,
                        String::new(),
                        local.map(str::to_string),
                    ));
                }
                let mut leaves = Vec::new();
                tree(t, i + 1 + leading, "", &mut leaves);
                for (path, _, end) in leaves {
                    let path = path.trim_start_matches(':');
                    let imported = path.rsplit("::").next().unwrap_or_default();
                    // Under its own name the leaf is a name of the type; under
                    // another, that name is bound; a name a macro passes
                    // cannot be followed.
                    match alias_at(t, end) {
                        Some(None) => {
                            items.variable.push((
                                f,
                                t[end + 2].line,
                                "use",
                                vec![imported.to_string()],
                            ));
                            items
                                .renames
                                .push((f, t[end + 2].line, imported.to_string(), None));
                        }
                        Some(Some(local)) => {
                            if local != imported {
                                items.renames.push((
                                    f,
                                    t[end + 1].line,
                                    imported.to_string(),
                                    Some(local.to_string()),
                                ));
                            }
                            match entry_of(path) {
                                Some(entry) => bind(names, entry, local),
                                None => items
                                    .bindings
                                    .push((local.to_string(), vec![imported.to_string()])),
                            }
                        }
                        None => match entry_of(path) {
                            Some(entry) => bind(names, entry, imported),
                            None => items
                                .bindings
                                .push((imported.to_string(), vec![imported.to_string()])),
                        },
                    }
                }
            } else if t[i].tok.is_kw("type") {
                // `type NAME<…> = …;`, the name being a macro variable or not.
                let named_by_variable = t.get(i + 1).is_some_and(|x| x.tok.is_punct('$'));
                let mut k = i + 2 + usize::from(named_by_variable);
                if t.get(k).is_some_and(|x| x.tok.is_punct('<')) {
                    k = skip_angles(t, k + 1);
                }
                if !t.get(k).is_some_and(|x| x.tok.is_punct('=')) {
                    continue;
                }
                let stop = (k..t.len())
                    .find(|&j| t[j].tok.is_punct(';'))
                    .unwrap_or(t.len());
                let mentioned = t[k + 1..stop]
                    .iter()
                    .enumerate()
                    .filter_map(|(j, x)| {
                        let name = x.tok.name()?;
                        if x.tok.is_kw("Self") {
                            // `Self` here is a listed type: its own name.
                            self_of
                                .get(f)
                                .and_then(|s| s.get(k + 1 + j).copied().flatten())
                                .map(|k| {
                                    held[k]
                                        .0
                                        .rsplit("::")
                                        .next()
                                        .unwrap_or_default()
                                        .to_string()
                                })
                        } else {
                            Some(name.to_string())
                        }
                    })
                    .collect();
                if named_by_variable {
                    items.variable.push((f, t[i].line, "type", mentioned));
                    continue;
                }
                let Some(x) = t.get(i + 1).and_then(|x| x.tok.name()) else {
                    continue;
                };
                items.bindings.push((x.to_string(), mentioned));
            }
        }
    }
}

/// A name bound to a name: by name, across the files, until nothing new is
/// bound.
fn resolve(names: &mut [(String, Vec<String>)], bindings: &[(String, Vec<String>)]) {
    let mut changed = true;
    while changed {
        changed = false;
        for (local, mentioned) in bindings {
            for (_, ns) in names.iter_mut() {
                if mentioned.iter().any(|m| ns.contains(m)) && !ns.contains(local) {
                    ns.push(local.clone());
                    changed = true;
                }
            }
        }
    }
}

/// Binds `name` to the type an entry names, once.
fn bind(names: &mut [(String, Vec<String>)], entry: &str, name: &str) {
    if let Some((_, ns)) = names.iter_mut().find(|(e, _)| e == entry)
        && !ns.iter().any(|n| n == name)
    {
        ns.push(name.to_string());
    }
}

/// The name a `use` leaf at `end` is bound to by `as`, when it is: `None`
/// without `as`; `Some(None)` for `as $x`, a name a macro passes; else the name.
fn alias_at(t: &[Token], end: usize) -> Option<Option<&str>> {
    t.get(end + 1).filter(|x| x.tok.name() == Some("as"))?;
    Some(if t.get(end + 2).is_some_and(|x| x.tok.is_punct('$')) {
        None
    } else {
        t.get(end + 2).and_then(|x| x.tok.name())
    })
}

/// The names of the standard library's preludes, and of the primitive types,
/// which are written as paths too (`u8::MAX`, `str::from_utf8`). A path rooted
/// in one of these is never a listed type's: they are the toolchain's. Unless
/// the crate binds the name itself (`type Vec = …`, `use … as Vec`), which
/// `Heads::vouches` reads.
const PRELUDE: &[&str] = &[
    "Any",
    "Cow",
    "ToOwned",
    "Box",
    "Clone",
    "PartialEq",
    "PartialOrd",
    "Eq",
    "Ord",
    "AsRef",
    "AsMut",
    "Into",
    "From",
    "Default",
    "Error",
    "Hash",
    "Hasher",
    "Iterator",
    "Copy",
    "Send",
    "Sized",
    "Sync",
    "Unpin",
    "drop",
    "Drop",
    "Fn",
    "FnMut",
    "FnOnce",
    "Option",
    "Some",
    "None",
    "Result",
    "Ok",
    "Err",
    "String",
    "Vec",
    "Ready",
    "Poll",
    "TryFrom",
    "TryInto",
    "FromIterator",
    "Future",
    "IntoFuture",
    "ToString",
    "str",
    "bool",
    "char",
    "u8",
    "u16",
    "u32",
    "u64",
    "u128",
    "usize",
    "i8",
    "i16",
    "i32",
    "i64",
    "i128",
    "isize",
    "f32",
    "f64",
];

/// The crate names the metadata gives, which the sources alone cannot: the
/// standard-tier crates beside this one (their files are read too, so a path
/// through one is judged segment by segment) and the dependencies (the lint
/// does not read them, and none of them can name a core type: a core crate is
/// not published, and a path dependency is kept inside `crates/`, where its
/// files are read). Empty without a metadata document (the old command line,
/// the unit tests): then no name is another crate's.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Crates {
    pub siblings: Vec<String>,
    pub externals: Vec<String>,
}

/// What the lint can vouch for in a crate, by name (the third REWORK's rule:
/// a withheld name after `::` is refused unless the path's head is proved to
/// be something other than a listed type, so the heads are allowlisted, not
/// the forms denied). A name is proven when it is:
/// - a type or module the standard crates declare (`struct`, `enum`, `trait`,
///   `union`, `mod`): whatever is below it is the crate's own, and a path
///   never dereferences;
/// - a name of the prelude; a name imported without `as` from `std`, `core`,
///   `alloc` or a dependency, which proves the whole path below it too (it is
///   theirs: `use std::thread; thread::Builder::new()`);
/// - a name imported without `as` from a core crate, when the core crates
///   declare that name as a type or a module and nowhere as a fn, a const, a
///   static or an alias: a const of a listed type is a path root into it
///   (`Ref::NULL`).
///
/// A name is never proven when the crate binds it another way: `type X`
/// (an alias, or an associated type declared in a trait or an impl), `use … as
/// X`, `const X`, `static X` (a const of a listed type is a path root into
/// it). A function's name is no such binding: a function has no associated
/// items. Nor is a name that is nothing of these: a generic parameter, a
/// projection, a name the lint cannot place.
#[derive(Debug, Default)]
struct Heads {
    types: HashSet<String>,
    modules: HashSet<String>,
    /// Every name bound to something else, wherever it is written.
    others: HashSet<String>,
    /// A name imported without `as` from a core crate, when the core crates
    /// declare that name as a type or a module and nowhere as a fn, a const,
    /// a static or an alias: a const of a listed type is a path root into it
    /// (`Ref::NULL`). What is below it is judged segment by segment.
    imported: HashSet<String>,
    /// A name imported from the toolchain or from a dependency (`use
    /// std::thread;`, `extern crate serde as sd;`): a root of theirs in
    /// another name, and everything below it is theirs.
    foreign: HashSet<String>,
    core_types: HashSet<String>,
    core_values: HashSet<String>,
    siblings: Vec<String>,
    externals: Vec<String>,
    /// The standard-tier files bind a name to a type through a macro variable
    /// (`type $x`, `use … as $x` in a rule): no identifier of theirs is
    /// proven then (`names_by_macro`).
    by_macro: bool,
    /// The same for the core crates' files: no segment below a core root is.
    core_by_macro: bool,
}

/// Whether any of the files binds a name to a type through a macro variable:
/// `type $x`, or `as $x` (a `use … as $x`). The name is a token of an
/// invocation, or of an expansion nested in one, and the lint cannot say
/// which name it bound or to what: a type alias so made can be anything's,
/// under a prelude name's or a crate root's included (rustc accepts `pub type
/// std<A> = A;` at a crate's root). So when a crate does this, nothing it
/// names is proven: the remedy is to bind names without a macro. No real
/// crate does (measured: nucleus-wire, nucleus-sql, the core crates and the
/// gate's cost file hold no such rule).
fn names_by_macro(tokens: &[Vec<Token>]) -> bool {
    tokens.iter().any(|t| {
        (0..t.len().saturating_sub(1)).any(|i| {
            (t[i].tok.is_kw("type") || t[i].tok.is_kw("as")) && t[i + 1].tok == Tok::Punct('$')
        })
    })
}

/// The names of the generic parameters the files declare, and whether one is
/// written as a macro variable. A generic parameter binds its name in the
/// type namespace inside its scope, and shadows whatever the name is
/// elsewhere: `fn g<std: IntoIterator<Item = BTree>>()` makes `std::Item::CAP`
/// the listed type's item, and `fn g<Vec: …>` does the same with a prelude
/// name. So every such name is one the lint can never prove, crate-wide, by
/// name as everywhere. The lists are those that follow `fn` (after its name,
/// or the keyword alone: a function pointer's), `impl`, the name of a
/// `struct`, `enum`, `union`, `trait` or `type` (an associated type's
/// included), a name a macro passes to one of those (`fn $n<`, `trait $n<`:
/// the item is made in a rule), and `for`. Each entry's name is the first
/// token of the entry, after any attribute on the parameter (`#[cfg(all())]
/// T`: the attribute's group is skipped). The list ends at the `>` that
/// closes it, counted outside every bracket: a const parameter's default
/// may hold one (`const N: bool = { 1 > 2 }`), and outside a bracket no
/// other `>` compiles there (rustc reads it as the list's own, or wants the
/// expression in braces).
/// With them the lint reads every binder of the type namespace: items
/// (proven by their declaration, or bound by `type`), `use` and `extern
/// crate` (by what they import), generic parameters and associated types
/// (never proven); a name made by macro proves nothing. A lifetime is no
/// name: its quote is a token of its own, and so the entry's first token.
fn generic_params(tokens: &[Vec<Token>]) -> (HashSet<String>, bool) {
    let mut names = HashSet::new();
    let mut by_macro = false;
    for t in tokens {
        for i in 0..t.len() {
            if t[i].tok != Tok::Punct('<') {
                continue;
            }
            let before = |k: usize| {
                t.get(i.checked_sub(k).unwrap_or(usize::MAX))
                    .map(|x| &x.tok)
            };
            let item_kw = |x: &Tok| {
                x.is_kw("struct")
                    || x.is_kw("enum")
                    || x.is_kw("union")
                    || x.is_kw("trait")
                    || x.is_kw("type")
                    || x.is_kw("fn")
            };
            // Which token before the `<` is the keyword that opens the list:
            // the one just before (`impl<`, `fn<`, `for<`), the one before the
            // item's name (`fn name<`, `struct Name<`), or the one before a
            // `$name` (`fn $n<`: the name is two tokens, `$` and `n`).
            let keyword_at = |k: usize| before(k).is_some_and(item_kw);
            let (opens_a_list, list_in_a_rule) = match before(1) {
                Some(x) if x.is_kw("impl") || x.is_kw("for") || x.is_kw("fn") => (true, false),
                Some(x) if x.name().is_some() => match before(2) {
                    Some(Tok::Punct('$')) => (keyword_at(3), true),
                    _ => (keyword_at(2), false),
                },
                None => (true, false),
                _ => (false, false),
            };
            if !opens_a_list {
                continue;
            }
            if list_in_a_rule {
                // The item's parameters are written in a rule: the lint cannot
                // know which names they take.
                by_macro = true;
            }
            let close = close_of_list(t, i);
            let mut angles = 0usize; // `<…>` below the list's own, outside brackets
            let mut brackets = 0usize; // `(…)`, `[…]`, `{…}`
            let mut start_of_entry = true;
            let mut k = i + 1;
            while k < close {
                let x = &t[k].tok;
                let prev = &t[k - 1].tok;
                match x {
                    Tok::Punct('(') | Tok::Punct('[') | Tok::Open => brackets += 1,
                    Tok::Punct(')') | Tok::Punct(']') | Tok::Close => {
                        brackets = brackets.saturating_sub(1)
                    }
                    Tok::Punct('<') if brackets == 0 => angles += 1,
                    Tok::Punct('>')
                        if brackets == 0 && !prev.is_punct('-') && !prev.is_punct('=') =>
                    {
                        angles = angles.saturating_sub(1)
                    }
                    _ => {}
                }
                if *x == Tok::Punct(',') && brackets == 0 && angles == 0 {
                    start_of_entry = true;
                    k += 1;
                    continue;
                }
                if !start_of_entry {
                    k += 1;
                    continue;
                }
                // An attribute on the parameter (`#[cfg(all())] T`): its group
                // is not the name; the name follows it.
                if *x == Tok::Punct('#')
                    && matches!(
                        t.get(k + 1).map(|y| &y.tok),
                        Some(Tok::Punct('[')) | Some(Tok::Punct('!'))
                    )
                {
                    let open = k + usize::from(t[k + 1].tok == Tok::Punct('!')) + 1;
                    if let Some((_, end)) = group_after(t, open) {
                        k = end + 1;
                        continue;
                    }
                    break;
                }
                start_of_entry = false;
                if *x == Tok::Punct('$') {
                    by_macro = true; // the parameter's name is a macro variable: `fn g<$t: …>`
                } else if !x.is_kw("const")
                    && let Some(n) = x.name()
                {
                    names.insert(n.to_string());
                }
                k += 1;
            }
        }
    }
    (names, by_macro)
}

/// The `>` that closes the generic-parameter list that opens at `i`, with
/// `<` and `>` counted only outside `(…)`, `[…]` and `{…}`: a const
/// parameter's default may hold either (`const N: bool = { 1 > 2 }`, `const
/// N: [u8; (1 > 2) as usize]`). `->` and `=>` close nothing. The end of the
/// tokens when nothing closes it.
fn close_of_list(t: &[Token], i: usize) -> usize {
    let mut angles = 1usize;
    let mut brackets = 0usize;
    let mut k = i + 1;
    while k < t.len() {
        let prev = &t[k - 1].tok;
        match &t[k].tok {
            Tok::Punct('(') | Tok::Punct('[') | Tok::Open => brackets += 1,
            Tok::Punct(')') | Tok::Punct(']') | Tok::Close => brackets = brackets.saturating_sub(1),
            Tok::Punct('<') if brackets == 0 => angles += 1,
            Tok::Punct('>') if brackets == 0 && !prev.is_punct('-') && !prev.is_punct('=') => {
                angles -= 1;
                if angles == 0 {
                    return k;
                }
            }
            _ => {}
        }
        k += 1;
    }
    t.len()
}

impl Heads {
    fn build(sources: &[Vec<Token>], core: &[Vec<Token>], crates: &Crates) -> Heads {
        let (types, modules, mut others) = declared(sources);
        let (generic, generic_by_macro) = generic_params(sources);
        others.extend(generic);
        let (core_types, core_modules, core_values) = declared(core);
        let mut h = Heads {
            types,
            modules,
            others,
            imported: HashSet::new(),
            foreign: HashSet::new(),
            core_types,
            core_values,
            siblings: crates.siblings.clone(),
            externals: crates.externals.clone(),
            by_macro: names_by_macro(sources) || generic_by_macro,
            core_by_macro: names_by_macro(core),
        };
        h.core_types.extend(core_modules);
        for t in sources {
            for i in 0..t.len() {
                if t[i].tok.is_kw("use") {
                    let leading = usize::from(t.get(i + 1).is_some_and(|x| x.tok == Tok::Colons));
                    let mut leaves = Vec::new();
                    tree(t, i + 1 + leading, "", &mut leaves);
                    for (path, _, end) in leaves {
                        let path = path.trim_start_matches(':');
                        let Some((root, _)) = path.split_once("::") else {
                            continue; // a crate root imported whole, or a bare name
                        };
                        let name = path.rsplit("::").next().unwrap_or_default();
                        if name == "*" {
                            continue;
                        }
                        match alias_at(t, end) {
                            // `use … as X`: the crate binds the name it writes
                            // (`use std::sync::Arc as StdArc;` binds `StdArc`,
                            // not `Arc`), and a bound name is never proven.
                            Some(Some(local)) => {
                                h.others.insert(local.to_string());
                            }
                            // A name a macro passes: refused where it is written.
                            Some(None) => {}
                            None if matches!(
                                h.root(root),
                                Some(Root::Std) | Some(Root::External)
                            ) =>
                            {
                                h.foreign.insert(name.to_string());
                            }
                            None if h.root(root) == Some(Root::Sibling) => {
                                h.imported.insert(name.to_string());
                            }
                            // From a core crate: a type or a module of it, and
                            // nothing else.
                            None if root != "crate"
                                && root != "self"
                                && root != "super"
                                && h.core_types.contains(name)
                                && !h.core_values.contains(name) =>
                            {
                                h.imported.insert(name.to_string());
                            }
                            None => {}
                        }
                    }
                } else if t[i].tok.is_kw("extern")
                    && t.get(i + 1).is_some_and(|x| x.tok.is_kw("crate"))
                {
                    // `extern crate name;`, `extern crate name as other;`: the
                    // toolchain's or a dependency's, under whichever name.
                    let Some(n) = t.get(i + 2).and_then(|x| x.tok.name()) else {
                        continue;
                    };
                    let bound = match alias_at(t, i + 2) {
                        Some(Some(x)) => Some(x),
                        Some(None) => None, // a name a macro passes
                        None => Some(n),
                    };
                    if let Some(x) = bound
                        && matches!(h.root(n), Some(Root::Std) | Some(Root::External))
                    {
                        h.foreign.insert(x.to_string());
                    }
                }
            }
        }
        h
    }

    /// What a path's first segment is.
    fn root(&self, name: &str) -> Option<Root> {
        if name == "std" || name == "core" || name == "alloc" {
            Some(Root::Std)
        } else if CRATES.contains(&name) {
            Some(Root::Core)
        } else if self.siblings.iter().any(|s| s == name) {
            Some(Root::Sibling)
        } else if self.externals.iter().any(|s| s == name) {
            Some(Root::External)
        } else {
            None
        }
    }

    /// Whether `name` is proved not to be a listed type, or anything a listed
    /// type hides behind. `listed` says whether a name is a name of a listed
    /// type: such a name is the short form's to judge, never proven here.
    fn vouches(&self, name: &str, listed: &dyn Fn(&str) -> Option<usize>) -> bool {
        if listed(name).is_some() || self.others.contains(name) || self.by_macro {
            return false;
        }
        self.types.contains(name)
            || self.modules.contains(name)
            || PRELUDE.contains(&name)
            || self.imported.contains(name)
            || self.foreign.contains(name)
    }

    /// Whether a path rooted at `name` is the toolchain's or a dependency's
    /// whole: the root itself, or a name imported from there.
    fn foreign_root(&self, name: &str) -> bool {
        // A name the crate binds another way is not the root's here, wherever
        // it stands: `fn g<std: …>` binds `std`, as `use std::thread as std;`
        // would, and the path below it is the parameter's.
        !self.others.contains(name)
            && !self.by_macro
            && (matches!(self.root(name), Some(Root::Std) | Some(Root::External))
                || self.foreign.contains(name))
    }
}

/// The kind of a path's root.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Root {
    Std,
    Core,
    Sibling,
    External,
}

impl Heads {
    /// Whether the core crates declare `name` as a type or a module and
    /// nowhere as a fn, a const, a static or an alias: then what is written
    /// below it in a core-rooted path is that module's or that type's own.
    fn core_vouches(&self, name: &str) -> bool {
        !self.core_by_macro && self.core_types.contains(name) && !self.core_values.contains(name)
    }
}

/// A path read back from its last segment: the token of its head, and in
/// order the tokens of the segments after it, the last of them included.
#[derive(Debug)]
struct Path {
    head: usize,
    segs: Vec<usize>,
    /// Written `::name::…`: its head is an item of the crate's own root, as
    /// `crate::name` is.
    absolute: bool,
}

/// The `<` that the `>` at `close` closes, skipping a return arrow's `>`
/// on the way (`Box<dyn Fn() -> u8>`).
fn open_angle(t: &[Token], close: usize) -> Option<usize> {
    let mut depth = 0usize;
    for j in (0..=close).rev() {
        if t[j].tok.is_punct('>') {
            if !t
                .get(j.wrapping_sub(1))
                .is_some_and(|x| x.tok.is_punct('-'))
            {
                depth += 1;
            }
        } else if t[j].tok.is_punct('<') {
            // A `<` before any `>` it closes: this `>` closes nothing.
            depth = depth.checked_sub(1)?;
            if depth == 0 {
                return Some(j);
            }
        }
    }
    None
}

/// The name whose generic arguments the `>` at `gt` closes, when it does
/// (`X<…>::`, `X::<…>::`): a path's segment, not a bracket. `None` for a
/// bracket that starts a path (`<…>::`) or follows anything but a name.
fn closes_args(t: &[Token], gt: usize) -> Option<usize> {
    let lt = open_angle(t, gt)?;
    if t.get(lt.checked_sub(1).unwrap_or(usize::MAX))
        .is_some_and(|x| x.tok == Tok::Colons)
    {
        lt.checked_sub(2)
    } else {
        lt.checked_sub(1)
    }
    .filter(|&x| t.get(x).is_some_and(|n| n.tok.name().is_some()))
}

/// The path of which the token at `end` is the last segment (its name, or
/// the `>` closing its generic arguments), read back to its head. `None` when
/// the path is rooted in a bracket (`<…>::Name::…`), in a macro variable
/// (`$x::…`), or in anything that is not a name (`$($a)* :: …`): nothing of
/// it can be vouched for. `$crate` is the crate's own root. A `::` that no
/// name precedes opens an absolute path (`-> ::core::option::Option<u8>`:
/// the `>` of a return arrow is no bracket).
fn path_back(t: &[Token], end: usize) -> Option<Path> {
    let mut segs = Vec::new();
    let mut p = end;
    loop {
        let name_at = if t[p].tok.is_punct('>') {
            let lt = open_angle(t, p)?;
            if t.get(lt.checked_sub(1).unwrap_or(usize::MAX))
                .is_some_and(|x| x.tok == Tok::Colons)
            {
                lt.checked_sub(2)? // `X::<…>`
            } else {
                lt.checked_sub(1)? // `X<…>`
            }
        } else {
            p
        };
        t.get(name_at).and_then(|x| x.tok.name())?;
        let var = t
            .get(name_at.checked_sub(1).unwrap_or(usize::MAX))
            .is_some_and(|x| x.tok.is_punct('$'));
        if var && t[name_at].tok.name() != Some("crate") {
            return None; // a macro variable
        }
        segs.push(name_at);
        let before = name_at.checked_sub(1).unwrap_or(usize::MAX);
        let absolute = |segs: &mut Vec<usize>| {
            segs.pop();
            segs.reverse();
            Path {
                head: name_at,
                segs: std::mem::take(segs),
                absolute: true,
            }
        };
        if !t.get(before).is_some_and(|x| x.tok == Tok::Colons) {
            segs.pop();
            segs.reverse();
            return Some(Path {
                head: name_at,
                segs,
                absolute: false,
            });
        }
        let r = before.checked_sub(1)?;
        // A segment is a name that is no keyword, or one of the roots `crate`,
        // `self`, `super`, or `Self` (`x as ::core::…`: `as` opens an absolute
        // path, it is no segment).
        if t[r].tok.name().is_some_and(|n| {
            !KEYWORDS.contains(&n) || matches!(n, "crate" | "self" | "super" | "Self")
        }) {
            p = r;
            continue;
        }
        // The `>` of a return arrow opens an absolute path too; any other `>`
        // here closes generic arguments attached to a name (`X<…>::Name::…`
        // goes on to `X`), or is a bracket (`<…>::Name::…`: `closes_args`
        // says so), and nothing can be vouched for.
        if t[r].tok.is_punct('>') && !is_arrow_before(t, r + 1) {
            closes_args(t, r)?;
            p = r;
            continue;
        }
        // What else can precede a `::` joins a path the lint cannot read: `$`,
        // a closing delimiter, and a repetition's operator (which follows
        // one: elsewhere `+`, `?` and `*` are operators, and an absolute path
        // may follow an operator).
        let closes = |k: usize| {
            matches!(
                t.get(k).map(|x| &x.tok),
                Some(Tok::Punct(')') | Tok::Punct(']') | Tok::Close)
            )
        };
        if matches!(
            t[r].tok,
            Tok::Punct('$') | Tok::Punct(')') | Tok::Punct(']') | Tok::Close
        ) || (matches!(t[r].tok, Tok::Star | Tok::Punct('+') | Tok::Punct('?'))
            && r.checked_sub(1).is_some_and(closes))
        {
            return None;
        }
        // A keyword, an arrow, an operator, a delimiter: `::name::…`.
        return Some(absolute(&mut segs));
    }
}

/// Why a path is not one the lint can vouch for: the segment that is not
/// proven (its token), the path's head, and the path as written.
#[derive(Debug, Clone)]
struct Unproven {
    seg: usize,
    path: String,
    /// The head is a bracket or a macro variable, so there is no segment to name.
    headless: bool,
    /// The files bind names by macro (`Heads::by_macro`): no name would do.
    by_macro: bool,
}

/// What a path's segments are judged against: the file, the listed types by
/// token and by name, the proven heads, and the allowlist (for a core-rooted
/// path).
struct Judge<'a> {
    t: &'a [Token],
    listed: &'a dyn Fn(usize) -> Option<usize>,
    listed_name: &'a dyn Fn(&str) -> Option<usize>,
    heads: &'a Heads,
    allow: &'a [String],
    inherent: &'a Inherent,
}

impl Judge<'_> {
    /// Whether every segment of the path `p` is proved not to be a listed
    /// type or anything a listed type hides behind (`Heads`). The last segment
    /// is judged too when `judge_last` (an impl's self type), and left out
    /// when it is the withheld name itself. A listed type's own name as the
    /// head is the short form's to judge: proven when nothing stands between
    /// it and the last segment, unproven when something does (`BTree::Me::open`).
    /// A core crate's root proves the path only when the allowlist admits it
    /// whole and every segment after the root is a module or a type the core
    /// crates declare.
    fn vouched(&self, p: &Path, judge_last: bool) -> Result<(), Unproven> {
        let (t, heads) = (self.t, self.heads);
        let name = |k: usize| t[k].tok.name().unwrap_or_default();
        let path = std::iter::once(p.head)
            .chain(p.segs.iter().copied())
            .map(name)
            .collect::<Vec<_>>()
            .join("::");
        let fail = |seg: usize, headless: bool| Unproven {
            seg,
            path: path.clone(),
            headless,
            by_macro: false, // set where the judge is called, when it is why
        };
        let judged: Vec<usize> = if judge_last {
            p.segs.clone()
        } else {
            p.segs[..p.segs.len().saturating_sub(1)].to_vec()
        };
        let self_head = t[p.head].tok.is_kw("Self");
        if self_head && (self.listed)(p.head).is_some() {
            // The listed type's own `Self`: the short form's, and the chain's.
            return if judged.is_empty() {
                Ok(())
            } else {
                Err(fail(judged[0], false))
            };
        }
        if !self_head && (self.listed)(p.head).is_some() {
            return if judged.is_empty() {
                Ok(())
            } else {
                Err(fail(judged[0], false))
            };
        }
        if p.absolute && p.segs.is_empty() {
            return Ok(()); // `::CAP`: an item of the crate's own root
        }
        if self_head {
            // `Self::w` is the impl's own (or the trait's); between `Self` and
            // the name, a segment may be the listed type: `type Me = BTree;`
            // is legal in any impl, for a resolved type as for a generic
            // parameter, so each is judged as under a root of this crate.
            for k in judged {
                if !heads.vouches(name(k), self.listed_name) {
                    return Err(fail(k, false));
                }
            }
            return Ok(());
        }
        if heads.by_macro {
            // A name bound by macro can be anything, a crate root's included:
            // nothing here is proven.
            return Err(fail(p.head, false));
        }
        if heads.foreign_root(name(p.head)) {
            return Ok(()); // the toolchain's or a dependency's, whole
        }
        match heads.root(name(p.head)) {
            // A root `foreign_root` did not vouch for: the crate binds its name
            // (`fn g<std: …>`, `use std::sync::Arc as std;`), and the path is
            // what it bound it to.
            Some(Root::Std) | Some(Root::External) => Err(fail(p.head, false)),
            Some(Root::Core) => {
                for k in p.segs.iter().take(p.segs.len().saturating_sub(1)) {
                    if !heads.core_vouches(name(*k)) {
                        return Err(fail(*k, false));
                    }
                }
                if admits(&path, self.allow, self.inherent) {
                    Ok(())
                } else {
                    // Not admitted: the path rule reports it. It says so here
                    // too, for a path that rule stopped before (a turbofish).
                    Err(fail(*p.segs.last().unwrap_or(&p.head), false))
                }
            }
            Some(Root::Sibling) | None => {
                let head_ok = heads.root(name(p.head)).is_some()
                    || matches!(name(p.head), "crate" | "self" | "super")
                    || heads.vouches(name(p.head), self.listed_name);
                if !head_ok {
                    return Err(fail(p.head, false));
                }
                for k in judged {
                    if !heads.vouches(name(k), self.listed_name) {
                        return Err(fail(k, false));
                    }
                }
                Ok(())
            }
        }
    }
}

/// For each token, whether it is inside the transcriber of a `macro_rules!`
/// rule (the group after `=>`, and anything nested in it).
fn transcribers(t: &[Token]) -> Vec<bool> {
    let mut out = vec![false; t.len()];
    let mut open: Vec<(char, bool)> = Vec::new();
    for i in 0..t.len() {
        out[i] = open.last().map(|s| s.1).unwrap_or(false);
        if let Some((d, true)) = t[i].tok.delim() {
            let rules = t
                .get(i.wrapping_sub(1))
                .is_some_and(|x| x.tok.name().is_some())
                && t.get(i.wrapping_sub(2))
                    .is_some_and(|x| x.tok.is_punct('!'))
                && t.get(i.wrapping_sub(3))
                    .is_some_and(|x| x.tok.is_kw("macro_rules"));
            let arrow = t
                .get(i.wrapping_sub(1))
                .is_some_and(|x| x.tok.is_punct('>'))
                && t.get(i.wrapping_sub(2))
                    .is_some_and(|x| x.tok.is_punct('='));
            open.push((d, !rules && (arrow || out[i])));
        } else if let Some((d, false)) = t[i].tok.delim()
            && let Some(k) = open.iter().rposition(|s| s.0 == d)
        {
            open.truncate(k);
        }
    }
    out
}

/// Every rule of every `macro_rules!` in the file: the range inside its
/// transcriber, and the names its matcher binds (`$x` in the matcher, as a
/// parameter or in a repetition). A metavariable exists only where a matcher
/// binds it: `$root_page` written in a rule whose matcher binds no
/// `root_page` is transcribed as the two tokens `$` `root_page`, which the
/// macro's own invocation then hands on as tokens.
fn rule_bindings(t: &[Token]) -> Vec<(usize, usize, HashSet<String>)> {
    let mut out = Vec::new();
    for i in 0..t.len() {
        if !t[i].tok.is_kw("macro_rules")
            || !t.get(i + 1).is_some_and(|x| x.tok.is_punct('!'))
            || !t
                .get(i + 3)
                .is_some_and(|x| x.tok.delim().is_some_and(|(_, open)| open))
        {
            continue;
        }
        let Some((rules_start, rules_end)) = group_after(t, i + 3) else {
            continue;
        };
        let mut m = rules_start;
        while m < rules_end {
            // A rule: a matcher group, `=>`, a transcriber group.
            if let Some((_, m_end)) = group_after(t, m)
                && t.get(m_end + 1).is_some_and(|x| x.tok.is_punct('='))
                && t.get(m_end + 2).is_some_and(|x| x.tok.is_punct('>'))
                && let Some((t_start, t_end)) = group_after(t, m_end + 3)
            {
                // The matcher of this rule alone: a later rule's set is its
                // own, not the macro's from its first rule.
                let bound: HashSet<String> = t[m..m_end]
                    .iter()
                    .enumerate()
                    .filter(|(k, x)| {
                        x.tok.is_punct('$')
                            && !t[k + m + 1].tok.is_kw("crate")
                            && t[k + m + 1].tok.name().is_some()
                    })
                    .filter_map(|(k, _)| t[k + m + 1].tok.name().map(str::to_string))
                    .collect();
                out.push((t_start, t_end, bound));
                m = t_end + 1;
            } else {
                m += 1;
            }
        }
    }
    out
}

/// Every macro invocation in the file: its name, the line, and the token
/// range of its arguments (just past the opening delimiter, the closing one).
fn invocations(t: &[Token]) -> Vec<(String, usize, usize, usize)> {
    let mut out = Vec::new();
    for i in 0..t.len() {
        if let Some(n) = t[i].tok.name()
            && !KEYWORDS.contains(&n)
            && t.get(i + 1).is_some_and(|x| x.tok.is_punct('!'))
            && let Some((start, end)) = group_after(t, i + 2)
        {
            out.push((n.to_string(), t[i].line, start, end));
        }
    }
    out
}

/// The names the files declare as a type or a module, and the names they bind
/// to something else (`type`, `const`, `static`), by name and wherever they
/// are written: a keyword and the name after it. The `'static` lifetime is no
/// keyword: its quote is a token of its own before it. An associated type declared
/// in a trait or an impl is `type X`: a name bound to something the lint
/// cannot place.
fn declared(tokens: &[Vec<Token>]) -> (HashSet<String>, HashSet<String>, HashSet<String>) {
    let mut types = HashSet::new();
    let mut modules = HashSet::new();
    let mut others = HashSet::new();
    for t in tokens {
        for i in 0..t.len() {
            let Some(kw) = t[i].tok.name() else {
                continue;
            };
            // `'static` is a lifetime: its quote is a token of its own just
            // before. Read as the keyword, the name after it (`&'static
            // std::thread::…`) would be taken for a static's.
            if kw == "static" && i > 0 && t[i - 1].tok == Tok::Other {
                continue;
            }
            let mut j = i + 1;
            if t.get(j).is_some_and(|x| x.tok.is_kw("mut")) {
                j += 1; // `static mut X`
            }
            let Some(name) = t.get(j).and_then(|x| x.tok.name()) else {
                continue; // `const fn`
            };
            match kw {
                "struct" | "enum" | "trait" | "union" => {
                    types.insert(name.to_string());
                }
                "mod" => {
                    modules.insert(name.to_string());
                }
                // Not `fn`: a function has no associated items, so a name that
                // is a function's elsewhere hides no listed type behind a path
                // (`mod catalog` and `fn catalog(&self)` are both common).
                "type" | "const" | "static" => {
                    others.insert(name.to_string());
                }
                _ => {}
            }
        }
    }
    (types, modules, others)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Violation {
    pub line: usize,
    pub msg: String,
}

/// The lint on the files of one crate, in order: for each, its violations.
/// They are judged together: the names a listed type goes under, and the
/// macros the crate defines, are read from all of them. Each path is as the
/// caller names the file (relative to the current directory or absolute);
/// the target of an `include!` or `#[path = …]` is judged against it
/// (`target_problem`). The unit tests' entry point without the core crates'
/// sources; `run` goes through `check_files_with`.
#[cfg(test)]
pub fn check_files(
    files: &[(&str, &str)],
    allow: &[String],
    inherent: &Inherent,
) -> Vec<Vec<Violation>> {
    let tokens: Vec<Vec<Token>> = files.iter().map(|(_, src)| lex(src)).collect();
    let_paths(&tokens, files, allow, inherent, &[], &Crates::default())
}

/// `check_files` with the core crates' sources: the names they give a listed
/// type are read from them too (`aliases`).
fn check_files_with(
    core: &[Vec<Token>],
    files: &[(&str, &str)],
    allow: &[String],
    inherent: &Inherent,
    crates: &Crates,
) -> Vec<Vec<Violation>> {
    let tokens: Vec<Vec<Token>> = files.iter().map(|(_, src)| lex(src)).collect();
    let_paths(&tokens, files, allow, inherent, core, crates)
}

/// `check_files` with the core crates' sources, each lexed here (the unit
/// tests' entry point for those).
#[cfg(test)]
pub fn check_files_core(
    core: &[&str],
    files: &[(&str, &str)],
    allow: &[String],
    inherent: &Inherent,
) -> Vec<Vec<Violation>> {
    let tokens: Vec<Vec<Token>> = files.iter().map(|(_, src)| lex(src)).collect();
    let_paths(
        &tokens,
        files,
        allow,
        inherent,
        &core.iter().map(|src| lex(src)).collect::<Vec<_>>(),
        &Crates::default(),
    )
}

fn let_paths(
    tokens: &[Vec<Token>],
    files: &[(&str, &str)],
    allow: &[String],
    inherent: &Inherent,
    core: &[Vec<Token>],
    crates: &Crates,
) -> Vec<Vec<Violation>> {
    let paths: Vec<&str> = files.iter().map(|(path, _)| *path).collect();
    check_all(tokens, Some(&paths), allow, inherent, core, crates)
}

/// `check_files` on files already lexed. Without `paths`, the targets of an
/// `include!` or a `#[path = …]` are not judged (the unit tests' entry point).
fn check_all(
    tokens: &[Vec<Token>],
    paths: Option<&[&str]>,
    allow: &[String],
    inherent: &Inherent,
    core: &[Vec<Token>],
    crates: &Crates,
) -> Vec<Vec<Violation>> {
    // Once for the crate: every file is judged against the same listed types,
    // the same macros and the same proven heads.
    let held = withheld(allow, inherent);
    let heads = Heads::build(tokens, core, crates);
    let (aliases, unfollowable, renames) = aliases(tokens, core, &held, &heads);
    let macros = macro_rules_defined(tokens);
    let macro_renames = macro_renames(tokens, &renames, &macros);
    tokens
        .iter()
        .enumerate()
        .map(|(f, t)| {
            let (mut violations, directives, calls) =
                scan(t, allow, inherent, &held, &aliases, &heads, &macros);
            violations.extend(unfollowable[f].iter().cloned());
            if let Some(paths) = paths {
                for d in directives {
                    let what = if d.path_attr { PATH } else { INCLUDE };
                    let problem = match d.literal.as_deref() {
                        Some(target) => target_problem(paths[f], Some(target)).map(|why| {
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
            }
            for call in calls {
                let rules = reached_rules(tokens, &macros, &call.name);
                if let Some(k) = call.k
                    && let Some(what) = call_reaches(tokens, &held, k, &rules)
                {
                    violations.push(Violation {
                        line: call.line,
                        msg: format!(
                            "macro `{}!` is invoked inside an impl for the listed type `{}`, and its body {what}: the lint cannot read a macro's expansion, so each item it reaches needs its own entry, or the code stays out of the macro",
                            call.name, held[k].0
                        ),
                    });
                }
                // In an impl whose self type the lint cannot resolve, the
                // same against every listed type: `Self` may be one of them.
                if call.k.is_none() && call.maybe {
                    for k in 0..held.len() {
                        if let Some(what) = call_reaches(tokens, &held, k, &rules) {
                            violations.push(Violation {
                                line: call.line,
                                msg: format!(
                                    "macro `{}!` is invoked inside an impl whose self type the lint cannot resolve to a type of its own, so `Self` there may be the listed type `{}`, and its body {what}: the lint cannot read a macro's expansion, so each item it reaches needs its own entry, or the code stays out of the macro",
                                    call.name, held[k].0
                                ),
                            });
                            break;
                        }
                    }
                }
            }
            violations.extend(macro_renames[f].iter().cloned());
            violations.sort_by_key(|v| v.line);
            violations
        })
        .collect()
}

/// The `use` items that rename a macro the crate defines (`use go as gg;`),
/// or rename again such a name, or rename whatever path a macro passes
/// (`use $p as gg;`). The lint follows a macro's rules by name, so a macro
/// under another name would be read as one of the toolchain's, with no rules
/// to judge; and a name bound by a variable path can hide a listed type. For
/// each file, its violations.
fn macro_renames(
    tokens: &[Vec<Token>],
    renames: &[Rename],
    macros: &HashMap<String, Vec<(usize, usize, usize)>>,
) -> Vec<Vec<Violation>> {
    let mut out = vec![Vec::new(); tokens.len()];
    // Every name that is a macro of the crate, or renames one.
    let mut renamed: HashSet<String> = macros.keys().cloned().collect();
    let mut done = vec![false; renames.len()];
    let mut changed = true;
    while changed {
        changed = false;
        for (n, (f, line, imported, local)) in renames.iter().enumerate() {
            if done[n] {
                continue;
            }
            let what = match (imported.is_empty(), local) {
                // `use $p as x;`
                (true, Some(x)) => Some(format!(
                    "`use $… as {x};` renames whatever path a macro passes, which can be a macro the crate defines or a listed type: the lint follows a macro's rules by its name and a type by the names it is given, so it cannot follow this one. A `use` whose path is a macro variable binds no other name"
                )),
                // `use $p as $x;`
                (true, None) => Some(
                    "`use $… as $…;` binds whatever path a macro passes to whatever name another passes, which can be a macro the crate defines or a listed type: the lint follows a macro's rules by its name and a type by the names it is given, so it cannot follow this one. A `use` whose path is a macro variable binds no other name".to_string(),
                ),
                // `use go as $x;`
                (false, None) if renamed.contains(imported) => Some(format!(
                    "`use {imported} as $…;` binds a macro the crate defines to a name a macro passes: the lint follows a macro's rules by its name, so it cannot follow this one. Call a macro by the name it was defined with"
                )),
                // `use go as gg;`
                (false, Some(x)) if renamed.contains(imported) => {
                    renamed.insert(x.clone());
                    Some(format!(
                        "`use {imported} as {x};` renames a macro the crate defines: the lint follows a macro's rules by its name, and under another name the macro would be read as one of the toolchain's, with no rules to judge. Call a macro by the name it was defined with"
                    ))
                }
                _ => None,
            };
            if let Some(msg) = what {
                done[n] = true;
                changed = true;
                out[*f].push(Violation { line: *line, msg });
            }
        }
    }
    out
}

/// A macro invocation: the macro's name, the line, the listed type when the
/// invocation sits inside an impl for one (then what the macro's rules do
/// with `Self` is judged), and whether it sits inside an impl whose self type
/// the lint cannot resolve (then the same is judged against every listed
/// type, as `Self` may be one).
#[derive(Debug, PartialEq, Eq)]
struct Call {
    name: String,
    line: usize,
    k: Option<usize>,
    maybe: bool,
}
/// Every `macro_rules! name { … }` in the crate's files: for each name, the
/// token ranges of its rules (file, start, end). Two macros of one name are
/// both kept: which one a call resolves to is not read here.
fn macro_rules_defined(tokens: &[Vec<Token>]) -> HashMap<String, Vec<(usize, usize, usize)>> {
    let mut out: HashMap<String, Vec<(usize, usize, usize)>> = HashMap::new();
    for (f, t) in tokens.iter().enumerate() {
        for i in 0..t.len() {
            if !t[i].tok.is_kw("macro_rules") || t.get(i + 1).is_none_or(|x| !x.tok.is_punct('!')) {
                continue;
            }
            let Some(name) = t.get(i + 2).and_then(|x| x.tok.name()) else {
                continue;
            };
            let Some((start, end)) = group_after(t, i + 3) else {
                continue;
            };
            out.entry(name.to_string())
                .or_default()
                .push((f, start, end));
        }
    }
    out
}

/// The range inside the group that opens at `i`, in any delimiter: just past
/// the opening one, and the index of the closing one.
fn group_after(t: &[Token], i: usize) -> Option<(usize, usize)> {
    let Some((open, true)) = t.get(i)?.tok.delim() else {
        return None;
    };
    let mut opened = vec![open];
    for (j, x) in t.iter().enumerate().skip(i + 1) {
        if let Some((d, is_open)) = x.tok.delim() {
            if is_open {
                opened.push(d);
            } else if opened.pop() != Some(d) {
                return None;
            }
            if opened.is_empty() {
                return Some((i + 1, j));
            }
        }
    }
    None
}

/// The rules a macro invocation reaches by name: those of every
/// `macro_rules!` of that name in the crate, and of every macro those invoke,
/// to any depth. A macro's expansion is never read, so what is written in a
/// rule lands where the call is, out of sight of the path rules.
fn reached_rules<'a>(
    tokens: &[Vec<Token>],
    macros: &'a HashMap<String, Vec<(usize, usize, usize)>>,
    name: &str,
) -> Vec<&'a (usize, usize, usize)> {
    let mut queue = vec![name];
    let mut seen: Vec<&str> = Vec::new();
    let mut rules = Vec::new();
    while let Some(name) = queue.pop() {
        if seen.contains(&name) {
            continue;
        }
        seen.push(name);
        for rule in macros.get(name).into_iter().flatten() {
            let (f, start, end) = *rule;
            let t = &tokens[f];
            for i in start..end {
                // Another macro invoked in these rules.
                if let Some(n) = t[i].tok.name()
                    && !KEYWORDS.contains(&n)
                    && t.get(i + 1).is_some_and(|x| x.tok.is_punct('!'))
                    && t.get(i + 2).is_some_and(|x| x.tok.delim().is_some())
                {
                    queue.push(n);
                }
            }
            rules.push(rule);
        }
    }
    rules
}

/// What the rules a macro invocation reaches do with `Self`, inside an impl
/// for listed type `k`: `Some(what)` when they reach an item of the type that
/// no entry admits, or pass `Self` on in a form the lint cannot follow.
fn call_reaches(
    tokens: &[Vec<Token>],
    held: &[(String, Vec<String>)],
    k: usize,
    rules: &[&(usize, usize, usize)],
) -> Option<&'static str> {
    const REACHES: &str = "reaches an item of the type through `Self`";
    const PASSES_NAME: &str =
        "reaches an item of the type through `Self` whose name a macro passes";
    const HANDS_ON: &str = "passes `Self` on in a form the lint cannot follow";
    let items = &held[k].1;
    for (f, start, end) in rules {
        let t = &tokens[*f];
        for i in *start..*end {
            if !t[i].tok.is_kw("Self") {
                continue;
            }
            let item = |at: usize| {
                t.get(at)
                    .and_then(|x| x.tok.name())
                    .is_some_and(|w| items.iter().any(|x| x == w))
            };
            let variable = |at: usize| t.get(at).is_some_and(|x| x.tok.is_punct('$'));
            let qualified = |at: usize| t.get(at).is_some_and(|x| x.tok == Tok::Colons);
            match t.get(i + 1).map(|x| &x.tok) {
                // `Self::open`, `Self::$f`
                Some(Tok::Colons) if item(i + 2) => return Some(REACHES),
                Some(Tok::Colons) if variable(i + 2) => return Some(PASSES_NAME),
                // `<Self>::CAP`, `<Self>::$f`
                Some(Tok::Punct('>')) if qualified(i + 2) && item(i + 3) => return Some(REACHES),
                Some(Tok::Punct('>')) if qualified(i + 2) && variable(i + 3) => {
                    return Some(PASSES_NAME);
                }
                // `Self { … }`, a struct literal.
                Some(Tok::Open) => {}
                // `<Self as Trait>::Out`, a trait's associated type.
                Some(x) if x.is_kw("as") => {}
                // `Self::open` with an item that is listed, `<Self>::CAP`
                // likewise, `Option<Self>`: nothing withheld.
                Some(Tok::Colons) | Some(Tok::Punct('>')) => {}
                Some(_) => return Some(HANDS_ON),
                None => {}
            }
        }
    }
    None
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
/// of a file that is not a `mod.rs`. That second base is an approximation:
/// rustc resolves the attribute from a directory deeper still when the
/// inline module is nested (`<directory>/<stem>/<module>/…`). That is
/// harmless in this direction: this base is the shallower one, so a target
/// found from it is inside the crate for rustc too, and the script lists
/// every `.rs` file there. A path with `..` that would leave the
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
    check_all(&[lex(src)], None, allow, inherent, &[], &Crates::default())
        .into_iter()
        .next()
        .unwrap_or_default()
}

/// The lint without the core crates' sources: the associated-item rule is off.
/// The entry point of the eight original unit tests; the script always passes
/// the sources and goes through `check_files`.
#[cfg(test)]
pub fn check(src: &str, allow: &[String]) -> Vec<Violation> {
    check_with(src, allow, &Inherent::default())
}

/// One file: its violations, the `include!` and `#[path = …]` it holds, and
/// the macros it invokes inside an impl for a listed type (`Call`). `held` is
/// `withheld` for the crate, `heads` its proven names and `macros` the macros
/// it defines, each computed once for all of its files.
fn scan(
    t: &[Token],
    allow: &[String],
    inherent: &Inherent,
    held: &[(String, Vec<String>)],
    aliases: &Aliases,
    heads: &Heads,
    macros: &HashMap<String, Vec<(usize, usize, usize)>>,
) -> (Vec<Violation>, Vec<Directive>, Vec<Call>) {
    let ctx = contexts(t);
    let transcriber = transcribers(t);
    let (self_of, self_maybe) = self_types(t, aliases, heads);
    // The listed type a name at `i` is a name of: its own segment, another
    // name the crate gives it, or `Self` inside an impl for it.
    let listed = |i: usize| {
        if t[i].tok.is_kw("Self") {
            self_of[i]
        } else {
            t[i].tok.name().and_then(|n| aliases.listed(n))
        }
    };
    let listed_name = |n: &str| aliases.listed(n);
    // The listed types a name is withheld from.
    let owners = |w: &str| {
        held.iter()
            .enumerate()
            .filter(|(_, (_, items))| items.iter().any(|x| x == w))
            .map(|(k, _)| k)
            .collect::<Vec<_>>()
    };
    // Every withheld name inside the invocation of a macro the crate defines,
    // wherever it stands: a rule can match a literal prefix or suffix
    // (`x::$m:ident`, `< $m:ident`) or take the tokens whole, so no position
    // is free. One thing alone is not a name given: a metavariable's own
    // name, written in a rule whose matcher binds it (`$root_page` in a
    // transcriber where `$root_page` is a parameter: the invocation hands a
    // variable on). A `$` anywhere else is a token given: in an invocation at
    // the crate's level (`call!(t, $ root_page)` for `$d:tt $m:ident`), and in
    // a rule whose matcher binds no such name (`call!($e, $root_page)` in a
    // rule whose matcher binds only `e`: rustc transcribes the two tokens).
    // The name of a nested invocation is given too: a crate macro's matcher
    // sees its argument tokens as they are, and a rule can match `name !()`
    // (`call!(t, root_page!())` for `$m:ident !()`), whatever macros exist.
    let macro_given: Vec<Option<(String, usize)>> = {
        let mut given = vec![None; t.len()];
        let in_rule = transcribers(t);
        let bindings = rule_bindings(t);
        for (n, line, start, end) in invocations(t) {
            if !macros.contains_key(&n) {
                continue;
            }
            for j in start..end {
                let own_name = in_rule[j]
                    && t.get(j.wrapping_sub(1))
                        .is_some_and(|x| x.tok.is_punct('$'))
                    && t[j].tok.name().is_some_and(|name| {
                        bindings
                            .iter()
                            .any(|(from, to, bound)| *from <= j && j < *to && bound.contains(name))
                    });
                if own_name {
                    continue;
                }
                if let Some(w) = t[j].tok.name()
                    && !owners(w).is_empty()
                {
                    given[j] = Some((n.clone(), line)); // the innermost invocation wins
                }
            }
        }
        given
    };
    let mut out = Vec::new();
    let mut directives = Vec::new();
    let mut calls: Vec<Call> = Vec::new();
    // The `::` of every segment the short form or a chain judged (the first
    // after a root, then each further one): each is judged once, and rule I
    // leaves a `>::` alone that one of them reached.
    let mut walked: Vec<usize> = Vec::new();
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
        // A name of a listed type handed to a macro as an argument
        // (`call!(BTree)`, `call!(Self)`, `call!(crate::shim::BTree)`): a macro
        // can step from it into an associated item (`$t::open`) that is then
        // written nowhere. A name that continues into a path (`BTree::new()`,
        // `BTree::<u8>::new()`) or is a generic argument (`Vec<BTree>`,
        // `size_of::<BTree>()`) is ordinary use of a listed type.
        if ctx[i] == Ctx::Args
            && let Some(k) = listed(i)
            && next != Some(&Tok::Colons)
            && !t
                .get(i.checked_sub(1).unwrap_or(usize::MAX))
                .is_some_and(|p| p.tok.is_punct('<'))
        {
            let shown = if tok.is_kw("Self") {
                "Self"
            } else {
                tok.name().unwrap_or_default()
            };
            out.push(Violation {
                line,
                msg: format!(
                    "`{shown}` is a name for the listed type `{}`, handed to a macro as an argument: a macro can step from it into an associated item (`$t::open`) that the lint would not see. A name that continues into a path (`{shown}::new()`) or is a generic argument (`Vec<{shown}>`) is not that",
                    held[k].0
                ),
            });
        }
        // `Self` handed to a macro inside an impl whose self type the lint
        // cannot resolve: it may be a listed type.
        if ctx[i] == Ctx::Args
            && tok.is_kw("Self")
            && self_of[i].is_none()
            && self_maybe[i]
            && next != Some(&Tok::Colons)
            && !t
                .get(i.checked_sub(1).unwrap_or(usize::MAX))
                .is_some_and(|p| p.tok.is_punct('<'))
        {
            out.push(Violation {
                line,
                msg: "`Self` is handed to a macro as an argument inside an impl whose self type the lint cannot resolve to a type of its own, so `Self` may be a listed type: a macro can step from it into an associated item (`$t::open`) that the lint would not see. A name that continues into a path (`Self::new()`) or is a generic argument (`Vec<Self>`) is not that".to_string(),
            });
        }
        // A withheld name written anywhere inside the invocation of a macro of
        // the crate. A macro with no rules in the crate is the toolchain's,
        // and is free.
        if let Some((n, at)) = &macro_given[i]
            && let Some(w) = tok.name()
        {
            for k in owners(w) {
                out.push(Violation {
                    line: *at,
                    msg: format!(
                        "macro `{n}!` is given `{w}`, a name withheld from the listed type `{}`, and its rules are the crate's own: they can build a call or a path out of what they are given, wherever it stands in the invocation, and the lint cannot expand them. Write the item out, so that each needs its own entry",
                        held[k].0
                    ),
                });
            }
        }
        // A macro invocation: judged once the crate's macros are known. Inside
        // an impl for a listed type, for what the macro's rules do with `Self`
        // (`call_reaches`); inside one whose self type the lint cannot
        // resolve, for the same, as it may be the listed type.
        if let Some(n) = tok.name()
            && !KEYWORDS.contains(&n)
            && next == Some(&Tok::Punct('!'))
            && after(2).is_some_and(|x| x.delim().is_some())
        {
            calls.push(Call {
                name: n.to_string(),
                line,
                k: self_of[i],
                maybe: self_of[i].is_none() && self_maybe[i],
            });
        }
        // The method form: `.root_page`, matched by name (a receiver's type is
        // not visible here), on every receiver: a value of a listed type
        // reaches a file that never names it through inference.
        if *tok == Tok::Punct('.')
            && macro_given.get(i + 1).is_some_and(|g| g.is_none())
            && let Some(w) = t.get(i + 1).and_then(|x| x.tok.name())
            && let Some((entry, _)) = held.iter().find(|(_, items)| items.iter().any(|x| x == w))
        {
            out.push(Violation {
                line,
                msg: method_msg(entry, w),
            });
        }
        // The short form: `BTree::open`, `<BTree>::open`, `<nucleus_store::BTree>::open`,
        // `nucleus_store::BTree::<u8>::open`, `Self::open` inside an impl for the type,
        // and the same under another name the crate gives the type (`T::open`). The path
        // rule reports an item itself only when it read the whole path up to it
        // (`nucleus_store::BTree::open`): it stops at the type before a `>` or a turbofish.
        // So `read` tells whether it reached this item, and an item is never
        // reported twice.
        // A path rooted at a listed type goes on past the segment it names
        // first (`BTree::Me::open`, `<BTree as Same>::Me::open`): that
        // segment may be the listed type itself, through an associated type
        // that is the type (`type Me = Self;`), and the lint cannot tell. So
        // every withheld name further along the path is refused, as the first
        // is; from whichever listed type it is withheld.
        let through = |mut s: usize, out: &mut Vec<Violation>, walked: &mut Vec<usize>| {
            let at = |n: usize| t.get(n).map(|x| &x.tok);
            while let Some(seg) = t.get(s).filter(|x| x.tok.name().is_some()) {
                let mut n = s + 1;
                if at(n) == Some(&Tok::Colons) && at(n + 1) == Some(&Tok::Punct('<')) {
                    n = skip_angles(t, n + 2); // `Me::<u8>::`
                } else if at(n) == Some(&Tok::Punct('<')) {
                    n = skip_angles(t, n + 1); // `Me<u8>::`
                }
                // Past a `>` the path is rule I's, below.
                if at(n) != Some(&Tok::Colons) {
                    break;
                }
                walked.push(n);
                let Some(x) = t.get(n + 1) else { break };
                let seg = seg.tok.name().unwrap_or_default();
                // The segment a name of the listed type: the short form
                // reports the item under that type's own name.
                let known = listed(s);
                if let Some(w) = x.tok.name() {
                    for (k, (entry, items)) in held.iter().enumerate() {
                        if known != Some(k) && items.iter().any(|i| i == w) {
                            out.push(Violation {
                                line,
                                msg: through_msg(entry, seg, w),
                            });
                        }
                    }
                } else if x.tok == Tok::Punct('$') {
                    out.push(Violation {
                        line,
                        msg: format!("`{seg}::$…` steps through a type the lint cannot see into an item whose name a macro passes: the lint cannot follow that name, so write the item out, so that it needs its own entry"),
                    });
                }
                s = n + 1;
            }
        };
        if let Some(k0) = listed(i) {
            let (entry, items) = &held[k0];
            // The type's own segment, as the other messages lead with it;
            // `Self` where the code says so.
            let shown = if tok.is_kw("Self") {
                "Self"
            } else {
                entry.rsplit("::").next().unwrap_or_default()
            };
            let mut k = i + 1;
            if after(1) == Some(&Tok::Colons) && after(2) == Some(&Tok::Punct('<')) {
                k = skip_angles(t, i + 3); // a turbofish on the type
            }
            if t.get(k).is_some_and(|x| x.tok == Tok::Punct('>')) {
                k += 1; // the closing angle of a qualified path
            }
            if t.get(k).is_some_and(|x| x.tok == Tok::Colons) {
                walked.push(k);
                if !read.contains(&(k + 1)) {
                    match t.get(k + 1).map(|x| &x.tok) {
                    Some(Tok::Star) => out.push(Violation {
                        line,
                        msg: format!(
                            "`{shown}::*` imports the associated items of the listed type `{entry}`, and `{}` is not in the API allowlist (each needs its own entry)",
                            items.first().cloned().unwrap_or_default()
                        ),
                    }),
                    Some(x) => {
                        if let Some(w) = x.name().and_then(|n| items.iter().find(|w| w.as_str() == n)) {
                            out.push(Violation {
                                line,
                                msg: short_msg(entry, shown, w),
                            });
                        } else if *x == Tok::Punct('$') {
                            // `BTree::$f`, `<BTree>::$f`: the item's name is
                            // passed to a macro.
                            out.push(Violation {
                                line,
                                msg: format!("`{shown}::$…` steps from the listed type `{entry}` into an item whose name a macro passes, which the lint cannot see. Write the item out, so that each needs its own entry"),
                            });
                        }
                    }
                    None => {}
                }
                }
                through(k + 1, &mut out, &mut walked);
            }
        }
        // `Self` in an impl whose self type the lint cannot resolve to a type
        // of its own (`impl Ext for Id<BTree>`): it may be the listed type,
        // so `Self::open` is judged as the short form judges it, against every
        // listed type. A path on past the first segment is rule H's.
        if tok.is_kw("Self") && self_of[i].is_none() && self_maybe[i] {
            let mut k = i + 1;
            if after(1) == Some(&Tok::Colons) && after(2) == Some(&Tok::Punct('<')) {
                k = skip_angles(t, i + 3);
            }
            if t.get(k).is_some_and(|x| x.tok == Tok::Punct('>')) {
                k += 1;
            }
            if t.get(k).is_some_and(|x| x.tok == Tok::Colons) && !read.contains(&(k + 1)) {
                walked.push(k);
                if let Some(w) = t.get(k + 1).and_then(|x| x.tok.name()) {
                    for (entry, items) in held {
                        if items.iter().any(|x| x == w) {
                            out.push(Violation {
                                line,
                                msg: maybe_msg(entry, w, &format!("Self::{w}")),
                            });
                        }
                    }
                } else if t.get(k + 1).is_some_and(|x| x.tok == Tok::Punct('$')) {
                    for (entry, _) in held {
                        out.push(Violation {
                            line,
                            msg: format!("`Self::$…` steps from a self type the lint cannot resolve, which may be the listed type `{entry}`, into an item whose name a macro passes, which the lint cannot see. Write the item out, so that each needs its own entry"),
                        });
                    }
                }
            }
        }
        // A `>` that closes generic arguments attached to a name the lint can
        // vouch for (`Vec::<u32>::new()`, `HashMap<K, V>::new()`): the path is
        // that type's own, and what follows is rule H's. Any other `>` before
        // `::` is a bracket: a qualified path.
        let generic = *tok == Tok::Punct('>')
            && after(1) == Some(&Tok::Colons)
            && closes_args(t, i).is_some_and(|x| {
                // A name that is a path's head, not a later segment (`<T as Tr>::Assoc::<u8>::x`).
                !t.get(x.checked_sub(1).unwrap_or(usize::MAX))
                    .is_some_and(|p| p.tok == Tok::Colons)
                    && t.get(x)
                        .and_then(|n| n.tok.name())
                        .is_some_and(|n| heads.vouches(n, &listed_name))
            });
        // A withheld name after `>::` of a bracket, whatever stands inside it:
        // `<Id<BTree>>::CAP`, `<<BTree as Same>::Me>::open`. A type can be
        // reached through generic arguments and associated types in ways the
        // lint cannot see, as it cannot see a receiver's. Where the short form
        // rooted (`<BTree>::CAP`, `BTree::<u8>::Me::open`) it has judged the
        // first segment and walked the path: rule I leaves that `>::` to it.
        if *tok == Tok::Punct('>')
            && after(1) == Some(&Tok::Colons)
            && !walked.contains(&(i + 1))
            && !generic
            && !t
                .get(i.checked_sub(1).unwrap_or(usize::MAX))
                .is_some_and(|p| p.tok.is_punct('-'))
        {
            walked.push(i + 1);
            if let Some(w) = after(2).and_then(|x| x.name())
                && let Some(k) = held
                    .iter()
                    .position(|(_, items)| items.iter().any(|x| x == w))
            {
                out.push(Violation {
                    line,
                    msg: angle_msg(&held[k].0, w),
                });
            }
            through(i + 2, &mut out, &mut walked);
        }
        // Rule H. A withheld name after `::` that no rule above judged: the
        // path's head is on an allowlist or the name is refused. Proven heads
        // are `Heads`': a type or module this crate declares, a name of the
        // prelude, another crate's root, and each segment between. A type is
        // reached under a name the lint cannot place (`T::Item::CAP` for
        // `T: IntoIterator<Item = BTree>`; `Id::<BTree>::CAP`), so anything
        // the lint cannot vouch for is refused. A name a crate macro is given
        // is rule M's, above.
        let after_colons = t
            .get(i.checked_sub(1).unwrap_or(usize::MAX))
            .is_some_and(|p| p.tok == Tok::Colons);
        if after_colons
            && macro_given[i].is_none()
            && !walked.contains(&(i - 1))
            && !read.contains(&i)
            && let Some(w) = tok.name()
            && !owners(w).is_empty()
        {
            let failed = path_back(t, i).map_or_else(
                || {
                    Some(Unproven {
                        seg: i,
                        path: String::new(),
                        headless: true,
                        by_macro: false,
                    })
                },
                |p| {
                    Judge {
                        t,
                        listed: &listed,
                        listed_name: &listed_name,
                        heads,
                        allow,
                        inherent,
                    }
                    .vouched(&p, false)
                    .err()
                    .map(|mut u| {
                        // A path rooted in a core crate is that crate's names.
                        u.by_macro = heads.by_macro
                            || (heads.core_by_macro
                                && matches!(
                                    heads.root(t[p.head].tok.name().unwrap_or_default()),
                                    Some(Root::Core)
                                ));
                        u
                    })
                },
            );
            if let Some(u) = failed {
                for k in owners(w) {
                    let msg = if u.headless {
                        headless_msg(&held[k].0, w)
                    } else if u.by_macro {
                        by_macro_msg(
                            &held[k].0,
                            w,
                            &u.path,
                            t[u.seg].tok.name().unwrap_or_default(),
                        )
                    } else {
                        head_msg(
                            &held[k].0,
                            w,
                            &u.path,
                            t[u.seg].tok.name().unwrap_or_default(),
                        )
                    };
                    out.push(Violation { line, msg });
                }
            }
        }
        // Rule T. In the transcriber of a rule, a withheld name written right
        // after a macro variable or a repetition (`BTree $a CAP`, called
        // `m!(::)`): what the macro is given can join the path, and the lint
        // cannot read it. An identifier an expansion holds is a literal of the
        // rule or a token of the invocation, and rule M refuses every withheld
        // token of an invocation. A metavariable's own name (`$root_page`,
        // bound by the rule's matcher) is not a name given.
        if ctx[i] == Ctx::Tree
            && transcriber[i]
            && macro_given[i].is_none()
            && let Some(w) = tok.name()
            && !owners(w).is_empty()
        {
            let p1 = t.get(i.wrapping_sub(1)).map(|x| &x.tok);
            let p2 = t.get(i.wrapping_sub(2)).map(|x| &x.tok);
            let after_variable =
                p2.is_some_and(|x| x.is_punct('$')) && p1.is_some_and(|x| x.name().is_some());
            let after_repetition =
                matches!(p1, Some(Tok::Star | Tok::Punct('+') | Tok::Punct('?')))
                    && matches!(
                        p2,
                        Some(Tok::Close) | Some(Tok::Punct(')')) | Some(Tok::Punct(']'))
                    );
            if after_variable || after_repetition {
                for k in owners(w) {
                    out.push(Violation {
                        line,
                        msg: format!("`{w}` is withheld from the listed type `{}`, and in this rule it follows a macro variable or a repetition directly: what a macro is given can join a path (`::`, `>`), and the lint cannot read it. Write the whole path in the rule, so that the item needs its own entry", held[k].0),
                    });
                }
            }
        }
        let Some(name) = tok.name() else {
            continue;
        };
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
                    tree(t, i + 2, name, &mut paths);
                } else {
                    // `nucleus_store::$x`: a macro variable reads as a glob.
                    paths.push((format!("{name}::*"), line, i));
                }
                read.extend(paths.iter().map(|(_, _, end)| *end));
                for (p, l, _) in paths {
                    report(&p, l, allow, inherent, held, aliases, &mut out);
                }
            }
            _ => {
                if !bare_import(t, &ctx, i) {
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
    (out, directives, calls)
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

/// The message of a withheld item reached through a type's name. `shown` is
/// the type's own segment, or `Self`.
fn short_msg(entry: &str, shown: &str, w: &str) -> String {
    format!(
        "`{shown}::{w}` is `{entry}::{w}`, which is not in the API allowlist ({})",
        associated(entry, w)
    )
}

/// The message of a withheld name further along a path rooted at a listed
/// type, past a segment the lint cannot see.
fn through_msg(entry: &str, seg: &str, w: &str) -> String {
    format!(
        "`{w}` is withheld from the listed type `{entry}`, and the path to it goes through `{seg}` (`BTree::{seg}::{w}`, `<BTree as Same>::{seg}::{w}`): `{seg}` may be the listed type itself, through an associated type that is the type (`type {seg} = Self;`), and the lint cannot tell. So a withheld name is refused anywhere in a path rooted at a listed type, as right after it; a same-named item of another type reached that way needs the item listed"
    )
}

/// The message of a withheld name whose path has a segment the lint cannot
/// vouch for (rule H).
fn head_msg(entry: &str, w: &str, path: &str, seg: &str) -> String {
    format!(
        "`{w}` is withheld from the listed type `{entry}`, and the path to it is `{path}`: its segment `{seg}` is not one the lint can vouch for (a module or a type this crate declares, a name of the prelude, another crate's), so it may be the listed type behind a type alias, a generic parameter's associated type or a projection. A withheld name is refused after any such name: the item needs its own entry, or the path a head the lint can vouch for"
    )
}

/// The message of a withheld name in a crate that binds names by macro.
fn by_macro_msg(entry: &str, w: &str, path: &str, seg: &str) -> String {
    format!(
        "`{w}` is withheld from the listed type `{entry}`, and the path to it is `{path}`: its segment `{seg}` is not one the lint can vouch for, because a crate the lint reads binds a name to a type through a macro variable (`type $x`, `use … as $x` in a rule), and a name bound that way can be any type's alias, under a prelude name's or a crate root's. So it may be the listed type: the item needs its own entry, or the names a binding that is not made by a macro"
    )
}

/// The message of a withheld name whose path cannot be read back to a head.
fn headless_msg(entry: &str, w: &str) -> String {
    format!(
        "`{w}` is withheld from the listed type `{entry}`, and the path to it is rooted in something the lint cannot read as a type: a bracket (`<…>::`), a macro variable or a repetition. So it may be the listed type: the item needs its own entry, or the path a head the lint can vouch for"
    )
}

/// The message of a withheld name reached through `Self` in an impl whose
/// self type the lint cannot resolve.
fn maybe_msg(entry: &str, w: &str, path: &str) -> String {
    format!(
        "`{path}`: `Self` is the self type of an impl whose head the lint cannot vouch for (a type alias, a generic parameter, a projection or a name it cannot place), so it may be the listed type `{entry}`, and `{w}` is withheld from that type. The item needs its own entry, or the impl's self type a name the lint can vouch for"
    )
}

/// The message of a withheld name right after `>::`.
fn angle_msg(entry: &str, w: &str) -> String {
    format!(
        "`{w}` follows `>::` and is withheld from the listed type `{entry}`: a path through generic arguments or an associated type can reach an item that way (`<Id<{own}>>::{w}`), and the lint cannot see the type. So a path rooted in a bracket is refused whole, whatever stands inside it. Generic arguments or a turbofish on a name the lint can vouch for are no bracket (`Vec::<u8>::{w}()` is free)",
        own = entry.rsplit("::").next().unwrap_or_default()
    )
}

fn method_msg(entry: &str, w: &str) -> String {
    format!(
        "method `{w}` of the listed type `{entry}` is not in the API allowlist (a syntactic lint cannot see a receiver's type, so a withheld name is refused after a dot on every receiver, in all standard-tier code: a same-named method of another type needs the item listed)"
    )
}

/// For each token, the listed type its innermost `impl` block is for, when
/// that is one: `Self` there is a name for the type. The blocks are read in
/// any context (an `impl` inside a macro body is one where the macro is
/// invoked), and a block whose self type is not a listed type clears the mark
/// inside it.
fn self_types(t: &[Token], aliases: &Aliases, heads: &Heads) -> (Vec<Option<usize>>, Vec<bool>) {
    let mut out = vec![None; t.len()];
    let mut maybe = vec![false; t.len()];
    let listed = |name: &str| aliases.listed(name);
    for i in 0..t.len() {
        if !t[i].tok.is_kw("impl") || impl_is_type(t, i) {
            continue;
        }
        if let Some((k, unresolved, end)) = impl_self(t, i, &listed, heads)
            && end <= t.len()
        {
            out[i..end].fill(k);
            if k.is_none() {
                maybe[i..end].fill(unresolved);
            }
        }
    }
    (out, maybe)
}

/// Whether the `impl` at `i` is `impl Trait` in a type, not an impl block:
/// it follows the `>` of a return arrow (`-> impl Copy`), `<` (`Box<impl
/// Copy>`), `(` or `,` (an argument), `:` (a `let`, a bound), `=`, `&` or `[`.
/// An impl block follows `;`, `{`, `}`, `]` or nothing.
fn impl_is_type(t: &[Token], i: usize) -> bool {
    i > 0
        && matches!(
            t[i - 1].tok,
            Tok::Punct('>')
                | Tok::Punct('<')
                | Tok::Punct('(')
                | Tok::Punct(':')
                | Tok::Punct('=')
                | Tok::Punct(',')
                | Tok::Punct('&')
                | Tok::Punct('[')
        )
}

/// The `impl` block at `i`: the listed type its self type is (`None` when it
/// is another type), whether that type is one the lint cannot resolve (so
/// `Self` may yet be a listed type: `impl Ext for Id<BTree>`), and the index
/// just past the block. `None` when there is no block: `impl Trait` as a type.
fn impl_self(
    t: &[Token],
    i: usize,
    listed: &dyn Fn(&str) -> Option<usize>,
    heads: &Heads,
) -> Option<(Option<usize>, bool, usize)> {
    let mut j = i + 1;
    if t.get(j).is_some_and(|x| x.tok.is_punct('<')) {
        j = skip_angles(t, j + 1); // generic parameters
    }
    // The self type: the first type, or the one after `for` in an
    // `impl Trait for Type`. It ends at a `where` clause or at the block.
    let mut nest = 0usize;
    let mut self_at = j;
    let mut k = j;
    while k < t.len() {
        match &t[k].tok {
            Tok::Punct('(') | Tok::Punct('[') => {
                nest += 1;
                k += 1;
            }
            // `impl Trait` in an argument's type or a `let`'s (`fn f(x: impl
            // Copy) -> Self { … }`): no block. Read as one, the method's body
            // passed for the block, and `Self` in it for another type's. A
            // block's header closes no bracket it did not open, and holds no
            // `,`, `=`, `:` or `|` outside its own brackets.
            Tok::Punct(')') | Tok::Punct(']') if nest == 0 => return None,
            Tok::Punct(',') | Tok::Punct('=') | Tok::Punct(':') | Tok::Punct('|') if nest == 0 => {
                return None;
            }
            Tok::Punct(')') | Tok::Punct(']') => {
                nest -= 1;
                k += 1;
            }
            Tok::Open if nest == 0 => break,
            Tok::Punct(';') if nest == 0 => return None, // `impl !Trait for Type;`
            Tok::Punct('<') if nest == 0 => k = skip_angles(t, k + 1), // generic arguments
            x if nest == 0 && x.is_kw("where") => break,
            // The self type follows, unless the `for` opens a bound on the trait.
            x if nest == 0 && x.is_kw("for") && !bound_for(t, k) => {
                self_at = k + 1;
                k += 1;
            }
            _ => k += 1,
        }
    }
    let body = if t.get(k).is_some_and(|x| x.tok.is_kw("where")) {
        body_start(t, k + 1)
    } else {
        k
    };
    if !t.get(body).is_some_and(|x| x.tok == Tok::Open) {
        return None;
    }
    let found = self_type(t, self_at, k, listed);
    Some((
        found,
        found.is_none() && !self_resolved(t, self_at, k, listed, heads),
        skip_block(t, body + 1),
    ))
}

/// Whether an impl's self type spanning `from..to`, which is no listed type,
/// is one the lint can resolve to a type of its own: then `Self` in it is that
/// type and no other. A compound type (`&BTree`, `[BTree; 2]`, `Box<BTree>`:
/// rustc reaches no inherent item of the referent through them, E0599), a
/// primitive, or a path whose every segment is proven (`Heads::vouches`) is.
/// A path through a type alias, a generic parameter, a name the lint cannot
/// place, or a projection (`<BTree as Tr>::Out`) is not: it may be the listed
/// type itself.
fn self_resolved(
    t: &[Token],
    from: usize,
    to: usize,
    listed: &dyn Fn(&str) -> Option<usize>,
    heads: &Heads,
) -> bool {
    match &t.get(from).map(|x| &x.tok) {
        Some(
            Tok::Punct('&')
            | Tok::Punct('*')
            | Tok::Punct('[')
            | Tok::Punct('(')
            | Tok::Punct('!')
            | Tok::Punct('_'),
        ) => true,
        Some(x) if x.is_kw("dyn") || x.is_kw("impl") || x.is_kw("fn") || x.is_kw("for") => true,
        Some(Tok::Punct('<')) => false, // a projection
        _ => {
            let Some(p) = path_back(t, to.saturating_sub(1)) else {
                return false;
            };
            let name = |k: usize| t[k].tok.name().unwrap_or_default();
            if heads.by_macro {
                return false; // as in `Judge::vouched`: nothing is proven
            }
            // A name the crate binds another way, somewhere (`type X`, `const
            // X`, `use … as X`; by name, as everywhere): an alias may stand
            // under it here, under a dependency's own name included (`pub
            // type nucleus_env<A> = A;` compiles). In a type an alias stands
            // without a turbofish, so a path rule cannot take this one.
            if heads.others.contains(name(p.head)) {
                return false;
            }
            if heads.foreign_root(name(p.head)) {
                return true; // the toolchain's or a dependency's, whole
            }
            match heads.root(name(p.head)) {
                Some(Root::Std) | Some(Root::External) => true, // reached by `foreign_root` above
                // A type or a module of a core crate: no alias and no value.
                Some(Root::Core) => p.segs.iter().all(|k| heads.core_vouches(name(*k))),
                Some(Root::Sibling) | None => {
                    (heads.root(name(p.head)).is_some()
                        || matches!(name(p.head), "crate" | "self" | "super")
                        || heads.vouches(name(p.head), listed))
                        && p.segs.iter().all(|k| heads.vouches(name(*k), listed))
                }
            }
        }
    }
}

/// Whether the `for` at `k` opens a bound on the trait (`impl for<'a> Fn(&'a u8)
/// for Type`), not the self type (`for Type`, `for <Type as Trait>::Out`): a
/// `for<…>` whose `>` is not followed by `::`. A qualified path always is.
fn bound_for(t: &[Token], k: usize) -> bool {
    t.get(k + 1).is_some_and(|x| x.tok.is_punct('<'))
        && t.get(skip_angles(t, k + 2))
            .is_some_and(|x| x.tok != Tok::Colons)
}

/// The listed type a self type spanning `from..to` is, by name: a plain path
/// (`nucleus_store::BTree`, `BTree<'a>`) by its last segment; a qualified path
/// (`<BTree as Tr>::Out`) by the qualifying type too, since the associated
/// type can be the listed type itself. Anything else (`&BTree`, a tuple) is
/// not a path here and names no type: `Self::item` on a reference does not
/// reach the referent's inherent items anyway.
fn self_type(
    t: &[Token],
    from: usize,
    to: usize,
    listed: &dyn Fn(&str) -> Option<usize>,
) -> Option<usize> {
    if t.get(from).is_some_and(|x| x.tok.is_punct('<')) {
        let (_, qualifier) = path_end(t, from + 1)?;
        return listed(qualifier).or_else(|| {
            t[from..to]
                .iter()
                .rev()
                .find_map(|x| x.tok.name())
                .and_then(listed)
        });
    }
    let (end, last) = path_end(t, from)?;
    (end == to).then_some(last).and_then(listed)
}

/// A plain path at `i`: an optional leading `::`, then names separated by
/// `::`, each with optional generic arguments. Just past it, and the last
/// name. `None` when no path starts at `i`.
fn path_end(t: &[Token], mut i: usize) -> Option<(usize, &str)> {
    if t.get(i).is_some_and(|x| x.tok == Tok::Colons) {
        i += 1;
    }
    let mut last = t.get(i).and_then(|x| x.tok.name())?;
    i += 1;
    loop {
        if t.get(i).is_some_and(|x| x.tok.is_punct('<')) {
            i = skip_angles(t, i + 1);
        }
        if t.get(i).is_some_and(|x| x.tok == Tok::Colons)
            && let Some(next) = t.get(i + 1).and_then(|x| x.tok.name())
        {
            last = next;
            i += 2;
        } else {
            return Some((i, last));
        }
    }
}

/// Where a core crate's source file is, read from its path: the crate as Rust
/// names it, and the module below its root. `crates/nucleus-store/src/lib.rs`
/// is the root of `nucleus_store`; `src/a/b.rs` and `src/a/b/mod.rs` are
/// `a::b`. `None` for any other shape.
fn module_of(file: &str) -> Option<(String, String)> {
    let parts: Vec<&str> = file.split('/').filter(|p| !p.is_empty()).collect();
    let k = (0..parts.len().saturating_sub(3))
        .find(|&k| parts[k] == "crates" && parts[k + 2] == "src")?;
    let krate = parts[k + 1].replace('-', "_");
    let (name, dirs) = parts.split_last()?;
    let stem = name.strip_suffix(".rs")?;
    let mut module: Vec<&str> = dirs[k + 3..].to_vec();
    if stem != "mod" && !(module.is_empty() && (stem == "lib" || stem == "main")) {
        module.push(stem);
    }
    Some((krate, module.join("::")))
}

/// Judges one path of a core-rooted use tree against the allowlist. A listed
/// type is found by name: the path that reaches it can be a re-export
/// (`nucleus_store::BTree::open` for a type declared in `tree`).
fn report(
    p: &str,
    line: usize,
    allow: &[String],
    inherent: &Inherent,
    held: &[(String, Vec<String>)],
    aliases: &Aliases,
    out: &mut Vec<Violation>,
) {
    let listed = |name: &str| {
        aliases
            .listed(name)
            .map(|k| (held[k].0.as_str(), held[k].1.as_slice()))
    };
    if let Some((entry, items)) = p
        .strip_suffix("::*")
        .and_then(|owner| owner.rsplit("::").next())
        .and_then(listed)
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
    let step = p.rsplit_once("::").and_then(|(owner, w)| {
        listed(owner.rsplit("::").next()?).and_then(|(entry, items)| {
            items
                .iter()
                .find(|i| i.as_str() == w)
                .map(|w| (entry, w.as_str()))
        })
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
    /// Inside a `macro_rules!` definition, its matcher or its body. `use` and
    /// `path` here are tokens a macro can match or build.
    Tree,
    /// Inside an attribute's brackets (`#[…]`, `#![…]`).
    Attr,
    /// Inside the arguments of a macro invocation (`m!(…)`, `m![…]`, `m!{…}`).
    Args,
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
/// brackets, a macro invocation's arguments, or a macro definition's rules;
/// `None` for an ordinary block, list or tuple.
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
        return names_a_macro(2).then_some(Ctx::Args);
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
///
/// The entry point of the unit tests; the lint reads the modules too
/// (`inherent_in`).
#[cfg(test)]
pub fn inherent_items(src: &str) -> Vec<(String, String)> {
    inherent_in(src)
        .0
        .into_iter()
        .map(|(_, ty, item)| (ty, item))
        .collect()
}

/// `inherent_items` with the inline `mod` blocks each `impl` sits in, joined
/// by `::` (empty at the file's own level); and whether the file holds an
/// `include!(…)` or a `#[path = …]`, which makes where its declarations lie
/// depend on more than the file's place.
fn inherent_in(src: &str) -> (Vec<(String, String, String)>, bool) {
    let t = lex(src);
    let mut out = Vec::new();
    let mut i = 0;
    // The inline modules open at a token, each with the brace depth at which
    // it opened: its `}` closes at that depth again.
    let mut scope: Vec<(&str, usize)> = Vec::new();
    let mut depth = 0usize;
    while i < t.len() {
        match &t[i].tok {
            Tok::Open => {
                depth += 1;
                i += 1;
            }
            Tok::Close => {
                depth = depth.saturating_sub(1);
                while scope.last().is_some_and(|(_, d)| *d == depth) {
                    scope.pop();
                }
                i += 1;
            }
            // `mod name {`: an inline module.
            _ if t[i].tok.is_kw("mod") && t.get(i + 2).is_some_and(|x| x.tok == Tok::Open) => {
                if let Some(n) = t.get(i + 1).and_then(|x| x.tok.name()) {
                    scope.push((n, depth));
                }
                i += 2;
            }
            _ if t[i].tok.is_kw("impl") && !is_arrow_before(&t, i) => {
                let module = scope.iter().map(|(n, _)| *n).collect::<Vec<_>>().join("::");
                i = impl_block(&t, i + 1, &module, &mut out);
            }
            _ => i += 1,
        }
    }
    let ctx = contexts(&t);
    let relocated = (0..t.len()).any(|i| {
        (t[i].tok.name() == Some("include") && t.get(i + 1).is_some_and(|x| x.tok.is_punct('!')))
            || (ctx[i] == Ctx::Attr
                && t[i].tok.name() == Some("path")
                && t.get(i + 1).is_some_and(|x| x.tok.is_punct('='))
                && t.get(i + 2).is_some_and(|x| x.tok != Tok::Punct('=')))
    });
    (out, relocated)
}

/// Whether the tokens before `i` are `->`: `-> impl Trait { … }` is a return
/// type whose block is the function's body, not an impl block.
fn is_arrow_before(t: &[Token], i: usize) -> bool {
    i >= 2 && t[i - 1].tok.is_punct('>') && t[i - 2].tok.is_punct('-')
}

/// One `impl` block, from just after `impl`, in module `module`; returns the
/// index after it.
fn impl_block(
    t: &[Token],
    mut i: usize,
    module: &str,
    out: &mut Vec<(String, String, String)>,
) -> usize {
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
            i = pub_item(t, i + 1, module, ty, out);
        } else {
            i += 1;
        }
    }
    i
}

/// One item after `pub`, at `i`, in module `module`; records a `fn` or a
/// `const` by name and returns the index after the name. `pub(crate)` and
/// its like, and anything else, are skipped without a record.
fn pub_item(
    t: &[Token],
    mut i: usize,
    module: &str,
    ty: &str,
    out: &mut Vec<(String, String, String)>,
) -> usize {
    let mut record = |i: usize| {
        if let Some(n) = t.get(i).and_then(|x| x.tok.name()) {
            out.push((module.to_string(), ty.to_string(), n.to_string()));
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
        // The method form, by name after a dot, on every receiver.
        assert_eq!(
            msgs("pub fn f(t: &nucleus_store::BTree) -> u64 { t.root_page() }"),
            ["method `root_page` of the listed type `nucleus_store::BTree` is not in the API allowlist (a syntactic lint cannot see a receiver's type, so a withheld name is refused after a dot on every receiver, in all standard-tier code: a same-named method of another type needs the item listed)".to_string()]
        );
        // `Self`, inside an impl for the type in standard-tier code.
        assert_eq!(
            msgs("pub trait Ext { fn go() -> u64; }\nimpl Ext for nucleus_store::BTree {\n    fn go() -> u64 { Self::open(1) }\n}"),
            ["`Self::open` is `nucleus_store::BTree::open`, which is not in the API allowlist (`open` is an associated item of the listed type `nucleus_store::BTree`; each needs its own entry)".to_string()]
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
        // The crate's own files, judged one by one, do not know that `T2` is
        // the type: then `T2` is a name the lint cannot vouch for, and the path
        // is refused by rule H, as any path through an unresolved name is.
        let alone = check_with(other, &a, &inherent);
        assert_eq!(alone.len(), 1, "{alone:?}");
        assert!(alone[0].msg.contains("the path to it is `crate::T2::open`"));
        // Written inside a macro's body, a `use` or a `type` under a fixed
        // name is followed like any other.
        for src in [
            "macro_rules! m { () => { use nucleus_store::BTree as T; } }\nm!();\npub fn f() -> T { T::open(1) }",
            "macro_rules! m { () => { pub type T = nucleus_store::BTree; } }\nm!();\npub fn f() -> usize { T::CAP }",
            "use nucleus_store::BTree;\nmacro_rules! m { () => { pub type T = BTree; } }\nm!();\npub fn f() -> usize { T::CAP }",
        ] {
            let m = check_with(src, &a, &inherent);
            assert_eq!(m.len(), 1, "{src}: {m:?}");
            assert!(m[0].msg.starts_with("`BTree::"), "{src}: {:?}", m[0].msg);
            assert!(
                m[0].msg.contains("is `nucleus_store::BTree::"),
                "{src}: {:?}",
                m[0].msg
            );
        }
        // A name a macro passes cannot be followed: binding one for the type
        // is refused, there, before the items it would hide.
        for (src, kw, line) in [
            (
                "macro_rules! m { ($n:ident) => { pub type $n = nucleus_store::BTree; } }\nm!(T);\npub fn f() -> usize { T::CAP }",
                "type",
                1,
            ),
            (
                "macro_rules! m { ($n:ident) => { pub use nucleus_store::BTree as $n; } }\nm!(T);\npub fn f() -> usize { T::CAP }",
                "use",
                1,
            ),
            (
                "use nucleus_store::BTree as T;\nmacro_rules! m { ($n:ident) => { pub type $n = T; } }\nm!(U);\npub fn f() -> usize { U::CAP }",
                "type",
                2,
            ),
        ] {
            let m = check_with(src, &a, &inherent);
            // The binding is refused where it is written; the use is a path
            // whose head the lint cannot vouch for (rule H).
            assert_eq!(m.len(), 2, "{src}: {m:?}");
            assert_eq!(m[0].line, line, "{src}: {m:?}");
            assert!(
                m[0].msg.starts_with(&format!("a `{kw}` item whose name is a macro variable makes a name for the listed type `nucleus_store::BTree`")),
                "{src}: {:?}",
                m[0].msg
            );
            assert!(
                m[1].msg.contains("is not one the lint can vouch for"),
                "{src}: {:?}",
                m[1].msg
            );
        }
        // For a type that is not listed, such a name is free.
        assert!(
            check_with(
                "macro_rules! m { ($n:ident) => { pub type $n = u8; } }\nm!(T);\npub fn f() -> T { 1 }",
                &a,
                &inherent
            )
            .is_empty()
        );
    }

    #[test]
    fn self_is_a_name_for_the_type_inside_an_impl_for_it() {
        let inherent = core();
        let a = list(&["nucleus_store::BTree"]);
        let msgs = |src: &str| {
            check_with(src, &a, &inherent)
                .into_iter()
                .map(|v| (v.line, v.msg))
                .collect::<Vec<_>>()
        };
        // A trait implemented for the listed type in standard-tier code.
        let m = msgs(
            "pub trait Ext { fn go() -> u64; }\nimpl Ext for nucleus_store::BTree {\n    fn go() -> u64 { Self::open(7).root_page() + <Self>::CAP as u64 }\n}",
        );
        assert_eq!(m.len(), 3, "{m:?}");
        assert!(
            m[0].1
                .starts_with("`Self::open` is `nucleus_store::BTree::open`"),
            "{m:?}"
        );
        assert!(m[1].1.starts_with("method `root_page`"), "{m:?}");
        assert!(
            m[2].1
                .starts_with("`Self::CAP` is `nucleus_store::BTree::CAP`"),
            "{m:?}"
        );
        assert_eq!([m[0].0, m[1].0, m[2].0], [3, 3, 3]);
        // Under another name the crate gives the type; with generic parameters
        // and a where clause; through the associated type of a local trait;
        // inside a macro body; in an impl the `where` clause of which names
        // `Self` itself.
        for src in [
            "use nucleus_store::BTree as T;\npub trait Ext { fn go() -> u64; }\nimpl<'a> Ext for T {\n    fn go() -> u64 { Self::open(7) }\n}",
            "pub trait Ext<T> { fn go() -> T; }\nimpl<T: Copy> Ext<T> for nucleus_store::BTree where T: Sized {\n    fn go() -> T { let _ = Self::CAP; loop {} }\n}",
            "pub trait Tr { type Out; }\npub trait Ext { fn go() -> u64; }\nimpl Tr for nucleus_store::BTree { type Out = nucleus_store::BTree; }\nimpl Ext for <nucleus_store::BTree as Tr>::Out {\n    fn go() -> u64 { Self::open(7) }\n}",
            "pub trait Ext { fn go(&self) -> usize; }\nimpl Ext for crate::shim::BTree where Self: Sized {\n    fn go(&self) -> usize { Self::CAP }\n}",
            "pub trait Tr<'a> { fn go() -> u64; }\nimpl for<'a> Tr<'a> for nucleus_store::BTree {\n    fn go() -> u64 { Self::open(7) }\n}",
            "pub trait Ext { fn go() -> u64; }\npub fn with() { macro_rules! mk { () => { impl Ext for nucleus_store::BTree { fn go() -> u64 { Self::open(7) } } } } mk!(); }",
            // A method that returns `impl Trait`: its `impl` is a return type, not an impl of its own.
            "pub trait Ext { fn go(&self) -> impl core::fmt::Debug; }\nimpl Ext for nucleus_store::BTree {\n    fn go(&self) -> impl core::fmt::Debug {\n        Self::CAP;\n        1\n    }\n}",
        ] {
            let m = msgs(src);
            assert_eq!(m.len(), 1, "{src}: {m:?}");
            assert!(m[0].1.starts_with("`Self::"), "{src}: {m:?}");
            assert!(
                m[0].1.contains("is `nucleus_store::BTree::"),
                "{src}: {m:?}"
            );
        }
        // `Self` is the type of its own impl: another type's impl nested in
        // one for the listed type, a trait's default method, a reference to
        // the type (whose `Self::item` does not reach its inherent items), an
        // `impl Trait` type, a `for<'a>` bound.
        for src in [
            "pub trait Ext { fn go() -> usize; }\nimpl Ext for nucleus_store::BTree {\n    fn go() -> usize {\n        struct Inner;\n        impl Inner { pub const CAP: usize = 1; fn h() -> usize { <Self>::CAP } }\n        Inner::h()\n    }\n}",
            "pub trait Ext { fn go() -> usize { Self::CAP } }",
            "pub trait Ext { fn go() -> usize; }\nimpl Ext for &nucleus_store::BTree {\n    fn go() -> usize { Self::CAP }\n}",
            "pub fn f(x: impl nucleus_store::BTree) -> usize { let _ = Self::CAP; 1 }",
            "pub struct Wrapper<'a>(&'a u8);\npub trait Tr<'a> { fn go() -> u64; }\nimpl<'a> for<'b> Tr<'b> for Wrapper<'a> {\n    fn go() -> u64 { Self::CAP }\n}",
        ] {
            let m: Vec<_> = msgs(src)
                .into_iter()
                .filter(|(_, m)| m.starts_with("`Self::"))
                .collect();
            assert!(m.is_empty(), "{src}: {m:?}");
        }
        // An impl for a projection is not resolved: `type Out = BTree` in the
        // impl for `u8` is legal, so `Self` there may be the listed type (the
        // third REWORK). The first version let it pass because the qualifying
        // type was not listed.
        let m = msgs(
            "pub trait Tr { type Out; }\nimpl Tr for u8 { type Out = u8; }\npub trait Ext { fn go() -> u64; }\nimpl Ext for <u8 as Tr>::Out {\n    fn go() -> u64 { Self::open(7) }\n}",
        );
        assert_eq!(m.len(), 1, "{m:?}");
        assert!(m[0].1.starts_with("`Self::open`: `Self` is the self type of an impl whose head the lint cannot vouch for"), "{m:?}");
        // Past the inner impl the outer one holds again.
        let m = msgs(
            "pub trait Ext { fn go() -> usize; }\nimpl Ext for nucleus_store::BTree {\n    fn go() -> usize {\n        struct Inner;\n        impl Inner { pub const CAP: usize = 1; }\n        let _ = Inner::CAP;\n        Self::CAP\n    }\n}",
        );
        assert_eq!(m.len(), 1, "{m:?}");
        assert_eq!(m[0].0, 7);
    }

    #[test]
    fn a_type_below_a_module_entry_is_listed() {
        // The fake core crate as the script passes it, each file with its place.
        let mut inherent = Inherent::default();
        let place = |file: &str| module_of(file).map(|(k, m)| (&*k.leak(), &*m.leak()));
        inherent.add_in(
            place("crates/nucleus-store/src/lib.rs"),
            "pub mod page { pub struct Stat { n: u32 } impl Stat { pub fn fresh() -> Self { Self { n: 0 } } } }\npub mod tree;",
        );
        inherent.add_in(place("crates/nucleus-store/src/tree.rs"), CORE);
        let msgs = |src: &str, a: &[String]| {
            check_with(src, a, &inherent)
                .into_iter()
                .map(|v| v.msg)
                .collect::<Vec<_>>()
        };
        let tree = list(&["nucleus_store::tree"]);
        let btree = || {
            ["new", "open", "CAP", "load", "raw", "cfn", "root_page"]
                .map(str::to_string)
                .to_vec()
        };
        // A module entry: each type below it is listed, and its items are not.
        assert_eq!(
            withheld(&tree, &inherent),
            [
                ("nucleus_store::tree::BTree".to_string(), btree()),
                (
                    "nucleus_store::tree::TreeStats".to_string(),
                    ["height"].map(str::to_string).to_vec()
                )
            ]
        );
        let m = msgs(
            "use nucleus_store::tree::BTree;\npub fn k() -> u64 { let t = BTree::open(7); t.root_page() }",
            &tree,
        );
        assert_eq!(m.len(), 2, "{m:?}");
        assert!(
            m[0].starts_with("`BTree::open` is `nucleus_store::tree::BTree::open`"),
            "{m:?}"
        );
        assert!(
            m[1].starts_with("method `root_page` of the listed type `nucleus_store::tree::BTree`"),
            "{m:?}"
        );
        // The long form names the listed type, as for an entry that names it.
        let m = msgs(
            "pub fn k() -> u64 { nucleus_store::tree::BTree::open(7) }",
            &tree,
        );
        assert_eq!(m.len(), 1, "{m:?}");
        assert!(m[0].starts_with("`nucleus_store::tree::BTree::open` is not in the API allowlist (`open` is an associated item of the listed type `nucleus_store::tree::BTree`"), "{m:?}");
        // A glob below the type imports its items; an entry for the item admits that item alone.
        assert!(msgs("use nucleus_store::tree::BTree::*;", &tree)[0].starts_with("`nucleus_store::tree::BTree::*` imports the associated items of the listed type `nucleus_store::tree::BTree`"));
        let m = msgs(
            "use nucleus_store::tree::BTree;\npub fn k() -> u64 { let t = BTree::open(7); t.root_page() }",
            &list(&["nucleus_store::tree", "nucleus_store::tree::BTree::open"]),
        );
        assert_eq!(m.len(), 1, "{m:?}");
        assert!(m[0].starts_with("method `root_page`"), "{m:?}");
        // A crate-root entry lists every type of the crate: one in a file of its own, one in an inline module.
        let root = list(&["nucleus_store"]);
        let m = msgs(
            "use nucleus_store::BTree;\npub fn k() -> u64 { let t = BTree::open(7); t.root_page() }",
            &root,
        );
        assert_eq!(m.len(), 2, "{m:?}");
        assert!(
            m[0].starts_with("`BTree::open` is `nucleus_store::tree::BTree::open`"),
            "{m:?}"
        );
        assert!(
            m[1].starts_with("method `root_page` of the listed type `nucleus_store::tree::BTree`"),
            "{m:?}"
        );
        // The path that reaches the type is the re-export at the root: the item is still found by the type's name.
        let m = msgs("use nucleus_store::BTree::open;", &root);
        assert_eq!(m, ["`nucleus_store::BTree::open` is not in the API allowlist (`open` is an associated item of the listed type `nucleus_store::tree::BTree`; each needs its own entry)".to_string()]);
        let fresh = "`Stat::fresh` is `nucleus_store::page::Stat::fresh`, which is not in the API allowlist (`fresh` is an associated item of the listed type `nucleus_store::page::Stat`; each needs its own entry)".to_string();
        assert_eq!(
            msgs(
                "use nucleus_store::page::Stat;\npub fn k() -> Stat { Stat::fresh() }",
                &root
            ),
            [fresh.as_str()]
        );
        // The entry that stops at the inline module, and the item listed under it.
        assert_eq!(
            msgs(
                "use nucleus_store::page::Stat;\npub fn k() -> Stat { Stat::fresh() }",
                &list(&["nucleus_store::page"])
            ),
            [fresh.as_str()]
        );
        assert!(msgs("use nucleus_store::page::Stat;\npub fn k() -> Stat { nucleus_store::page::Stat::fresh() }", &list(&["nucleus_store::page", "nucleus_store::page::Stat::fresh"])).is_empty());
        // A sibling module lists nothing; nor does another crate's entry, nor any entry when the sources were read without their places.
        assert!(withheld(&list(&["nucleus_store::page::MAX"]), &inherent).is_empty());
        assert!(withheld(&list(&["nucleus_env::tree"]), &inherent).is_empty());
        let mut placeless = Inherent::default();
        placeless.add(CORE);
        assert!(withheld(&list(&["nucleus_store", "nucleus_store::tree"]), &placeless).is_empty());
        assert_eq!(
            withheld(&list(&["nucleus_store::BTree"]), &placeless),
            [("nucleus_store::BTree".to_string(), btree())]
        );
        // A source with an `include!` or a `#[path = …]`: the crate's layout no longer says where its types are, so every entry of the crate lists them.
        let mut unmapped = Inherent::default();
        unmapped.add_in(
            place("crates/nucleus-store/src/lib.rs"),
            "#[path = \"elsewhere/tree.rs\"] pub mod tree;",
        );
        unmapped.add_in(place("crates/nucleus-store/src/tree.rs"), CORE);
        let own =
            "pub fn k(t: &crate::shim::BTree) -> u64 { let _ = BTree::open(7); t.root_page() }";
        let m = msgs(own, &tree);
        assert_eq!(m.len(), 2, "{m:?}");
        assert!(
            m[0].starts_with("`BTree::open` is `nucleus_store::tree::BTree::open`"),
            "{m:?}"
        );
        assert!(
            m[1].starts_with("method `root_page` of the listed type `nucleus_store::tree::BTree`"),
            "{m:?}"
        );
        let m: Vec<String> = check_with(own, &list(&["nucleus_store::page::MAX"]), &unmapped)
            .into_iter()
            .map(|v| v.msg)
            .collect();
        assert_eq!(m.len(), 2, "{m:?}");
        assert!(
            m[0].starts_with("`BTree::open` is `nucleus_store::page::MAX::BTree::open`"),
            "{m:?}"
        );
        assert!(
            m[1].starts_with(
                "method `root_page` of the listed type `nucleus_store::page::MAX::BTree`"
            ),
            "{m:?}"
        );
        assert_eq!(
            unmapped.types_in("nucleus_store"),
            [(None, "BTree"), (None, "TreeStats")]
        );
        // Under its own entry and a module's at once: held once, and an item
        // listed under either path is admitted for the type.
        let both = list(&[
            "nucleus_store::tree",
            "nucleus_store::BTree",
            "nucleus_store::BTree::open",
        ]);
        assert_eq!(
            withheld(&both, &inherent),
            [
                (
                    "nucleus_store::tree::BTree".to_string(),
                    ["new", "CAP", "load", "raw", "cfn", "root_page"]
                        .map(str::to_string)
                        .to_vec()
                ),
                (
                    "nucleus_store::tree::TreeStats".to_string(),
                    ["height"].map(str::to_string).to_vec()
                )
            ]
        );
        let m = msgs(
            "pub fn k(t: &crate::shim::BTree) -> u64 { let _ = BTree::open(7); t.root_page() }",
            &both,
        );
        assert_eq!(m.len(), 1, "{m:?}");
        assert!(m[0].starts_with("method `root_page`"), "{m:?}");
        let m = msgs(
            "pub fn k(t: &crate::shim::BTree) -> u64 { let _ = BTree::new(); t.root_page() }",
            &both,
        );
        assert_eq!(m.len(), 2, "{m:?}");
        assert!(
            m[0].starts_with("`BTree::new` is `nucleus_store::tree::BTree::new`"),
            "{m:?}"
        );
        // Each type once, in the order the sources were read.
        assert_eq!(
            inherent.types_in("nucleus_store"),
            [
                (Some("page"), "Stat"),
                (Some("tree"), "BTree"),
                (Some("tree"), "TreeStats")
            ]
        );
        assert!(inherent.types_in("nucleus_env").is_empty());
    }

    #[test]
    fn the_method_form_applies_to_all_standard_tier_code() {
        let inherent = core();
        let a = list(&["nucleus_store::BTree"]);
        // A withheld name is refused after a dot on every receiver: a value
        // of the listed type reaches a file that never names it by inference,
        // through a function's return type, a field, a deref, another crate.
        let far = "pub struct Thing;\nimpl Thing { pub fn root_page(&self) -> u64 { 0 } }\npub fn g(t: &Thing) -> u64 { t.root_page() }";
        let v = check_with(far, &a, &inherent);
        assert_eq!(v.len(), 1, "{v:?}"); // the definition is not a call
        assert_eq!(v[0].line, 3);
        assert!(
            v[0].msg
                .starts_with("method `root_page` of the listed type `nucleus_store::BTree`")
        );
        // The same calls in a file that names the type.
        let near = "pub fn f(t: &nucleus_store::BTree) -> u64 { t.root_page() }\npub fn g(x: &Thing) -> u64 { x.root_page() }";
        assert_eq!(check_with(near, &a, &inherent).len(), 2);
        // Across files: the type is named in one, the value inferred in another.
        let v = check_files(
            &[
                (
                    "crates/zz/src/a.rs",
                    "pub fn mk() -> nucleus_store::BTree { nucleus_store::BTree::new() }",
                ),
                (
                    "crates/zz/src/lib.rs",
                    "mod a;\npub fn k() -> u64 { a::mk().root_page() }",
                ),
            ],
            &list(&["nucleus_store::BTree", "nucleus_store::BTree::new"]),
            &inherent,
        );
        assert!(v[0].is_empty() && v[1].len() == 1, "{v:?}");
        // A listed name is free, and a call inside a macro's arguments is a call.
        assert!(
            check_with(
                "pub fn f(t: &nucleus_store::BTree) -> u64 { t.root_page() }",
                &list(&["nucleus_store::BTree", "nucleus_store::BTree::root_page"]),
                &inherent
            )
            .is_empty()
        );
        assert_eq!(
            check_with(
                "pub fn f(t: &Thing) -> u64 { format!(\"{}\", t.root_page()) }",
                &a,
                &inherent
            )
            .len(),
            1
        );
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
            scan(
                &lex(src),
                &none,
                &empty,
                &[],
                &Aliases::default(),
                &Heads::default(),
                &HashMap::new(),
            )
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
    fn a_core_file_s_place_is_read_from_its_path() {
        for (file, krate, module) in [
            ("crates/nucleus-store/src/lib.rs", "nucleus_store", ""),
            ("/ws/crates/nucleus-env/src/main.rs", "nucleus_env", ""),
            ("crates/nucleus-store/src/tree.rs", "nucleus_store", "tree"),
            (
                "crates/nucleus-store/src/buf/mod.rs",
                "nucleus_store",
                "buf",
            ),
            (
                "crates/nucleus-store/src/buf/pool.rs",
                "nucleus_store",
                "buf::pool",
            ),
            (
                "crates/nucleus-store/src/wal/segment.rs",
                "nucleus_store",
                "wal::segment",
            ),
            (
                "crates/nucleus-store/src/bin/tool.rs",
                "nucleus_store",
                "bin::tool",
            ),
        ] {
            assert_eq!(
                module_of(file),
                Some((krate.to_string(), module.to_string())),
                "{file}"
            );
        }
        for file in [
            "xtask/src/api_surface.rs",
            "crates/nucleus-store/src",
            "elsewhere/lib.rs",
            "crates/nucleus-store/src/lib.txt",
            "",
        ] {
            assert_eq!(module_of(file), None, "{file}");
        }
        // The reader places each impl by the file's module and the inline
        // `mod` blocks around it, and tells a file that relocates code.
        let (items, relocated) = inherent_in(
            "pub mod page { pub struct Stat; impl Stat { pub fn fresh() {} } }\nimpl Top { pub fn t() {} }\nmod tests { impl Top { #[test] pub fn t2() {} } }\npub mod out;\n",
        );
        assert_eq!(
            items,
            [
                ("page", "Stat", "fresh"),
                ("", "Top", "t"),
                ("tests", "Top", "t2")
            ]
            .map(|(m, t, i)| (m.to_string(), t.to_string(), i.to_string()))
        );
        assert!(!relocated);
        assert!(inherent_in("include!(\"x.rs\");").1);
        assert!(inherent_in("#![path = \"x.rs\"]").1);
        assert!(inherent_in("#[cfg_attr(unix, path = \"x.rs\")] mod x;").1);
        assert!(
            !inherent_in(
                "pub fn f(path: u8) { let path = 1; matches!(e, E { path, .. } if path == 1) }"
            )
            .1
        );
        // The old entry point reads the same items without the modules.
        assert_eq!(
            inherent_items("pub mod a { impl X { pub fn f() {} } }"),
            [("X".to_string(), "f".to_string())]
        );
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
            scan(
                &lex(src),
                &none,
                &empty,
                &[],
                &Aliases::default(),
                &Heads::default(),
                &HashMap::new(),
            )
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

    #[test]
    fn a_listed_type_is_not_handed_to_a_macro_and_self_is_followed_into_one() {
        let inherent = core();
        let a = list(&["nucleus_store::BTree", "nucleus_store::BTree::new"]);
        let msgs = |src: &str| {
            check_with(src, &a, &inherent)
                .into_iter()
                .map(|v| (v.line, v.msg))
                .collect::<Vec<_>>()
        };
        let handed = |shown: &str| {
            format!(
                "`{shown}` is a name for the listed type `nucleus_store::BTree`, handed to a macro as an argument"
            )
        };
        // A macro can step from a name into an item (`$t::open`): so the type's
        // own name, another name the crate gives it, a path to it, and `Self`
        // are not macro arguments.
        for (src, line, shown) in [
            (
                "use nucleus_store::BTree;\nmacro_rules! call { ($t:ident) => { $t::open(7) } }\npub fn k() -> u64 { call!(BTree) }",
                3,
                "BTree",
            ),
            (
                "use nucleus_store::BTree as T;\nmacro_rules! call { ($t:ident) => { $t::open(7) } }\npub fn k() -> u64 { call!(T) }",
                3,
                "T",
            ),
            (
                "macro_rules! call { ($t:path) => { $t::open(7) } }\npub fn k() -> u64 { call!(nucleus_store::BTree) }",
                2,
                "BTree",
            ),
            (
                "pub trait Ext { fn go() -> u64; }\nimpl Ext for nucleus_store::BTree {\n    fn go() -> u64 { call!(Self) }\n}",
                3,
                "Self",
            ),
        ] {
            let all = msgs(src);
            // The rule that steps from the name is refused where it is written
            // too: its head is a macro variable (`$t::open(7)`), rule H.
            let m: Vec<_> = all
                .iter()
                .filter(|(_, msg)| msg.starts_with(&handed(shown)))
                .collect();
            assert_eq!(m.len(), 1, "{src}: {all:?}");
            assert_eq!(m[0].0, line, "{src}: {all:?}");
            assert!(
                all.iter().all(|(_, msg)| {
                    msg.starts_with(&handed(shown))
                        || msg.contains("rooted in something the lint cannot read as a type")
                }),
                "{src}: {all:?}"
            );
        }
        // Inside a macro's arguments, a listed type used as a type or a path is ordinary use:
        // a path that continues, a turbofish on a listed item, a generic argument.
        for src in [
            "use nucleus_store::BTree;\npub fn k() -> u64 { format!(\"{}\", BTree::new().x()) }",
            "use nucleus_store::BTree;\npub fn k() -> u64 { format!(\"{}\", BTree::<u8>::new().x()) }",
            "use nucleus_store::BTree;\npub fn k() -> bool { assert!(core::mem::size_of::<BTree>() > 0); true }",
            "use nucleus_store::BTree;\npub fn k() -> bool { assert!(core::mem::size_of::<Vec<BTree>>() > 0); true }",
        ] {
            assert!(msgs(src).is_empty(), "{src}: {:?}", msgs(src));
        }
        // `Self` reached through a macro: the item is written in a rule, and lands
        // inside an impl for the type where the macro is invoked.
        let reaches = "macro `go!` is invoked inside an impl for the listed type `nucleus_store::BTree`, and its body reaches an item of the type through `Self`";
        for (body, written) in [("Self::open(7)", 0), ("<Self>::CAP", 1)] {
            let m = msgs(&format!(
                "macro_rules! go {{ () => {{ {body} }} }}\npub trait Ext {{ fn go() -> u64; }}\nimpl Ext for nucleus_store::BTree {{\n    fn go() -> u64 {{ go!() }}\n}}"
            ));
            // `<Self>::CAP` in a rule is refused where it is written too: a
            // withheld name after `>::`, whatever stands inside the brackets.
            assert_eq!(m.len(), 1 + written, "{body}: {m:?}");
            assert_eq!(m[written].0, 4, "{body}: {m:?}");
            assert!(
                m[written].1.starts_with(reaches),
                "{body}: {:?}",
                m[written].1
            );
        }
        // The rules in any delimiter.
        for rules in ["(", "["] {
            let close = if rules == "(" { ")" } else { "]" };
            let m = msgs(&format!(
                "macro_rules! go {rules} () => {rules} Self::open(7) {close} {close}\npub trait Ext {{ fn go() -> u64; }}\nimpl Ext for nucleus_store::BTree {{\n    fn go() -> u64 {{ go!() }}\n}}"
            ));
            assert_eq!(m.len(), 1, "{rules}: {m:?}");
            assert_eq!(m[0].0, 4, "{rules}: {m:?}");
            assert!(m[0].1.starts_with(reaches), "{rules}: {:?}", m[0].1);
        }
        // Through two macros, the rules of which are in another file of the crate.
        let v = check_files(
            &[
                (
                    "crates/zz/src/macros.rs",
                    "macro_rules! outer { () => { inner!() } }\nmacro_rules! inner { () => { Self::open(7) } }",
                ),
                (
                    "crates/zz/src/lib.rs",
                    "mod macros;\npub trait Ext { fn go() -> u64; }\nimpl Ext for nucleus_store::BTree {\n    fn go() -> u64 { outer!() }\n}",
                ),
            ],
            &a,
            &inherent,
        );
        assert!(v[0].is_empty() && v[1].len() == 1, "{v:?}");
        assert_eq!(v[1][0].line, 4);
        assert!(
            v[1][0]
                .msg
                .starts_with("macro `outer!` is invoked inside an impl"),
            "{v:?}"
        );
        // Not followed: a macro that hands `Self` on.
        let m = msgs(
            "macro_rules! go { () => { take!(Self) } }\npub trait Ext { fn go() -> u64; }\nimpl Ext for nucleus_store::BTree {\n    fn go() -> u64 { go!() }\n}",
        );
        assert_eq!(m.len(), 1, "{m:?}");
        assert!(
            m[0].1
                .contains("and its body passes `Self` on in a form the lint cannot follow"),
            "{m:?}"
        );
        // Free: the same rules where the type is not the one listed, or with an item that is
        // listed; `Self` as a struct literal or a return type; a rule without `Self`.
        for src in [
            "macro_rules! go { () => { Self::open(7) } }\npub struct Thing;\nimpl Thing { pub fn open() -> u64 { 1 } }\npub trait Ext { fn go() -> u64; }\nimpl Ext for Thing {\n    fn go() -> u64 { go!() }\n}",
            "macro_rules! go { () => { Self::new() } }\npub trait Ext { fn go() -> u64; }\nimpl Ext for nucleus_store::BTree {\n    fn go() -> u64 { let _ = go!(); 1 }\n}",
            "macro_rules! m { () => { fn l(&self) -> Self { Self::new() } } }\npub trait Ext {}\nimpl Ext for nucleus_store::BTree {\n    m!();\n}",
            "macro_rules! m { () => { const Q: u8 = 1; } }\npub trait Ext {}\nimpl Ext for nucleus_store::BTree {\n    m!();\n}",
            "pub fn with() { macro_rules! go { () => { Self::open(7) } } }\npub mod shim { pub struct Thing; }\npub trait Ext { fn go() -> u64; }\nimpl Ext for crate::shim::Thing {\n    fn go() -> u64 { go!() }\n}",
        ] {
            assert!(msgs(src).is_empty(), "{src}: {:?}", msgs(src));
        }
        // A type alias to `Self`, inside an impl for the type, is a name for the type.
        let m = msgs(
            "pub trait Ext { fn go() -> usize; }\nimpl Ext for nucleus_store::BTree {\n    fn go() -> usize {\n        type X = Self;\n        X::CAP\n    }\n}",
        );
        assert_eq!(m.len(), 1, "{m:?}");
        assert_eq!(m[0].0, 5, "{m:?}");
        assert!(
            m[0].1
                .starts_with("`BTree::CAP` is `nucleus_store::BTree::CAP`"),
            "{m:?}"
        );
        // The same in an impl for the crate's own type is the cost of the
        // third REWORK: `X` is a type alias, and the lint does not resolve
        // what an alias stands for, so it cannot vouch for the head. The item
        // is the crate's own; the remedy is a name that is not an alias.
        let m = msgs(
            "pub trait Ext { fn go() -> usize; }\npub struct Thing;\nimpl Thing { pub const CAP: usize = 1; }\nimpl Ext for Thing {\n    fn go() -> usize {\n        type X = Self;\n        X::CAP\n    }\n}",
        );
        assert_eq!(m.len(), 1, "{m:?}");
        assert!(
            m[0].1.contains("the path to it is `X::CAP`")
                && m[0]
                    .1
                    .contains("its segment `X` is not one the lint can vouch for"),
            "{m:?}"
        );
    }

    #[test]
    fn an_items_name_is_not_passed_to_a_macro_that_steps_into_it() {
        let inherent = core();
        let a = list(&["nucleus_store::BTree"]);
        let msgs = |src: &str, a: &[String]| {
            check_with(src, a, &inherent)
                .into_iter()
                .map(|v| (v.line, v.msg))
                .collect::<Vec<_>>()
        };
        // A listed type's name stepping into a macro variable: the item's name is
        // passed to the macro, so it is written nowhere the path rules look.
        let steps = "`BTree::$…` steps from the listed type `nucleus_store::BTree` into an item whose name a macro passes";
        for src in [
            "use nucleus_store::BTree;\nmacro_rules! c { ($f:ident) => { BTree::$f } }\npub fn k() -> usize { c!(CAP) }",
            "use nucleus_store::BTree;\nmacro_rules! c { ($f:ident) => { <BTree>::$f } }\npub fn k() -> usize { c!(CAP) }",
            "use nucleus_store::BTree as T;\nmacro_rules! c { ($f:ident) => { T::$f } }\npub fn k() -> usize { c!(CAP) }",
        ] {
            let m = msgs(src, &a);
            assert_eq!(m.len(), 2, "{src}: {m:?}");
            assert_eq!(m[0].0, 2, "{src}: {m:?}");
            assert!(m[0].1.starts_with(steps), "{src}: {:?}", m[0].1);
            // And the invocation that hands the rule its name.
            assert!(
                m[1].1.starts_with(
                    "macro `c!` is given `CAP`, a name withheld from the listed type `nucleus_store::BTree`"
                ),
                "{src}: {:?}",
                m[1].1
            );
        }
        // The same through `Self`, in a rule that lands inside an impl for the type.
        let m = msgs(
            "macro_rules! c { ($f:ident) => { Self::$f } }\npub trait Ext { fn go() -> usize; }\nimpl Ext for nucleus_store::BTree {\n    fn go() -> usize { c!(CAP) }\n}",
            &a,
        );
        assert_eq!(m.len(), 2, "{m:?}");
        assert!(m.iter().all(|(l, _)| *l == 4), "{m:?}");
        let says = |start: &str| m.iter().any(|(_, msg)| msg.starts_with(start));
        assert!(
            says(
                "macro `c!` is invoked inside an impl for the listed type `nucleus_store::BTree`, and its body reaches an item of the type through `Self` whose name a macro passes"
            ),
            "{m:?}"
        );
        assert!(says("macro `c!` is given `CAP`, a name withheld"), "{m:?}");
        // A withheld name given to a macro whose rules step from a macro variable
        // into an item: the method or item it becomes is not written.
        for (src, name) in [
            (
                "use nucleus_store::BTree;\nmacro_rules! call { ($x:expr, $m:ident) => { $x.$m() } }\npub fn k(t: &BTree) -> u64 { call!(t, root_page) }",
                "call",
            ),
            (
                "use nucleus_store::BTree;\nmacro_rules! outer { ($x:expr, $m:ident) => { inner!($x, $m) } }\nmacro_rules! inner { ($x:expr, $m:ident) => { $x.$m() } }\npub fn k(t: &BTree) -> u64 { outer!(t, root_page) }",
                "outer",
            ),
            // A step into a variable is a step, on any type.
            (
                "macro_rules! c { ($f:ident) => { Thing::$f } }\npub struct Thing;\nimpl Thing { pub const CAP: usize = 1; }\npub fn k() -> usize { c!(root_page) }",
                "c",
            ),
        ] {
            let m = msgs(src, &a);
            assert_eq!(m.len(), 1, "{src}: {m:?}");
            assert!(
                m[0].1.starts_with(&format!(
                    "macro `{name}!` is given `root_page`, a name withheld from the listed type `nucleus_store::BTree`, and its rules are the crate's own"
                )),
                "{src}: {:?}",
                m[0].1
            );
        }
        // Free: a macro of the toolchain has no rules here; a name that is not
        // withheld. (A macro of the crate given a withheld name is refused
        // whatever its rules look like: `a_withheld_name_is_not_given_to_a_
        // macro_of_the_crate_whatever_its_rules`.)
        assert!(msgs("pub fn k(new: u64, root_page: u64) -> String {\n    assert!(root_page > 0);\n    format!(\"{}\", new)\n}", &a).is_empty());
        let listed = list(&["nucleus_store::BTree", "nucleus_store::BTree::new"]);
        assert!(msgs("use nucleus_store::BTree;\nmacro_rules! call { ($x:expr, $m:ident) => { $x.$m() } }\npub fn k() -> u64 { call!(1, new) }", &listed).is_empty());
    }

    #[test]
    fn a_name_a_core_crate_gives_a_listed_type_is_followed() {
        let inherent = core();
        let a = list(&["nucleus_store::BTree", "nucleus_store::proj"]);
        // A projection a core crate declares: `<MemEnv as Env>::File` is
        // `BTree` there. The standard crate binds it to a name of its own
        // (`type Y = …`), and never writes that the name is the type.
        let core = "pub trait Env { type File; }\npub struct MemEnv;\nimpl Env for MemEnv { type File = crate::BTree; }\npub use crate::BTree as Handle;";
        let alias = "use nucleus_store::proj::{Env, MemEnv, Handle};\ntype Y = <MemEnv as Env>::File;\npub fn k() -> usize {\n    let _ = Y::open(7);\n    Y::CAP + Handle::CAP\n}";
        let v = check_files_core(&[core], &[("crates/zz/src/lib.rs", alias)], &a, &inherent);
        assert_eq!(v[0].len(), 3, "{v:?}");
        assert_eq!(
            (
                v[0][0].line,
                v[0][0]
                    .msg
                    .starts_with("`BTree::open` is `nucleus_store::BTree::open`")
            ),
            (4, true),
            "{v:?}"
        );
        assert!((v[0][1].line, v[0][2].line) == (5, 5), "{v:?}");
        assert!(
            v[0][1]
                .msg
                .starts_with("`BTree::CAP` is `nucleus_store::BTree::CAP`")
                && v[0][2]
                    .msg
                    .starts_with("`BTree::CAP` is `nucleus_store::BTree::CAP`"),
            "{v:?}"
        );
        // Without the core sources, the standard crate alone: `File` is no
        // name it knows, so the alias binds nothing; `Y` is then a type alias
        // and `Handle` an unresolved name, heads the lint cannot vouch for:
        // refused by rule H, each use.
        let v = check_files(&[("crates/zz/src/lib.rs", alias)], &a, &inherent);
        assert_eq!(v[0].len(), 3, "{v:?}");
        assert!(
            v[0].iter()
                .all(|v| v.msg.contains("is not one the lint can vouch for")),
            "{v:?}"
        );
        // A rule of the lint is by name: the projection's name, as a path
        // segment, is the listed type wherever the standard crate meets it.
        let v = check_files_core(
            &[core],
            &[(
                "crates/zz/src/lib.rs",
                "use nucleus_store::proj::{Env, MemEnv};\npub fn k() -> usize {\n    let _ = <MemEnv as Env>::File::open(7);\n    MemEnv::File::CAP\n}",
            )],
            &a,
            &inherent,
        );
        assert_eq!(v[0].len(), 2, "{v:?}");
        assert!(
            v[0][1]
                .msg
                .starts_with("`BTree::CAP` is `nucleus_store::BTree::CAP`"),
            "{v:?}"
        );
    }

    #[test]
    fn a_withheld_name_past_a_segment_the_lint_cannot_see_is_refused() {
        let inherent = core();
        let a = list(&["nucleus_store::BTree"]);
        let msgs = |src: &str| {
            check_with(src, &a, &inherent)
                .into_iter()
                .map(|v| (v.line, v.msg))
                .collect::<Vec<_>>()
        };
        let same = "pub trait Same { type Me; }\nimpl<A> Same for A { type Me = A; }\n";
        let through = |seg: &str, w: &str| {
            format!(
                "`{w}` is withheld from the listed type `nucleus_store::BTree`, and the path to it goes through `{seg}`"
            )
        };
        // The projection written without brackets, at one level and two; past
        // a turbofish on the type; with generic arguments on the segment; from
        // the type's own full path; an item's name passed on to a macro.
        for (src, line, seg, w) in [
            (
                format!(
                    "{same}use nucleus_store::BTree;\npub fn k() -> u64 {{ <BTree as Same>::Me::open(7) }}"
                ),
                4,
                "Me",
                "open",
            ),
            (
                format!(
                    "{same}use nucleus_store::BTree;\npub fn k() -> u64 {{ <<BTree as Same>::Me as Same>::Me::CAP }}"
                ),
                4,
                "Me",
                "CAP",
            ),
            (
                format!(
                    "{same}use nucleus_store::BTree;\npub fn k() -> u64 {{ BTree::<u8>::Me::open(7) }}"
                ),
                4,
                "Me",
                "open",
            ),
            (
                format!(
                    "{same}use nucleus_store::BTree;\npub fn k() -> u64 {{ BTree::Me::<u8>::CAP }}"
                ),
                4,
                "Me",
                "CAP",
            ),
            (
                format!(
                    "{same}use nucleus_store::BTree;\npub fn k() -> u64 {{ nucleus_store::BTree::Me::open(7) }}"
                ),
                4,
                "Me",
                "open",
            ),
        ] {
            let m = msgs(&src);
            assert_eq!(m.len(), 1, "{src}: {m:?}");
            assert_eq!(
                (m[0].0, m[0].1.starts_with(&through(seg, w))),
                (line, true),
                "{src}: {m:?}"
            );
        }
        // `Self` as the root, inside an impl for the type.
        let m = msgs(&format!(
            "{same}pub trait Ext {{ fn k() -> usize; }}\nimpl Ext for nucleus_store::BTree {{\n    fn k() -> usize {{\n        <Self as Same>::Me::CAP\n    }}\n}}"
        ));
        assert_eq!(m.len(), 1, "{m:?}");
        assert!(m[0].1.starts_with(&through("Me", "CAP")), "{m:?}");
        // An item's name passed to a macro through such a segment.
        let m = msgs(
            "pub trait Same { type Me; }\nimpl<A> Same for A { type Me = A; }\nuse nucleus_store::BTree;\nmacro_rules! m { ($x:expr, $f:ident) => { $x.$f() } }\npub fn k() -> u64 { <BTree as Same>::Me::$f }",
        );
        assert_eq!(m.len(), 1, "{m:?}");
        assert!(m[0].1.starts_with("`Me::$…` steps through"), "{m:?}");
        // Once: with the projection in brackets too, the name after `>::` is
        // reported by the rule on it, and the chain stops at the `>`.
        let m = msgs(&format!(
            "{same}use nucleus_store::BTree;\npub fn k() -> u64 {{ <<BTree as Same>::Me>::open(7) }}"
        ));
        assert_eq!(m.len(), 1, "{m:?}");
        assert!(m[0].1.starts_with("`open` follows `>::`"), "{m:?}");
        // Not withheld: free. A method call is no path.
        for src in [
            format!(
                "{same}use nucleus_store::BTree;\npub fn k(t: &BTree) -> usize {{ <BTree as Same>::Me::len(&t) }}"
            ),
            "pub fn k(t: &std::vec::Vec<u8>) -> usize { t.iter().len() }".to_string(),
        ] {
            let m = msgs(&src);
            assert!(
                m.is_empty() || !m[0].1.contains("goes through"),
                "{src}: {m:?}"
            );
        }
        // The item listed: free.
        let listed = list(&["nucleus_store::BTree", "nucleus_store::BTree::open"]);
        let m = check_with(
            &format!(
                "{same}use nucleus_store::BTree;\npub fn k() -> u64 {{ <BTree as Same>::Me::open(7) }}"
            ),
            &listed,
            &inherent,
        );
        assert!(m.is_empty(), "{m:?}");
    }

    #[test]
    fn a_withheld_name_after_an_angle_is_refused_whatever_stands_inside() {
        let inherent = core();
        let a = list(&["nucleus_store::BTree"]);
        let msgs = |src: &str, a: &[String]| {
            check_with(src, a, &inherent)
                .into_iter()
                .map(|v| (v.line, v.msg))
                .collect::<Vec<_>>()
        };
        // A type reached through a type-level identity: a generic alias whose
        // right side never names it, an associated type that is the type itself,
        // a turbofish, one alias inside another.
        for (src, line, w) in [
            (
                "pub type Id<A> = A;\npub fn k() -> usize { <Id<nucleus_store::BTree>>::CAP }",
                2,
                "CAP",
            ),
            (
                "pub type Id<A> = A;\nuse nucleus_store::BTree;\npub fn k() -> usize { <Id<BTree>>::CAP }",
                3,
                "CAP",
            ),
            (
                "pub type Wrap<A> = A;\npub type Id<A> = A;\nuse nucleus_store::BTree;\npub fn k() -> usize { Wrap<Id<BTree>>::CAP }",
                4,
                "CAP",
            ),
            (
                "pub trait Same { type Me; }\nimpl<A> Same for A { type Me = A; }\npub fn k() -> u64 { <<nucleus_store::BTree as Same>::Me>::open(7) }",
                3,
                "open",
            ),
            (
                "pub trait Same { type Me; }\nimpl<A> Same for A { type Me = A; }\nuse nucleus_store::BTree;\npub fn k() -> usize { <<BTree as Same>::Me>::CAP }",
                4,
                "CAP",
            ),
            (
                "pub type Id<A> = A;\npub fn k() -> u64 { Id::<Id<nucleus_store::BTree>>::open(7) }",
                2,
                "open",
            ),
            // Inside a toolchain macro's arguments, as anywhere.
            (
                "pub type Id<A> = A;\nuse nucleus_store::BTree;\npub fn k() -> usize { assert_eq!(<Id<BTree>>::CAP, 1) }",
                3,
                "CAP",
            ),
        ] {
            let m = msgs(src, &a);
            assert_eq!(m.len(), 1, "{src}: {m:?}");
            assert_eq!(m[0].0, line, "{src}: {m:?}");
            assert!(
                m[0].1.starts_with(&format!(
                    "`{w}` follows `>::` and is withheld from the listed type `nucleus_store::BTree`"
                )),
                "{src}: {:?}",
                m[0].1
            );
        }
        // Inside a macro of the crate's arguments, the same, and rule M with it:
        // a withheld name is refused wherever it stands in such an invocation.
        let m = msgs(
            "pub type Id<A> = A;\nuse nucleus_store::BTree;\nmacro_rules! m { ($e:expr) => { $e } }\npub fn k() -> usize { m!(<Id<BTree>>::CAP) }",
            &a,
        );
        assert_eq!(m.len(), 2, "{m:?}");
        assert!(m[0].1.starts_with("`CAP` follows `>::`"), "{m:?}");
        assert!(m[1].1.starts_with("macro `m!` is given `CAP`"), "{m:?}");
        // Narrowed (the third REWORK, finding 4): a turbofish, or generic
        // arguments, on a head the lint can vouch for are the toolchain's or
        // the crate's own, and free. The first version refused them as the
        // collision, six `Vec::<…>::new()` paths in nucleus-wire among them.
        for src in [
            "pub fn k() -> Vec<u8> { Vec::<u8>::new() }",
            "pub fn k() -> Vec<u8> { Vec<u8>::new() }",
            "pub fn k() -> Option<u8> { Option::<u8>::CAP() }",
            "pub fn k() -> Vec<u32> { Vec::<u32>::new() }",
            "use std::collections::HashMap;\npub fn k() { let _ = HashMap::<String, u8>::new(); }",
            "pub struct Wrap<A>(pub A);\nimpl<A> Wrap<A> { pub const CAP: usize = 1; }\npub fn k() -> usize { Wrap::<u8>::CAP + Wrap<u8>::CAP }",
        ] {
            assert!(msgs(src, &a).is_empty(), "{src}: {:?}", msgs(src, &a));
        }
        // An alias made by a macro is no proven head: refused whole, as a
        // bracket is; and a path that goes on past the item is judged again.
        let m = msgs(
            "macro_rules! mk { ($n:ident) => { pub type $n<A> = A; } }\nmk!(V2);\npub fn k() -> usize { V2::<nucleus_store::BTree>::CAP }",
            &a,
        );
        assert_eq!(m.len(), 1, "{m:?}");
        assert!(
            m[0].1
                .starts_with("`BTree::CAP` is `nucleus_store::BTree::CAP`"),
            "{m:?}"
        );
        let m = msgs(
            "pub fn k() -> u8 { Vec::<u8>::IntoIter::new().count() as u8 }",
            &a,
        );
        assert_eq!(m.len(), 1, "{m:?}");
        assert!(
            m[0].1.contains("the path to it is `Vec::IntoIter::new`"),
            "{m:?}"
        );
        // A return type written with leading colons is no bracket: `-> ::CAP`.
        let arrow = "pub fn f() -> ::CAP { 1 }";
        assert!(msgs(arrow, &a).is_empty(), "{:?}", msgs(arrow, &a));
        // Not withheld: free. The item listed: free.
        for (src, a) in [
            ("pub fn k() -> Vec<u8> { Vec::<u8>::with_capacity(4) }", &a),
            ("pub fn k() -> Option<u8> { Option::<u8>::None }", &a),
            ("pub fn k(r: Result<u8, ()>) -> Option<u8> { r.ok() }", &a),
            (
                "pub fn k() -> Vec<u8> { Vec::<u8>::new() }",
                &list(&["nucleus_store::BTree", "nucleus_store::BTree::new"]),
            ),
        ] {
            assert!(msgs(src, a).is_empty(), "{src}: {:?}", msgs(src, a));
        }
        // Where the short form reads the path, it reports and this rule does not: once.
        for src in [
            "pub fn f() -> BTree { <nucleus_store::BTree>::open(1) }",
            "use nucleus_store::BTree;\npub fn f() -> BTree { <BTree>::open(1) }",
            "pub fn f() -> nucleus_store::BTree { nucleus_store::BTree::<u8>::open(1) }",
            "pub type Id<A> = A;\nuse nucleus_store::BTree;\npub fn k() -> u64 { Id<BTree>::open(7) }",
            "pub type Id<A> = A;\npub fn k() -> u64 { Id::<nucleus_store::BTree>::open(7) }",
        ] {
            let m = msgs(src, &a);
            assert_eq!(m.len(), 1, "{src}: {m:?}");
            assert!(
                m[0].1
                    .starts_with("`BTree::open` is `nucleus_store::BTree::open`"),
                "{src}: {:?}",
                m[0].1
            );
        }
    }

    #[test]
    fn a_macro_of_the_crate_is_not_renamed() {
        let inherent = core();
        let both = list(&["nucleus_store::BTree", "nucleus_store::BTree::new"]);
        let msgs = |src: &str| {
            check_with(src, &both, &inherent)
                .into_iter()
                .map(|v| (v.line, v.msg))
                .collect::<Vec<_>>()
        };
        // A macro of the crate renamed by `use`: directly, again, inside a
        // module and reached by a path, to a name a macro passes, and by a
        // path a macro passes. Each is refused on its `use`, and the renamed
        // call is not left free to read as one of the toolchain's.
        for (src, line, start) in [
            (
                "macro_rules! go { () => { Self::CAP } }\nuse go as gg;\npub trait Ext { fn k() -> usize; }\nimpl Ext for nucleus_store::BTree {\n    fn k() -> usize { gg!() }\n}",
                2,
                "`use go as gg;` renames a macro the crate defines",
            ),
            (
                "mod m { macro_rules! call { ($x:expr, $m:ident) => { $x.$m() } } pub(crate) use call as cc; }\npub fn k() -> u64 { let t = nucleus_store::BTree::new(); m::cc!(t, root_page) }",
                1,
                "`use call as cc;` renames a macro the crate defines",
            ),
            (
                "macro_rules! go { () => { Self::CAP } }\npub trait Ext { fn k() -> usize; }\nimpl Ext for nucleus_store::BTree {\n    fn k() -> usize { macro_rules! imp { ($n:ident) => { use go as $n; } } imp!(gg); gg!() }\n}",
                4,
                "`use go as $…;` binds a macro the crate defines to a name a macro passes",
            ),
            (
                "macro_rules! imp { ($p:path) => { pub use $p as re; } }\nimp!(core::fmt::Debug);\npub fn k() -> usize { 1 }",
                1,
                "`use $… as re;` renames whatever path a macro passes",
            ),
            (
                "macro_rules! imp { ($p:path, $n:ident) => { pub use $p as $n; } }\nimp!(core::fmt::Debug as X);\npub fn k() -> usize { 1 }",
                1,
                "`use $… as $…;` binds whatever path a macro passes",
            ),
        ] {
            let m = msgs(src);
            assert!(
                !m.is_empty() && m[0].0 == line && m[0].1.starts_with(start),
                "{src}: {m:?}"
            );
            assert!(
                m.iter()
                    .all(|(_, msg)| msg.starts_with("`use ") || msg.starts_with("macro `")),
                "{src}: {m:?}"
            );
        }
        // A rename of a rename.
        let m = msgs(
            "macro_rules! call { ($x:expr, $m:ident) => { $x.$m() } }\nuse call as cc;\nuse cc as dd;\npub fn k(t: &nucleus_store::BTree) -> u64 { dd!(t, root_page) }",
        );
        assert_eq!(m.len(), 2, "{m:?}");
        assert!(
            m[0].0 == 2 && m[0].1.starts_with("`use call as cc;` renames"),
            "{m:?}"
        );
        assert!(
            m[1].0 == 3
                && m[1]
                    .1
                    .starts_with("`use cc as dd;` renames a macro the crate defines"),
            "{m:?}"
        );
        // Through another file of the crate: the name is renamed there and used here.
        let v = check_files(
            &[
                (
                    "crates/zz/src/lib.rs",
                    "mod m;\nuse m::gg;\npub trait Ext { fn k() -> usize; }\nimpl Ext for nucleus_store::BTree {\n    fn k() -> usize { gg!() }\n}",
                ),
                (
                    "crates/zz/src/m.rs",
                    "macro_rules! go { () => { Self::CAP } }\npub(crate) use go as gg;",
                ),
            ],
            &both,
            &inherent,
        );
        assert!(v[0].is_empty(), "{v:?}");
        assert!(
            v[1].len() == 1
                && v[1][0].line == 2
                && v[1][0]
                    .msg
                    .starts_with("`use go as gg;` renames a macro the crate defines"),
            "{v:?}"
        );
        // Free: a macro of the toolchain renamed; a type of the crate renamed; a
        // macro imported under the name it was defined with.
        for src in [
            "use std::mem::swap as sw;\npub fn k(a: &mut u8, b: &mut u8) { sw(a, b); }",
            "mod m { pub struct Thing; }\nuse m::Thing as T2;\npub fn k() -> Option<T2> { None }",
            "macro_rules! go { () => { 1 } }\npub(crate) use go;\npub fn k() -> usize { go!() }",
            "macro_rules! go { () => { 1 } }\nmod m { pub(super) use crate::go; }\npub fn k() -> usize { m::go!() }",
            "macro_rules! go { () => { 1 } }\npub use go;\npub fn k() -> usize { go!() }",
        ] {
            assert!(msgs(src).is_empty(), "{src}: {:?}", msgs(src));
        }
    }

    #[test]
    fn a_withheld_name_is_not_given_to_a_macro_of_the_crate_whatever_its_rules() {
        let inherent = core();
        let both = list(&["nucleus_store::BTree", "nucleus_store::BTree::new"]);
        let msgs = |src: &str, a: &[String]| {
            check_with(src, a, &inherent)
                .into_iter()
                .map(|v| (v.line, v.msg))
                .collect::<Vec<_>>()
        };
        let given = |name: &str, w: &str| {
            format!(
                "macro `{name}!` is given `{w}`, a name withheld from the listed type `nucleus_store::BTree`, and its rules are the crate's own"
            )
        };
        // The step is assembled from what the rules are given: the `.` itself.
        let src = "macro_rules! join { ($a:expr, $d:tt, $b:ident) => { $a $d $b () } }\nmacro_rules! call { ($x:expr, $m:ident) => { join!($x, ., $m) } }\npub fn k() -> u64 { let t = nucleus_store::BTree::new(); call!(t, root_page) }";
        let m = msgs(src, &both);
        assert_eq!(m.len(), 1, "{m:?}");
        assert!(
            m[0].0 == 3 && m[0].1.starts_with(&given("call", "root_page")),
            "{m:?}"
        );
        // Whatever the rules look like: they ignore what they are given.
        let src = "macro_rules! ignore { ($x:ident) => { () } }\npub fn k(root_page: u64) { ignore!(root_page); }";
        let m = msgs(src, &both);
        assert_eq!(m.len(), 1, "{m:?}");
        assert!(m[0].1.starts_with(&given("ignore", "root_page")), "{m:?}");
        // A const's name too, and a name that reaches the rules of a macro they invoke.
        for (src, name, w) in [
            (
                "macro_rules! c { ($f:ident) => { let _ = 1; } }\npub fn k() -> usize { c!(CAP) }",
                "c",
                "CAP",
            ),
            (
                "macro_rules! outer { ($x:expr, $m:ident) => { inner!($x, $m) } }\nmacro_rules! inner { ($x:expr, $m:ident) => { $x.$m() } }\npub fn k() -> u64 { let t = nucleus_store::BTree::new(); outer!(t, root_page) }",
                "outer",
                "root_page",
            ),
        ] {
            let m = msgs(src, &both);
            assert_eq!(m.len(), 1, "{src}: {m:?}");
            assert!(m[0].1.starts_with(&given(name, w)), "{src}: {:?}", m[0].1);
        }
        // Free: a macro of the toolchain, given variables named like withheld items; a name that is listed.
        assert!(msgs("pub fn k(open: u64, root_page: u64, CAP: usize) -> String {\n    assert!(open > 0);\n    assert_eq!(root_page, root_page);\n    let v = vec![open, root_page];\n    println!(\"{open} {root_page} {}\", CAP);\n    format!(\"{:?} {}\", v, open)\n}", &both).is_empty());
        assert!(msgs("macro_rules! ignore { ($x:ident) => { () } }\npub fn k(new: u64) { ignore!(new); }", &both).is_empty());
        // Free: a metavariable's own name is not an argument.
        assert!(msgs("macro_rules! outer { ($root_page:ident) => { ignore!($root_page) } }\nmacro_rules! ignore { ($x:ident) => { () } }\npub fn k() { outer!(y) }", &both).is_empty());
    }
    #[test]
    fn a_withheld_name_is_refused_after_any_head_the_lint_cannot_vouch_for() {
        let inherent = core();
        let a = list(&["nucleus_store::BTree"]);
        let msgs = |src: &str| {
            check_with(src, &a, &inherent)
                .into_iter()
                .map(|v| (v.line, v.msg))
                .collect::<Vec<_>>()
        };
        let not_vouched = |path: &str, seg: &str| {
            format!(
                "the path to it is `{path}`: its segment `{seg}` is not one the lint can vouch for"
            )
        };
        // `use … as X` binds `X`, not the name it imports: with `use std::sync::Arc
        // as StdArc;` in a module, `Arc` is still the toolchain's, and
        // `StdArc` is a name the crate binds, never proven.
        let m = msgs(
            "use std::sync::Arc;\nmod m {\n    use std::sync::Arc as StdArc;\n    pub fn q() {}\n}\npub fn k() -> usize {\n    let a = Arc::<u8>::new(5);\n    let b = StdArc::<u8>::new(5);\n    *a as usize + *b as usize\n}",
        );
        assert!(
            m.len() == 1 && m[0].0 == 8 && m[0].1.starts_with("`new` follows `>::`"),
            "{m:?}"
        );
        // A by-name alias whose name a declared type shares, in another module
        // (`s::Id`): the binding wins, the declaration does not vouch for it.
        let m = msgs(
            "pub mod s { pub struct Id; }\npub type Id<A> = A;\npub trait Same { type Me; }\nimpl<A> Same for A { type Me = A; }\nfn g<T: Same<Me = nucleus_store::BTree>>() -> usize {\n    Id::<T::Me>::CAP\n}\npub fn k() -> usize {\n    g::<nucleus_store::BTree>()\n}",
        );
        assert!(
            m.len() == 1 && m[0].1.starts_with("`CAP` follows `>::`"),
            "{m:?}"
        );
        // The gate's N7 and N7b: a shorthand projection off a generic
        // parameter. The parameter is no head the lint can vouch for, and
        // neither is the associated type.
        for (src, path, seg) in [
            (
                "pub trait Same { type Me; }\nimpl<A> Same for A { type Me = A; }\nfn g<T: Same<Me = nucleus_store::BTree>>() -> usize { T::Me::CAP }\npub fn k() -> usize { g::<nucleus_store::BTree>() }",
                "T::Me::CAP",
                "T",
            ),
            (
                "fn g<T: IntoIterator<Item = nucleus_store::BTree>>() -> usize { T::Item::CAP }\npub fn k() -> usize { g::<Option<nucleus_store::BTree>>() }",
                "T::Item::CAP",
                "T",
            ),
            // A type alias as the head, with or without a turbofish. The
            // turbofish one is rule I's, whole: it is not vouched for either.
            (
                "pub type Id<A> = A;\npub fn k() -> usize { Id::<u8>::CAP }",
                "Id::<u8>::CAP",
                "",
            ),
            (
                "pub type Y = <u8 as Same>::Out;\npub fn k() -> usize { Y::CAP }",
                "Y::CAP",
                "Y",
            ),
            // A name the crate binds by `use … as`.
            (
                "pub struct Thing;\npub use Thing as T2;\npub fn k() -> usize { T2::CAP }",
                "T2::CAP",
                "T2",
            ),
            // A module the lint cannot see declared.
            (
                "pub fn k() -> usize { crate::m::CAP }",
                "crate::m::CAP",
                "m",
            ),
            // A generic parameter's own associated item.
            ("pub fn k<T: Local>() -> usize { T::new() }", "T::new", "T"),
        ] {
            let m = msgs(src);
            assert_eq!(m.len(), 1, "{src}: {m:?}");
            if seg.is_empty() {
                assert!(m[0].1.starts_with("`CAP` follows `>::`"), "{src}: {m:?}");
            } else {
                assert!(m[0].1.contains(&not_vouched(path, seg)), "{src}: {m:?}");
            }
        }
        // Proven heads, free: a module and a type the crate declares, the
        // prelude, std, another crate's root, a sibling standard crate's own
        // declared type, and a const of a declared type.
        let tokens: Vec<Vec<Token>> = [
            "pub mod m { pub const CAP: usize = 1; }\npub struct Thing;\nimpl Thing { pub const CAP: usize = 2; pub fn new() -> Self { Thing } }\npub fn k() -> usize { m::CAP + Thing::CAP + crate::m::CAP + self::m::CAP + Vec::<u32>::new().len() + std::sync::atomic::AtomicU8::new(1).get_add(1) as usize + dep::thing::CAP + zz_a::Other::CAP + ::m::CAP }",
            "pub struct Other;\nimpl Other { pub const CAP: usize = 3; }\n",
        ]
        .iter()
        .map(|s| lex(s))
        .collect();
        let v = check_all(
            &tokens,
            None,
            &a,
            &inherent,
            &[],
            &Crates {
                siblings: vec!["zz_a".to_string()],
                externals: vec!["dep".to_string()],
            },
        );
        assert!(v.iter().all(|f| f.is_empty()), "{v:?}");
        // A name imported from std without `as` is std's whole (`thread::Builder::new()`,
        // six paths in nucleus-wire refused before it was read so); a module
        // that gives its name to a function too is still the module's.
        for src in [
            "use std::thread;\npub fn k() -> bool { thread::Builder::new().spawn(|| ()).is_err() }",
            "pub mod catalog { pub struct Stat; }\nimpl catalog::Stat { pub const CAP: usize = 3; pub fn new() -> Self { catalog::Stat } }\npub fn catalog() -> usize { catalog::Stat::CAP }\npub fn k() -> usize {\n    let _ = catalog::Stat::new();\n    catalog::Stat::CAP\n}",
            "extern crate std as s;\npub fn k() -> usize { s::option::Option::<u8>::None.unwrap_or(0) as usize }",
        ] {
            assert!(msgs(src).is_empty(), "{src}: {:?}", msgs(src));
        }
        // Without the metadata, `dep` and `zz_a` are no roots the lint can
        // name: refused, both.
        let v = check_all(&tokens, None, &a, &inherent, &[], &Crates::default());
        assert_eq!(v[0].len(), 2, "{v:?}");
        let segs: Vec<&str> = v[0]
            .iter()
            .map(|v| {
                v.msg
                    .split("its segment `")
                    .nth(1)
                    .unwrap_or_default()
                    .split('`')
                    .next()
                    .unwrap_or_default()
            })
            .collect();
        assert_eq!(segs, ["dep", "zz_a"], "{v:?}");
        // A sibling crate's alias of the listed type: the short form's.
        let v = check_all(
            &[
                lex("pub fn k() -> usize { zz_a::Tree::CAP }"),
                lex("pub use nucleus_store::BTree as Tree;"),
            ],
            None,
            &a,
            &inherent,
            &[],
            &Crates {
                siblings: vec!["zz_a".to_string()],
                externals: vec![],
            },
        );
        assert_eq!(v[0].len(), 1, "{v:?}");
        assert!(
            v[0][0]
                .msg
                .starts_with("`BTree::CAP` is `nucleus_store::BTree::CAP`"),
            "{v:?}"
        );
        // A core-rooted path is the allowlist's to judge whole: rule H adds
        // nothing. Nothing below a listed type is proven
        // (`nucleus_store::BTree::Me::root_page`, the chain's).
        let listed = list(&["nucleus_store::BTree", "nucleus_store::BTree::new"]);
        assert!(
            check_with(
                "pub fn k() -> nucleus_store::BTree { nucleus_store::BTree::new() }",
                &listed,
                &inherent
            )
            .is_empty()
        );
        let m = msgs(
            "pub trait Same { type Me; }\nimpl<A> Same for A { type Me = A; }\npub fn k() -> u64 { nucleus_store::BTree::Me::root_page(&nucleus_store::BTree::new()) }",
        );
        assert!(m.iter().any(|(_, m)| m.starts_with("`root_page` is withheld from the listed type `nucleus_store::BTree`, and the path to it goes through `Me`")), "{m:?}");
    }

    #[test]
    fn self_in_an_impl_the_lint_cannot_resolve_may_be_a_listed_type() {
        let inherent = core();
        let a = list(&["nucleus_store::BTree", "nucleus_store::BTree::new"]);
        let msgs = |src: &str| {
            check_with(src, &a, &inherent)
                .into_iter()
                .map(|v| (v.line, v.msg))
                .collect::<Vec<_>>()
        };
        let maybe = |w: &str| {
            format!(
                "`Self::{w}`: `Self` is the self type of an impl whose head the lint cannot vouch for (a type alias, a generic parameter, a projection or a name it cannot place), so it may be the listed type `nucleus_store::BTree`"
            )
        };
        // The gate's N4: the listed type inside the generic arguments of an
        // alias. `Self` there is the listed type. Both of its lines.
        let m = msgs(
            "pub type Id<A> = A;\npub trait Ext { fn c() -> usize; }\nimpl Ext for Id<nucleus_store::BTree> {\n    fn c() -> usize {\n        let _t = Self::open(7);\n        Self::CAP\n    }\n}",
        );
        let mine: Vec<_> = m.iter().filter(|(_, m)| m.starts_with("`Self::")).collect();
        assert_eq!(mine.len(), 2, "{m:?}");
        assert_eq!((mine[0].0, mine[1].0), (5, 6), "{m:?}");
        assert!(
            mine[0].1.starts_with(&maybe("open")) && mine[1].1.starts_with(&maybe("CAP")),
            "{m:?}"
        );
        for (src, line, w) in [
            (
                "pub type Id<A> = A;\npub trait Ext { fn c() -> usize; }\nimpl Ext for Id<nucleus_store::BTree> {\n    fn c() -> usize {\n        <Self>::CAP\n    }\n}",
                5,
                "CAP",
            ),
            // A projection: `type Out = BTree` in the impl is legal.
            (
                "pub trait Tr { type Out; }\nimpl Tr for u8 { type Out = u8; }\npub trait Ext { fn c() -> usize; }\nimpl Ext for <u8 as Tr>::Out {\n    fn c() -> usize {\n        Self::CAP\n    }\n}",
                6,
                "CAP",
            ),
            // A generic parameter: not a head the lint can vouch for either.
            (
                "pub trait Ext { fn c() -> usize; }\nimpl<T: Copy> Ext for T {\n    fn c() -> usize {\n        Self::CAP\n    }\n}",
                4,
                "CAP",
            ),
        ] {
            let m = msgs(src);
            let mine: Vec<_> = m.iter().filter(|(_, m)| m.starts_with("`Self::")).collect();
            assert_eq!(mine.len(), 1, "{src}: {m:?}");
            assert_eq!(mine[0].0, line, "{src}: {m:?}");
            assert!(mine[0].1.starts_with(&maybe(w)), "{src}: {:?}", mine[0].1);
        }
        // `Self::$f` there, and `Self` handed to a macro there.
        let m = msgs(
            "pub type Id<A> = A;\npub trait Ext { fn c() -> usize; }\nimpl Ext for Id<nucleus_store::BTree> {\n    fn c() -> usize {\n        let _ = Self::$f;\n        let _ = call!(Self);\n        0\n    }\n}",
        );
        assert_eq!(m.len(), 2, "{m:?}");
        assert!(
            m[0].1
                .starts_with("`Self::$…` steps from a self type the lint cannot resolve"),
            "{m:?}"
        );
        assert!(m[1].1.starts_with("`Self` is handed to a macro as an argument inside an impl whose self type the lint cannot resolve"), "{m:?}");
        // A macro invoked there, whose rules reach an item through `Self`.
        let m = msgs(
            "macro_rules! go { () => { Self::CAP } }\npub type Id<A> = A;\npub trait Ext { fn c() -> usize; }\nimpl Ext for Id<nucleus_store::BTree> {\n    fn c() -> usize {\n        go!()\n    }\n}",
        );
        assert_eq!(m.len(), 1, "{m:?}");
        assert!(
            m[0].1.starts_with("macro `go!` is invoked inside an impl whose self type the lint cannot resolve to a type of its own, so `Self` there may be the listed type `nucleus_store::BTree`, and its body reaches an item of the type through `Self`"),
            "{m:?}"
        );
        // Resolved: a compound type (rustc reaches no inherent item of the
        // referent through it), the prelude, a type the crate declares, a
        // core type that is not listed, and `Self` in a trait.
        for src in [
            "pub trait Ext { fn c() -> usize; }\nimpl Ext for &nucleus_store::BTree {\n    fn c() -> usize {\n        Self::CAP\n    }\n}",
            "pub trait Ext { fn c() -> usize; }\nimpl Ext for Box<nucleus_store::BTree> {\n    fn c() -> usize {\n        Self::CAP\n    }\n}",
            "pub trait Ext { fn c() -> usize; }\nimpl Ext for Vec<nucleus_store::BTree> {\n    fn c() -> usize {\n        Self::new().len()\n    }\n}",
            "pub struct Wrap<A>(pub A);\nimpl<A> Wrap<A> {\n    pub const CAP: usize = 1;\n}\npub trait Ext { fn c() -> usize; }\nimpl<A> Ext for Wrap<A> {\n    fn c() -> usize {\n        Self::CAP\n    }\n}",
            "pub trait Local {\n    fn c() -> usize {\n        Self::CAP\n    }\n    const CAP: usize = 2;\n}",
        ] {
            assert!(msgs(src).is_empty(), "{src}: {:?}", msgs(src));
        }
        // `impl Trait` in a method's signature is no impl block: read as one,
        // the method's body passed for the block and `Self` in it for another
        // type's. Both compiled and passed the second REWORK's lint clean.
        for (src, line) in [
            (
                "pub trait Ext { fn c(x: impl Copy) -> usize; }\nimpl Ext for nucleus_store::BTree {\n    fn c(_x: impl Copy) -> usize {\n        Self::CAP\n    }\n}",
                4,
            ),
            (
                "pub trait Ext { fn c() -> Box<impl Copy>; }\nimpl Ext for nucleus_store::BTree {\n    fn c() -> Box<impl Copy> {\n        let _ = Self::CAP;\n        Box::new(1)\n    }\n}",
                4,
            ),
            (
                "pub trait Ext { fn c() -> usize; }\nimpl Ext for nucleus_store::BTree {\n    fn c() -> usize {\n        fn inner(x: impl Copy) {}\n        let _ = inner(1);\n        Self::CAP\n    }\n}",
                6,
            ),
        ] {
            let m: Vec<_> = msgs(src)
                .into_iter()
                .filter(|(_, m)| m.starts_with("`Self::CAP`"))
                .collect();
            assert_eq!(m.len(), 1, "{src}: {m:?}");
            assert_eq!(m[0].0, line, "{src}: {m:?}");
        }
        // Between `Self` and the name in an impl for a declared type: the
        // segment may be the listed type (`type Me = BTree;` is legal there).
        let m = msgs(
            "pub trait Same { type Me; }\npub struct Thing;\nimpl Same for Thing { type Me = nucleus_store::BTree; }\npub trait Ext { fn c() -> usize; }\nimpl Ext for Thing {\n    fn c() -> usize {\n        Self::Me::CAP\n    }\n}",
        );
        assert_eq!(m.len(), 1, "{m:?}");
        assert!(
            m[0].1
                .starts_with("`BTree::CAP` is `nucleus_store::BTree::CAP`"),
            "{m:?}"
        );
        // A core type as the self type, with its own item listed: `Self::CAP`
        // is that type's (a type a core crate declares is a resolved head).
        let core = "pub mod tree { pub struct Other; impl Other { pub const CAP: usize = 3; } }";
        let all = list(&[
            "nucleus_store::BTree",
            "nucleus_store::BTree::new",
            "nucleus_store::tree::Other",
            "nucleus_store::tree::Other::CAP",
        ]);
        let v = check_files_core(
            &[core],
            &[(
                "crates/zz/src/lib.rs",
                "pub trait Ext { fn c() -> usize; }\nimpl Ext for nucleus_store::tree::Other {\n    fn c() -> usize {\n        Self::CAP\n    }\n}",
            )],
            &all,
            &inherent,
        );
        assert!(v[0].is_empty(), "{v:?}");
    }

    #[test]
    fn a_withheld_name_is_refused_anywhere_in_a_crate_macro_invocation() {
        let inherent = core();
        let both = list(&["nucleus_store::BTree", "nucleus_store::BTree::new"]);
        let msgs = |src: &str| {
            check_with(src, &both, &inherent)
                .into_iter()
                .map(|v| (v.line, v.msg))
                .collect::<Vec<_>>()
        };
        let given = |n: &str, w: &str| {
            format!(
                "macro `{n}!` is given `{w}`, a name withheld from the listed type `nucleus_store::BTree`"
            )
        };
        // The gate's N5, N6 and N15: a rule can match a literal prefix or
        // suffix, so no position in an invocation is free. N11 too.
        for (src, n, w, line) in [
            (
                "macro_rules! call { ($x:expr, x::$m:ident) => { $x.$m() } }\npub fn k() -> u64 { let t = nucleus_store::BTree::new(); call!(t, x::root_page) }",
                "call",
                "root_page",
                2,
            ),
            (
                "macro_rules! call { ($x:expr, < $m:ident) => { $x.$m() } }\npub fn k() -> u64 { let t = nucleus_store::BTree::new(); call!(t, < root_page) }",
                "call",
                "root_page",
                2,
            ),
            (
                "macro_rules! call { ($x:expr, $m:ident :: x) => { $x.$m() } }\npub fn k() -> u64 { let t = nucleus_store::BTree::new(); call!(t, root_page::x) }",
                "call",
                "root_page",
                2,
            ),
            (
                "macro_rules! call { ($x:expr, . $m:ident) => { $x.$m() } }\npub fn k() -> u64 { let t = nucleus_store::BTree::new(); call!(t, .root_page) }",
                "call",
                "root_page",
                2,
            ),
            // In a path, in a nested block, inside a macro of the toolchain
            // that the crate macro takes whole, and inside a rule.
            (
                "macro_rules! m { ($e:expr) => { $e } }\npub fn k() -> usize { m!(T::CAP) }",
                "m",
                "CAP",
                2,
            ),
            (
                "macro_rules! m { ($($t:tt)*) => { let _ = 0; } }\npub fn k() { m!({ let x = root_page; }) }",
                "m",
                "root_page",
                2,
            ),
            (
                "macro_rules! m { ($e:expr) => { $e } }\npub fn k(root_page: u64) -> String { m!(format!(\"{}\", root_page)) }",
                "m",
                "root_page",
                2,
            ),
            (
                "macro_rules! inner { ($x:expr) => { () } }\nmacro_rules! outer { () => { inner!(CAP) } }\npub fn k() { outer!(); }",
                "inner",
                "CAP",
                2,
            ),
        ] {
            let m = msgs(src);
            let mine: Vec<_> = m
                .iter()
                .filter(|(_, m)| m.starts_with(&given(n, w)))
                .collect();
            assert_eq!(mine.len(), 1, "{src}: {m:?}");
            assert_eq!(mine[0].0, line, "{src}: {m:?}");
            // Nothing else names the token: rule H leaves a name a crate macro is given alone.
            assert!(m.len() == 1 || !m[0].1.contains("is withheld from the listed type `nucleus_store::BTree`, and the path to it"), "{src}: {m:?}");
        }
        // The toolchain's macros, given the same tokens: free.
        assert!(
            msgs("pub fn k(root_page: u64) -> u64 { assert_eq!(root_page, 1); root_page }")
                .is_empty()
        );
        assert!(msgs("pub mod x { pub const root_page: u64 = 1; }\npub fn k() -> u64 { assert_eq!(x::root_page, 1); x::root_page }").is_empty());
        // A metavariable's own name is not a name given.
        assert!(msgs("macro_rules! ignore { ($x:ident) => { () } }\nmacro_rules! outer { ($root_page:ident) => { ignore!($root_page) } }\npub fn k() { outer!(y) }").is_empty());
    }

    #[test]
    fn a_withheld_name_after_a_macro_variable_in_a_rule_is_refused() {
        let inherent = core();
        let a = list(&["nucleus_store::BTree"]);
        let msgs = |src: &str| {
            check_with(src, &a, &inherent)
                .into_iter()
                .map(|v| (v.line, v.msg))
                .collect::<Vec<_>>()
        };
        let after_variable = "`CAP` is withheld from the listed type `nucleus_store::BTree`, and in this rule it follows a macro variable or a repetition directly";
        let unreadable = "`CAP` is withheld from the listed type `nucleus_store::BTree`, and the path to it is rooted in something the lint cannot read as a type";
        // The gate's N9, N10 and N10b: a piece a macro hands in joins the
        // listed type and the withheld name. The name is a literal of the
        // rule, written right after a macro variable, or after a `::` that
        // follows one. Each is refused in the rule, whatever it is called with.
        for (src, line, start) in [
            (
                "macro_rules! m { ($a:tt) => { nucleus_store::BTree $a CAP } }\npub fn k() -> usize { m!(::) }",
                1,
                after_variable,
            ),
            (
                "pub type Id<A> = A;\nmacro_rules! m { ($a:tt) => { <Id<nucleus_store::BTree> $a :: CAP } }\npub fn k() -> usize { m!(>) }",
                2,
                unreadable,
            ),
            (
                "macro_rules! m { ($a:tt) => { <nucleus_store::BTree $a :: CAP } }\npub fn k() -> usize { m!(>) }",
                1,
                unreadable,
            ),
            // The head a macro variable, or a repetition.
            (
                "macro_rules! c { ($t:path) => { $t::CAP } }\npub fn k() -> usize { c!(x) }",
                1,
                unreadable,
            ),
            (
                "macro_rules! m { ($($a:tt)*) => { $($a)* :: CAP } }\npub fn k() -> usize { m!(x) }",
                1,
                unreadable,
            ),
            (
                "macro_rules! m { ($a:tt) => { nucleus_store::BTree $($a)* CAP } }\npub fn k() -> usize { m!(::) }",
                1,
                after_variable,
            ),
        ] {
            let m = msgs(src);
            assert!(
                m.len() == 1 && m[0].0 == line && m[0].1.starts_with(start),
                "{src}: {m:?}"
            );
        }
        // The gate's MYB: an item's name a macro passes, after a segment the
        // lint cannot see through, in a rule.
        let m = msgs(
            "pub trait Same { type Me; }\nimpl<A> Same for A { type Me = A; }\nmacro_rules! c { ($f:ident) => { <nucleus_store::BTree as Same>::Me::$f } }\npub fn k() -> usize { c!(CAP) }",
        );
        assert!(
            m.iter()
                .any(|(_, m)| m.starts_with("`Me::$…` steps through")),
            "{m:?}"
        );
        // Free: a listed item in a rule, and a metavariable's own name.
        let both = list(&["nucleus_store::BTree", "nucleus_store::BTree::new"]);
        assert!(check_with("use nucleus_store::BTree;\nmacro_rules! c { () => { BTree::new() } }\npub fn k() -> u64 { c!() }", &both, &inherent).is_empty());
        assert!(
            msgs("macro_rules! c { ($m:ident) => { $m } }\npub fn k() -> usize { c!(x) }")
                .is_empty()
        );
    }

    #[test]
    fn a_crate_that_binds_a_name_by_macro_proves_no_name() {
        let inherent = core();
        let a = list(&["nucleus_store::BTree"]);
        let mk = "macro_rules! mk { ($n:ident) => { pub type $n<A> = A; } }\n";
        let same = |used: &str| {
            format!(
                "pub trait Same {{ type Me; }}\nimpl<A> Same for A {{ type Me = A; }}\nfn g<T: Same<Me = nucleus_store::BTree>>() -> usize {{\n    {used}\n}}\npub fn k() -> usize {{\n    g::<nucleus_store::BTree>()\n}}"
            )
        };
        // Found by this rule's own audit, each compiling and clean before: a
        // name bound by macro is no proven head, whatever else vouches for
        // that name by name (a declaration that never expands, a same-named
        // type in another module, a prelude name), and the listed type is
        // then written nowhere in the path.
        for src in [
            format!(
                "macro_rules! dead {{ () => {{ pub struct Id; }} }}\n{mk}mk!(Id);\n{}",
                same("Id::<T::Me>::CAP")
            ),
            format!(
                "pub mod s {{ pub struct Id; }}\n{mk}mk!(Id);\n{}",
                same("Id::<T::Me>::CAP")
            ),
            format!("{mk}mk!(Vec);\n{}", same("Vec::<T::Me>::CAP")),
            format!(
                "pub type self_id<A> = A;\npub mod s {{ pub struct Id; }}\nmacro_rules! mk {{ ($n:ident) => {{ pub use crate::self_id as $n; }} }}\nmk!(Id);\n{}",
                same("Id::<T::Me>::CAP")
            ),
        ] {
            let m = check_with(&src, &a, &inherent);
            assert!(
                m.len() == 1 && m[0].msg.starts_with("`CAP` follows `>::`"),
                "{src}: {m:?}"
            );
        }
        // `Self` in an impl for such an alias may be the listed type.
        let m = check_with(
            &format!(
                "pub mod s {{ pub struct Id; }}\n{mk}mk!(Id);\npub trait Ext {{ fn c() -> usize; }}\nimpl Ext for Id<nucleus_store::BTree> {{\n    fn c() -> usize {{\n        Self::CAP\n    }}\n}}"
            ),
            &a,
            &inherent,
        );
        assert!(
            m.len() == 1
                && m[0].msg.starts_with("`Self::CAP`: `Self` is the self type of an impl whose head the lint cannot vouch for"),
            "{m:?}"
        );
        // The cost, in such a crate only: its own type's withheld name is
        // refused too, and the message says why. A name not withheld is free,
        // and a listed item is.
        let own = format!(
            "{mk}mk!(Z);\npub struct Own;\nimpl Own {{\n    pub const CAP: usize = 1;\n    pub fn len(&self) -> usize {{ 0 }}\n}}\npub fn k() -> usize {{\n    let o = Own;\n    o.len() + Own::CAP\n}}"
        );
        let m = check_with(&own, &a, &inherent);
        assert!(
            m.len() == 1
                && m[0]
                    .msg
                    .contains("binds a name to a type through a macro variable"),
            "{m:?}"
        );
        let both = list(&["nucleus_store::BTree", "nucleus_store::BTree::CAP"]);
        assert!(check_with(&own, &both, &inherent).is_empty());
        // An alias under a crate root's own name (`std` here; a dependency's
        // is the same to rustc), as an impl's self type: not resolved (in a
        // path it is rule I's: a turbofish).
        let m = check_with(
            "pub type std<A> = A;\npub trait Ext { fn c() -> usize; }\nimpl Ext for std<nucleus_store::BTree> {\n    fn c() -> usize {\n        Self::CAP\n    }\n}",
            &a,
            &inherent,
        );
        assert!(
            m.len() == 1
                && m[0].msg.starts_with("`Self::CAP`: `Self` is the self type of an impl whose head the lint cannot vouch for"),
            "{m:?}"
        );
        // A macro that binds no name by a variable leaves every head proven.
        assert!(
            check_with(
                "macro_rules! q { () => { pub struct Q2; } }\nq!();\nimpl Q2 { pub const CAP: usize = 1; }\npub fn k() -> usize { Q2::CAP }",
                &a,
                &inherent
            )
            .is_empty()
        );
        // The core crates: a name they bind by macro proves no segment of
        // theirs either. `impl Ext for Alias<BTree>` in standard-tier code,
        // with `Alias` an alias a core crate makes by macro and a struct of
        // the same name elsewhere in that crate, is for the listed type: its
        // `Self::CAP` was free while the struct vouched for the name. An
        // alias written by name is never vouched, rule or no rule.
        let core = |rules: &str, by_macro: bool| {
            let mk = "macro_rules! mk { ($n:ident) => { pub type $n<A> = A; } }\n";
            format!(
                "{}pub struct BTree;\nimpl BTree {{ pub fn new() -> Self {{ BTree }} pub const CAP: usize = 1; }}\npub mod other {{ pub struct Alias; }}\npub mod sub {{ {}pub mod inner {{ use crate::mk; {rules} }} }}\n",
                if by_macro { mk } else { "" },
                if by_macro { "pub use crate::mk; " } else { "" }
            )
        };
        let self_maybe =
            "`Self::CAP`: `Self` is the self type of an impl whose head the lint cannot vouch for";
        let a2 = list(&["nucleus_store::BTree", "nucleus_store::sub"]);
        let std = "pub trait Ext { fn c() -> usize; }\nimpl Ext for nucleus_store::sub::inner::Alias<nucleus_store::BTree> {\n    fn c() -> usize {\n        Self::CAP\n    }\n}";
        let run = |core_src: &str, std_src: &str| {
            check_files_core(
                &[core_src],
                &[("crates/zz/src/lib.rs", std_src)],
                &a2,
                &inherent,
            )
        };
        // An alias written by name is never vouched, rule or no rule.
        for by_macro in [false, true] {
            let v = run(&core("pub type Alias<A> = A;", by_macro), std);
            assert_eq!(v[0].len(), 1, "{v:?}");
            assert!(v[0][0].msg.starts_with(self_maybe), "{v:?}");
        }
        // The same alias made by macro: a struct of that name elsewhere in
        // the core crate vouched for it before the rule.
        let v = run(&core("mk!(Alias);", true), std);
        assert_eq!(v[0].len(), 1, "{v:?}");
        assert!(v[0][0].msg.starts_with(self_maybe), "{v:?}");
        // A core crate's own type under a core root is resolved, as before.
        let real = "pub trait Ext { fn c() -> usize; }\nimpl Ext for nucleus_store::sub::inner::Real {\n    fn c() -> usize {\n        Self::CAP\n    }\n}";
        let v = run(&core("pub struct Real;", false), real);
        assert!(v[0].is_empty(), "{v:?}");
    }

    #[test]
    fn generic_parameter_names_are_never_proven() {
        let inherent = core();
        let a = list(&["nucleus_store::BTree"]);
        let b = list(&["nucleus_store::BTree", "nucleus_store::BTree::new"]);
        let msgs = |src: &str, a: &[String]| {
            check_with(src, a, &inherent)
                .into_iter()
                .map(|v| (v.line, v.msg))
                .collect::<Vec<_>>()
        };
        let not_vouched = |path: &str, seg: &str| {
            format!(
                "the path to it is `{path}`: its segment `{seg}` is not one the lint can vouch for"
            )
        };
        let set = |names: &[&str]| names.iter().map(|n| n.to_string()).collect::<HashSet<_>>();
        // The reader: every binder's parameter names, of a `fn`, an `impl`, a
        // `struct`, a `trait` and an associated type; none of a lifetime's (the
        // lexer keeps its quote as a token of its own) nor of a const's (the
        // keyword reader has it); and the flag when one is a macro variable.
        let (names, by_macro) = generic_params(&[lex(
            "pub fn h(f: for<'a> fn(&'a u8)) {}\npub struct S<'a, T: 'a, const N: usize>(&'a T);\nfn g<'a, 'b: 'a, X, Y: Into<Vec<u8>>, Z = u8, $m: Trait>(x: &'a X) -> &'b Y { x }\npub trait Tr { type G<A, B>; }\nimpl<C: Copy> Tr for S<C> where C: Clone { type G<A, B> = (A, B); }\n",
        )]);
        assert_eq!(
            names,
            set(&["T", "X", "Y", "Z", "A", "B", "C"]),
            "{names:?}"
        );
        assert!(by_macro);
        let (names, by_macro) = generic_params(&[lex(
            "fn f<T: Trait<A, B>, U>() -> Vec<T> { if 1 < 2 { let _ = 3 > 2; } Vec::new() }",
        )]);
        assert_eq!(names, set(&["T", "U"]), "{names:?}");
        assert!(!by_macro);
        // The fifth gate's forms (H1, H5, H2, H4b, H3b): an attribute on a
        // parameter, an item whose name is a macro variable (its list is then
        // written in a rule, and the flag is set), and a `>` inside a bracket
        // of a const parameter's default, which must not close the list.
        let (names, by_macro) = generic_params(&[lex(
            "#![allow(non_camel_case_types)]\nfn g<#[cfg(all())] std: IntoIterator<Item = u8>, 'a, #[cfg(any())] T>(x: &'a T) {}\n",
        )]);
        assert_eq!(names, set(&["std", "T"]), "{names:?}");
        assert!(!by_macro);
        let (names, by_macro) = generic_params(&[lex(
            "macro_rules! mk { ($n:ident) => { fn $n<std: u8>(x: u8) -> u8 { 0 } } }\nmacro_rules! mk2 { ($n:ident) => { pub trait $n<Vec: u8> {} } }\nmacro_rules! mk3 { ($n:ident) => { pub struct $n<Item>(pub Item); } }\n",
        )]);
        assert_eq!(names, set(&["std", "Vec", "Item"]), "{names:?}");
        assert!(by_macro, "a list written in a rule sets the flag");
        let (names, by_macro) = generic_params(&[lex(
            "pub trait Tr<const N: bool = { 1 > 2 }, Vec: IntoIterator<Item = u8> = Option<u8>, const M: usize = [1; (2 > 1) as usize], X> {}\nfn f<A: Tr<(u8, u8)>, B, C: Fn(u8) -> u8>(a: A, b: B, c: C) {}\nstruct S<T = (u8, u8), U>(T, U);\n",
        )]);
        assert_eq!(
            names,
            set(&["Vec", "X", "A", "B", "C", "T", "U"]),
            "{names:?}"
        );
        assert!(!by_macro);
        let t = lex("fn f<const N: bool = { 1 > 2 }, T>() {}");
        let lt = (0..t.len()).find(|&i| t[i].tok == Tok::Punct('<')).unwrap();
        assert_eq!(
            t[close_of_list(&t, lt)].tok,
            Tok::Punct('>'),
            "the list's own `>`"
        );
        let t = lex("fn f<T: Tr<(u8, u8)>>()");
        let lt = (0..t.len()).find(|&i| t[i].tok == Tok::Punct('<')).unwrap();
        assert_eq!(
            t[close_of_list(&t, lt) + 1].tok,
            Tok::Punct('('),
            "a comma inside brackets is no entry boundary, and the list ends at its own `>`"
        );
        // The fourth gate's routes: a generic parameter binds its name in the
        // type namespace, and inherits the proof of the name it shadows, be it
        // a crate root, a foreign name, the prelude or a declared type.
        for (src, path, seg, list) in [
            (
                "#![allow(non_camel_case_types)]\nfn g<std: IntoIterator<Item = nucleus_store::BTree>>() -> usize {\n    std::Item::CAP\n}\npub fn k() -> usize {\n    g::<Option<nucleus_store::BTree>>()\n}",
                "std::Item::CAP",
                "std",
                &a,
            ),
            (
                "#![allow(non_camel_case_types)]\nuse std::thread;\npub fn t() -> thread::Builder {\n    thread::Builder::new()\n}\nfn g<thread: IntoIterator<Item = nucleus_store::BTree>>() -> usize {\n    thread::Item::CAP\n}\npub fn k() -> usize {\n    g::<Option<nucleus_store::BTree>>()\n}",
                "thread::Item::CAP",
                "thread",
                &b,
            ),
            (
                "#![allow(non_camel_case_types)]\nfn g<core: IntoIterator<Item = nucleus_store::BTree>>() -> core::Item {\n    core::Item::open(3)\n}\npub fn k() -> nucleus_store::BTree {\n    g::<Option<nucleus_store::BTree>>()\n}",
                "core::Item::open",
                "core",
                &a,
            ),
            (
                "pub struct Item;\nfn g<Vec: IntoIterator<Item = nucleus_store::BTree>>() -> usize {\n    Vec::Item::CAP\n}\npub fn k() -> usize {\n    g::<Option<nucleus_store::BTree>>()\n}",
                "Vec::Item::CAP",
                "Vec",
                &a,
            ),
            (
                "pub struct Item;\npub struct Holder;\nfn g<Holder: IntoIterator<Item = nucleus_store::BTree>>() -> nucleus_store::BTree {\n    Holder::Item::open(2)\n}\npub fn k() -> nucleus_store::BTree {\n    g::<Option<nucleus_store::BTree>>()\n}",
                "Holder::Item::open",
                "Holder",
                &a,
            ),
            (
                "#![allow(non_camel_case_types)]\npub struct W<alloc>(pub alloc);\nimpl<alloc: IntoIterator<Item = nucleus_store::BTree>> W<alloc> {\n    pub fn c(&self) -> usize {\n        alloc::Item::CAP\n    }\n}\npub fn k() -> usize {\n    W(Some(nucleus_store::BTree::new())).c()\n}",
                "alloc::Item::CAP",
                "alloc",
                &b,
            ),
            (
                "pub trait Tr<Vec: IntoIterator<Item = nucleus_store::BTree>> {\n    fn c() -> usize {\n        Vec::Item::CAP\n    }\n}\nimpl<X: IntoIterator<Item = nucleus_store::BTree>> Tr<X> for X {}\npub fn k() -> usize {\n    <Option<nucleus_store::BTree> as Tr<Option<nucleus_store::BTree>>>::c()\n}",
                "Vec::Item::CAP",
                "Vec",
                &a,
            ),
        ] {
            let m = msgs(src, list);
            assert_eq!(m.len(), 1, "{src}: {m:?}");
            assert!(m[0].1.contains(&not_vouched(path, seg)), "{src}: {m:?}");
        }
        // The fifth gate's routes through those forms, each compiling and
        // clean before the fix.
        for (src, path, seg, list) in [
            (
                "#![allow(non_camel_case_types)]\nfn g<#[cfg(all())] std: IntoIterator<Item = nucleus_store::BTree>>() -> usize { std::Item::CAP }\npub fn k() -> usize { g::<Option<nucleus_store::BTree>>() }",
                "std::Item::CAP",
                "std",
                &a,
            ),
            (
                "#![allow(non_camel_case_types)]\npub struct W<T>(pub T);\nimpl<#[cfg(all())] alloc: IntoIterator<Item = nucleus_store::BTree>> W<alloc> { pub fn c(&self) -> usize { alloc::Item::CAP } }\npub fn k() -> usize { W(Some(nucleus_store::BTree::new())).c() }",
                "alloc::Item::CAP",
                "alloc",
                &b,
            ),
            (
                "pub struct Item;\n#![allow(non_camel_case_types)]\nmacro_rules! mk { ($n:ident) => { pub trait $n<Vec: IntoIterator<Item = nucleus_store::BTree>> { fn c() -> usize { Vec::Item::CAP } } } }\nmk!(Tr);\nimpl<X: IntoIterator<Item = nucleus_store::BTree>> Tr<X> for X {}\npub fn k() -> usize { <Option<nucleus_store::BTree> as Tr<Option<nucleus_store::BTree>>>::c() }",
                "Vec::Item::CAP",
                "Vec",
                &a,
            ),
            (
                "#![allow(non_camel_case_types)]\npub struct Item;\npub trait Tr<const N: bool = { 1 > 2 }, Vec: IntoIterator<Item = nucleus_store::BTree> = Option<nucleus_store::BTree>> { fn c() -> usize { Vec::Item::CAP } }\nimpl Tr for u8 {}\npub fn k() -> usize { <u8 as Tr>::c() }",
                "Vec::Item::CAP",
                "Vec",
                &a,
            ),
        ] {
            let m = msgs(src, list);
            assert_eq!(m.len(), 1, "{src}: {m:?}");
            assert!(m[0].1.contains(&not_vouched(path, seg)), "{src}: {m:?}");
        }
        // A function made by macro with its parameter (H2): refused with the
        // flag's message, since the list is written in a rule.
        let m = msgs(
            "#![allow(non_camel_case_types)]\nmacro_rules! mk { ($n:ident) => { fn $n<std: IntoIterator<Item = nucleus_store::BTree>>() -> usize { std::Item::CAP } } }\nmk!(g);\npub fn k() -> usize { g::<Option<nucleus_store::BTree>>() }",
            &a,
        );
        assert_eq!(m.len(), 1, "{m:?}");
        assert!(
            m[0].1
                .contains("binds a name to a type through a macro variable"),
            "{m:?}"
        );
        // The binders the routes do not reach: a type that shares a parameter's
        // name is not proven anywhere in the crate.
        for binder in [
            "pub struct S<Item>(pub Item);\n",
            "pub enum E<Item> {\n    V(Item),\n}\n",
            "pub union U<Item: Copy> {\n    v: Item,\n}\n",
            "pub type A<Item> = Vec<Item>;\n",
            "pub trait Tr {\n    type G<Item>;\n}\n",
        ] {
            let src = format!(
                "{binder}pub struct Item;\nimpl Item {{\n    pub const CAP: usize = 1;\n}}\npub fn k() -> usize {{\n    Item::CAP\n}}"
            );
            let m = msgs(&src, &a);
            assert!(
                m.len() == 1 && m[0].1.contains(&not_vouched("Item::CAP", "Item")),
                "{src}: {m:?}"
            );
        }
        // A parameter written as a macro variable: the crate proves none of its
        // names, since the lint cannot know which names become parameters.
        let m = msgs(
            "pub struct Item;\nmacro_rules! a {\n    ($p:ident) => {\n        fn f<$p: IntoIterator<Item = nucleus_store::BTree>>() -> usize {\n            Vec::Item::CAP\n        }\n    };\n}\na!(Vec);\npub fn k() -> usize {\n    f::<Option<nucleus_store::BTree>>()\n}",
            &a,
        );
        assert_eq!(m.len(), 1, "{m:?}");
        assert!(
            m[0].1
                .contains("binds a name to a type through a macro variable"),
            "{m:?}"
        );
        // A `'static` lifetime is no `static` item: the misread name is the
        // one right after the lifetime, as the real v2 crate writes it
        // (`&'static std::thread::LocalKey<…>`, `&'static parking_lot::RwLock<…>`),
        // and with `std` and `parking_lot` bound names, 1,340 paths on the
        // gate's cost file were refused. The reader binds nothing there, and
        // a static and a const are still read.
        let (_, _, others) = declared(&[lex(
            "pub fn k(x: &'static std::thread::LocalKey<u8>, y: &'static parking_lot::RwLock<u8>) {}",
        )]);
        assert!(others.is_empty(), "{others:?}");
        let (_, _, others) = declared(&[lex(
            "pub static S: u8 = 1;\npub const C: u8 = 2;\npub static mut M: u8 = 3;\ntype T = u8;",
        )]);
        assert_eq!(
            others,
            ["S", "C", "M", "T"]
                .map(String::from)
                .into_iter()
                .collect::<HashSet<_>>(),
            "{others:?}"
        );
        let m = msgs(
            "pub fn s(x: &'static std::sync::Once) -> &'static str {\n    \"\"\n}\npub fn k() -> std::sync::Once {\n    std::sync::Once::new()\n}",
            &a,
        );
        assert!(m.is_empty(), "{m:?}");
        let tokens: Vec<Vec<Token>> = [lex(
            "pub fn s(x: &'static parking_lot::RwLock<u8>) -> &'static str { \"\" }\npub fn k() -> parking_lot::RwLock<u8> {\n    parking_lot::RwLock::new(1)\n}",
        )]
        .into_iter()
        .collect();
        let v = check_all(
            &tokens,
            None,
            &a,
            &inherent,
            &[],
            &Crates {
                siblings: vec![],
                externals: vec!["parking_lot".to_string()],
            },
        );
        assert!(v[0].is_empty(), "{v:?}");
        // Free: a declared type's item, with no parameter of that name anywhere.
        assert!(
            msgs(
                "pub struct Item;\nimpl Item {\n    pub const CAP: usize = 1;\n}\npub fn k() -> usize {\n    Item::CAP\n}",
                &a
            )
            .is_empty()
        );
    }

    #[test]
    fn rule_m_exempts_only_a_rule_s_metavariable_and_a_nested_call() {
        let inherent = core();
        let both = list(&["nucleus_store::BTree", "nucleus_store::BTree::new"]);
        let msgs = |src: &str| {
            check_with(src, &both, &inherent)
                .into_iter()
                .map(|v| (v.line, v.msg))
                .collect::<Vec<_>>()
        };
        let given = |m: &str, w: &str| {
            format!(
                "macro `{m}!` is given `{w}`, a name withheld from the listed type `nucleus_store::BTree`"
            )
        };
        // The fourth gate's M3 and M4: a `!` that a rule matches is a token
        // given (`$m:ident !`, called `call!(t, root_page!)`), and so is a `$`
        // in an invocation at the crate's level (`$d:tt $m:ident`, called
        // `call!(t, $ root_page)`): a metavariable exists only inside a rule.
        for (src, call, name, w) in [
            (
                "macro_rules! call {\n    ($x:expr, $m:ident !) => {\n        $x.$m()\n    };\n}\npub fn k() -> u64 {\n    let t = nucleus_store::BTree::new();\n    call!(t, root_page!)\n}",
                "call!(t, root_page!)",
                "call",
                "root_page",
            ),
            (
                "macro_rules! call {\n    ($x:expr, $d:tt $m:ident) => {\n        $x.$m()\n    };\n}\npub fn k() -> u64 {\n    let t = nucleus_store::BTree::new();\n    call!(t, $ root_page)\n}",
                "call!(t, $ root_page)",
                "call",
                "root_page",
            ),
            // A name a rule matches before a listed root's own `!` (the gate's M5).
            (
                "macro_rules! cap {\n    ($m:ident !) => {\n        nucleus_store::BTree::$m\n    };\n}\npub fn k() -> usize {\n    cap!(CAP!)\n}",
                "cap!(CAP!)",
                "cap",
                "CAP",
            ),
        ] {
            let line = src[..src.find(call).unwrap()].matches('\n').count() + 1;
            let m = msgs(src);
            assert!(
                m.iter()
                    .any(|(l, x)| *l == line && x.starts_with(&given(name, w))),
                "{src}: {m:?}"
            );
        }
        // The fifth gate's M7 and M8. A crate macro's matcher sees its
        // argument tokens as they are: a rule may match a nested call's `!`
        // itself, and a `$name` no matcher binds is transcribed as two tokens.
        for (src, call, name, w) in [
            (
                "macro_rules! call { ($x:expr, $m:ident !()) => { $x.$m() } }\npub fn k() -> u64 {\n    let t = nucleus_store::BTree::new();\n    call!(t, root_page!())\n}",
                "call!(t, root_page!())",
                "call",
                "root_page",
            ),
            (
                "macro_rules! call { ($x:expr, $d:tt $m:ident) => { $x.$m() } }\nmacro_rules! outer { ($e:expr) => { call!($e, $root_page) } }\npub fn k() -> u64 {\n    let t = nucleus_store::BTree::new();\n    outer!(t)\n}",
                "call!($e, $root_page)",
                "call",
                "root_page",
            ),
            // The sixth gate's P5: the same route in the second rule of a
            // macro whose first rule is a padding of literal identifiers.
            (
                "macro_rules! call { ($x:expr, $d:tt $m:ident) => { $x.$m() } }\nmacro_rules! outer { (a b c d e) => { () }; ($e:expr) => { call!($e, $root_page) } }\npub fn k() -> u64 {\n    let t = nucleus_store::BTree::new();\n    outer!(t)\n}",
                "call!($e, $root_page)",
                "call",
                "root_page",
            ),
        ] {
            let line = src[..src.find(call).unwrap()].matches('\n').count() + 1;
            let m = msgs(src);
            assert!(
                m.iter()
                    .any(|(l, x)| *l == line && x.starts_with(&given(name, w))),
                "{src}: {m:?}"
            );
        }
        let (names, _) = generic_params(&[lex("fn f() {}")]);
        assert!(names.is_empty());
        // Which names a rule's matcher binds: `$root_page` is a metavariable
        // in the first rule and two tokens in the second.
        let t = lex(
            "macro_rules! outer { ($root_page:ident, $e:expr) => { call!($e, $root_page) } }\nmacro_rules! outer2 { ($e:expr) => { call!($e, $root_page) } }",
        );
        let bindings = rule_bindings(&t);
        assert_eq!(bindings.len(), 2, "{bindings:?}");
        let bound = |name: &str, which: usize| bindings[which].2.contains(name);
        assert!(
            bound("root_page", 0) && bound("e", 0) && !bound("call", 0),
            "{bindings:?}"
        );
        assert!(bound("e", 1) && !bound("root_page", 1), "{bindings:?}");
        // The sixth gate's finding: each rule's set is its own matcher's. One
        // macro of four rules, an empty one first, then a padding rule of
        // literal identifiers, a binding in a later rule, and a repetition.
        let t = lex(
            "macro_rules! m { () => { 0 }; (a b c d e) => { () }; ($root_page:ident) => { ignore!($root_page) }; ($($d:tt)+ $x:expr, $m:ident) => { call!($x, $m) } }",
        );
        let bindings = rule_bindings(&t);
        let sets: Vec<Vec<String>> = bindings
            .iter()
            .map(|(_, _, b)| {
                let mut v: Vec<String> = b.iter().cloned().collect();
                v.sort();
                v
            })
            .collect();
        assert_eq!(
            sets,
            vec![
                vec![],
                vec![],
                vec!["root_page".to_string()],
                vec!["d".to_string(), "m".to_string(), "x".to_string()],
            ],
            "{bindings:?}"
        );
        // The macro the sixth gate's P4 ends a file with: read whole, and no
        // index past the tokens.
        let t = lex(
            "pub fn k() {}\nmacro_rules! z { (aaaaa bbbbb ccccc ddddd eeeee fffff ggggg hhhhh) => { ignore!(a) }; ($q:ident) => { ignore!($q) } }",
        );
        let bindings = rule_bindings(&t);
        assert_eq!(bindings.len(), 2, "{bindings:?}");
        assert!(
            bindings[0].2.is_empty() && bindings[1].2.contains("q"),
            "{bindings:?}"
        );
        // Still not names given: a metavariable's own name where the rule's
        // matcher binds it (also through a repetition, and in a nested rule),
        // and a crate macro that carries a withheld item's name, called
        // outside any crate macro's invocation.
        for src in [
            "macro_rules! ignore { ($x:ident) => { () } }\nmacro_rules! outer { ($root_page:ident) => { ignore!($root_page) } }\npub fn k() { outer!(y) }",
            "macro_rules! ignore { ($x:ident) => { () } }\nmacro_rules! outer { () => { () }; ($root_page:ident) => { ignore!($root_page) } }\npub fn k() { outer!(y) }",
            "macro_rules! ignore { ($($x:ident),*) => { () } }\nmacro_rules! outer { ($($root_page:ident),*) => { ignore!($($root_page),*) } }\npub fn k() { outer!(y) }",
            "macro_rules! outer { ($d:tt) => { macro_rules! inner { ($d m:ident) => { ignore!($d m) } } } }\nmacro_rules! ignore { ($x:ident) => { () } }\npub fn k() { outer!() }",
            "macro_rules! open { () => { 1 } }\npub fn k() -> u64 {\n    let _t = nucleus_store::BTree::new();\n    open!()\n}",
        ] {
            assert!(msgs(src).is_empty(), "{src}: {:?}", msgs(src));
        }
    }
}
