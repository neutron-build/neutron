//! The parse step: the pinned `sqlparser` under the doc's limits (card C-2a, D-3).
//!
//! Invariant owned: **B6** — [`parse`] never hands the binder a statement
//! past the limits of `docs/C-2-binder.md` §1.3, and every walk it makes of
//! the tokens follows a chain by iteration. The step is one function over
//! the pin (0.64.0): tokenize; compute each statement's operator depth and
//! refuse one over 10,000 before the parser runs; parse under §1.3's
//! dialect with the parser's nesting limit of 50; and, when the parser
//! rejects the query string, look for §4's staged forms in the tokens.
//!
//! Why the limits (§1.3): the pin builds a chain of operators as deep as it
//! is long without counting it toward its nesting limit, and dropping that
//! tree recurses once per level, so a long enough chain ends the process.
//! Why the dialect: without it the pin re-reads a reserved word as an
//! identifier when the construct it begins fails, the nesting limit
//! included, which hides the refusal or misparses.

use std::any::TypeId;

use sqlparser::ast::{Expr, UnaryOperator};
use sqlparser::dialect::{BindPlaceholderStyle, Dialect, PostgreSqlDialect, Precedence};
use sqlparser::keywords::Keyword;
use sqlparser::parser::{Parser, ParserError};
use sqlparser::tokenizer::{Token, TokenWithSpan, Tokenizer};

use crate::bind::BindInput;
use crate::error::BindError;
use crate::statement::BoundStatement;
use crate::surface::near;

/// The greatest operator depth a statement may have (§1.3).
pub const MAX_OPERATOR_DEPTH: usize = 10_000;

/// The stack a caller gives [`parse`], [`Parsed::bind`] and the drop of what
/// they return (§1.3; card C-2r, D-7): no query string overflows it.
pub const MIN_STACK: usize = if cfg!(debug_assertions) { 16 } else { 3 } * 1024 * 1024;

/// The parser's nesting limit: the crate's default, 50 (§1.3, card C-2a T-3).
pub const PARSE_RECURSION_LIMIT: usize = 50;

/// A parsed query string: its statements, each within §1.3's limits. Only
/// [`parse`] builds one, so nothing the binder reads has skipped the limits.
#[derive(Debug)]
pub struct Parsed {
    statements: Vec<sqlparser::ast::Statement>,
}

impl Parsed {
    /// How many statements the query string held. The empty query parses to none.
    pub fn len(&self) -> usize {
        self.statements.len()
    }

    /// Whether the query string held no statement.
    pub fn is_empty(&self) -> bool {
        self.statements.is_empty()
    }

    /// The statements' parse trees, as the pin built them. They have passed
    /// §1.3's limits; they are the pin's own trees and drop by the pin's own
    /// recursion (§1.3 "The stack").
    pub fn statements(&self) -> &[sqlparser::ast::Statement] {
        &self.statements
    }

    /// Bind the statement at `index` (docs/C-2-binder.md §1.1). This is the
    /// only way into the binder, so every statement it reads is within the limits.
    pub fn bind(&self, index: usize, input: &BindInput<'_>) -> Result<BoundStatement, BindError> {
        let statement = self
            .statements
            .get(index)
            .ok_or(BindError::NoStatement(index))?;
        crate::bind::bind(statement, input)
    }
}

/// The 77 words PG17 reserves (`pg_get_keywords()` with catcode R, observed)
/// that are keywords of the pin. `ANALYSE` is the 78th and is not one.
const PG17_RESERVED: &[Keyword] = &[
    Keyword::ALL,
    Keyword::ANALYZE,
    Keyword::AND,
    Keyword::ANY,
    Keyword::ARRAY,
    Keyword::AS,
    Keyword::ASC,
    Keyword::ASYMMETRIC,
    Keyword::BOTH,
    Keyword::CASE,
    Keyword::CAST,
    Keyword::CHECK,
    Keyword::COLLATE,
    Keyword::COLUMN,
    Keyword::CONSTRAINT,
    Keyword::CREATE,
    Keyword::CURRENT_CATALOG,
    Keyword::CURRENT_DATE,
    Keyword::CURRENT_ROLE,
    Keyword::CURRENT_TIME,
    Keyword::CURRENT_TIMESTAMP,
    Keyword::CURRENT_USER,
    Keyword::DEFAULT,
    Keyword::DEFERRABLE,
    Keyword::DESC,
    Keyword::DISTINCT,
    Keyword::DO,
    Keyword::ELSE,
    Keyword::END,
    Keyword::EXCEPT,
    Keyword::FALSE,
    Keyword::FETCH,
    Keyword::FOR,
    Keyword::FOREIGN,
    Keyword::FROM,
    Keyword::GRANT,
    Keyword::GROUP,
    Keyword::HAVING,
    Keyword::IN,
    Keyword::INITIALLY,
    Keyword::INTERSECT,
    Keyword::INTO,
    Keyword::LATERAL,
    Keyword::LEADING,
    Keyword::LIMIT,
    Keyword::LOCALTIME,
    Keyword::LOCALTIMESTAMP,
    Keyword::NOT,
    Keyword::NULL,
    Keyword::OFFSET,
    Keyword::ON,
    Keyword::ONLY,
    Keyword::OR,
    Keyword::ORDER,
    Keyword::PLACING,
    Keyword::PRIMARY,
    Keyword::REFERENCES,
    Keyword::RETURNING,
    Keyword::SELECT,
    Keyword::SESSION_USER,
    Keyword::SOME,
    Keyword::SYMMETRIC,
    Keyword::SYSTEM_USER,
    Keyword::TABLE,
    Keyword::THEN,
    Keyword::TO,
    Keyword::TRAILING,
    Keyword::TRUE,
    Keyword::UNION,
    Keyword::UNIQUE,
    Keyword::USER,
    Keyword::USING,
    Keyword::VARIADIC,
    Keyword::WHEN,
    Keyword::WHERE,
    Keyword::WINDOW,
    Keyword::WITH,
];

/// How tightly a prefix `-` or `+` binds, for `Parser::parse_subexpr` (card
/// C-2q, D-1): tighter than `^` and than AT and COLLATE, which are 100, 110 and
/// 120 to the pin's PostgreSQL dialect, and looser than a subscript (130) and
/// `::` (140), as `UMINUS` stands in PG17's gram.y. `Precedence` has no name for
/// it. The pin reads COLLATE after an operand whatever the number is, so
/// `-a COLLATE c` nests wrongly: the card that adds COLLATE returns here.
const SIGN: u8 = 120;

/// §1.3's dialect: the PostgreSQL dialect with the words PG17 reserves
/// reserved for identifiers, and with operators grouped by the levels of
/// PG17's gram.y (card C-2q, D-1). It delegates every method the PostgreSQL
/// dialect overrides and reports that dialect's type, so the parser's
/// PostgreSQL paths apply; it changes how a failed construct recovers, how
/// tightly the prefix operators, the match operators, `<=>` and `OPERATOR()`
/// bind, and where BETWEEN's low bound ends. What the grammar does not let
/// associate the parser still groups: the surface pass refuses it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PgDialect {
    /// The PostgreSQL dialect every other method goes to.
    inner: PostgreSqlDialect,
}

impl Default for PgDialect {
    fn default() -> Self {
        PgDialect {
            inner: PostgreSqlDialect {},
        }
    }
}

impl Dialect for PgDialect {
    fn dialect(&self) -> TypeId {
        // The parser's `dialect_of!` reads this: it must be the PostgreSQL dialect's.
        self.inner.dialect()
    }

    fn is_reserved_for_identifier(&self, kw: Keyword) -> bool {
        self.inner.is_reserved_for_identifier(kw) || PG17_RESERVED.contains(&kw)
    }

    fn supports_cte_materialization(&self) -> bool {
        self.inner.supports_cte_materialization()
    }
    fn identifier_quote_style(&self, _identifier: &str) -> Option<char> {
        self.inner.identifier_quote_style(_identifier)
    }
    fn ordered_bind_placeholder_style(&self) -> Option<BindPlaceholderStyle> {
        self.inner.ordered_bind_placeholder_style()
    }
    fn is_delimited_identifier_start(&self, ch: char) -> bool {
        self.inner.is_delimited_identifier_start(ch)
    }
    fn is_identifier_start(&self, ch: char) -> bool {
        self.inner.is_identifier_start(ch)
    }
    fn is_identifier_part(&self, ch: char) -> bool {
        self.inner.is_identifier_part(ch)
    }
    fn supports_unicode_string_literal(&self) -> bool {
        self.inner.supports_unicode_string_literal()
    }
    fn is_table_alias(&self, kw: &Keyword, _parser: &mut Parser) -> bool {
        self.inner.is_table_alias(kw, _parser)
    }
    fn supports_string_literal_column_alias(&self, _explicit: bool) -> bool {
        self.inner.supports_string_literal_column_alias(_explicit)
    }
    fn supports_string_literal_table_alias(&self, _explicit: bool) -> bool {
        self.inner.supports_string_literal_table_alias(_explicit)
    }
    fn is_custom_operator_part(&self, _ch: char) -> bool {
        self.inner.is_custom_operator_part(_ch)
    }
    /// The level of the operator ahead. PG17 has one level for every operator with
    /// none of its own, between LIKE's and `+`'s; the pin puts the match operators
    /// and `<=>` with the comparisons, and `OPERATOR()` with LIKE.
    fn get_next_precedence(&self, parser: &Parser) -> Option<Result<u8, ParserError>> {
        match &parser.peek_token_ref().token {
            Token::Tilde
            | Token::TildeAsterisk
            | Token::ExclamationMarkTilde
            | Token::ExclamationMarkTildeAsterisk
            | Token::DoubleTilde
            | Token::DoubleTildeAsterisk
            | Token::ExclamationMarkDoubleTilde
            | Token::ExclamationMarkDoubleTildeAsterisk
            | Token::Spaceship => {}
            token if is_word(Some(token), Keyword::OPERATOR) => {}
            _ => return self.inner.get_next_precedence(parser),
        }
        // The pin parses what the parentheses of ANY, ALL and SOME hold with this same
        // number, so at the level's own `b ~~ ANY (r || s)` would stop at the `||`. One
        // above LIKE's stands to every other level as the level's own does: none lies
        // between them.
        let quantified = is_quantifier(&parser.peek_nth_token_ref(1).token);
        Some(Ok(if quantified {
            self.prec_value(Precedence::Like) + 1
        } else {
            self.prec_value(Precedence::PgOther)
        }))
    }
    /// A prefix operator with its operand, taken by PG17's levels: a sign binds
    /// tighter than `^`, NOT looser than every operator but AND and OR, and every
    /// other one is of the level of the operators with none of their own.
    fn parse_prefix(&self, parser: &mut Parser) -> Option<Result<Expr, ParserError>> {
        // The pin has a grammar of its own for these two names, `CEIL(x TO DAY)`; to PG17 they
        // are functions like any other.
        let called = parser.peek_nth_token_ref(1).token == Token::LParen;
        let word = Some(&parser.peek_token_ref().token);
        if called && (is_word(word, Keyword::CEIL) || is_word(word, Keyword::FLOOR)) {
            let name = parser.parse_identifier();
            return Some(name.and_then(|name| parser.parse_function(vec![name].into())));
        }
        let other = self.prec_value(Precedence::PgOther);
        let (op, level) = match &parser.peek_token_ref().token {
            Token::Minus => (UnaryOperator::Minus, SIGN),
            Token::Plus => (UnaryOperator::Plus, SIGN),
            Token::Tilde => (UnaryOperator::BitwiseNot, other),
            Token::AtSign => (UnaryOperator::PGAbs, other),
            Token::DoubleExclamationMark => (UnaryOperator::PGPrefixFactorial, other),
            Token::PGSquareRoot => (UnaryOperator::PGSquareRoot, other),
            Token::PGCubeRoot => (UnaryOperator::PGCubeRoot, other),
            Token::Sharp => (UnaryOperator::Hash, other),
            Token::AtDashAt => (UnaryOperator::AtDashAt, other),
            Token::AtAt => (UnaryOperator::DoubleAt, other),
            Token::QuestionMarkDash => (UnaryOperator::QuestionDash, other),
            Token::QuestionPipe => (UnaryOperator::QuestionPipe, other),
            token if is_word(Some(token), Keyword::NOT) => {
                (UnaryOperator::Not, self.prec_value(Precedence::UnaryNot))
            }
            _ => return None,
        };
        parser.advance_token();
        let before_exists = op == UnaryOperator::Not
            && is_word(Some(&parser.peek_token_ref().token), Keyword::EXISTS);
        let operand = if before_exists {
            parse_after_not(parser, level)
        } else {
            parser.parse_subexpr(level)
        };
        Some(operand.map(|operand| Expr::UnaryOp {
            op,
            expr: Box::new(operand),
        }))
    }
    /// BETWEEN's low bound is a `b_expr` of PG17's grammar: IS DISTINCT FROM, the
    /// comparisons and every tighter operator, up to its AND. What else the pin takes
    /// at these levels the surface pass refuses (card C-2q, D-4).
    fn between_low_bound_precedence(&self) -> u8 {
        self.prec_value(Precedence::Is) - 1
    }
    fn supports_filter_during_aggregation(&self) -> bool {
        self.inner.supports_filter_during_aggregation()
    }
    fn supports_group_by_expr(&self) -> bool {
        self.inner.supports_group_by_expr()
    }
    fn supports_drop_group(&self) -> bool {
        self.inner.supports_drop_group()
    }
    fn supports_alter_user_as_alter_role(&self) -> bool {
        self.inner.supports_alter_user_as_alter_role()
    }
    fn supports_create_group(&self) -> bool {
        self.inner.supports_create_group()
    }
    fn supports_create_role_if_not_exists(&self) -> bool {
        self.inner.supports_create_role_if_not_exists()
    }
    fn prec_value(&self, prec: Precedence) -> u8 {
        self.inner.prec_value(prec)
    }
    fn allow_extract_custom(&self) -> bool {
        self.inner.allow_extract_custom()
    }
    fn allow_extract_single_quotes(&self) -> bool {
        self.inner.allow_extract_single_quotes()
    }
    fn supports_create_index_with_clause(&self) -> bool {
        self.inner.supports_create_index_with_clause()
    }
    fn supports_sql_option_without_value(&self) -> bool {
        self.inner.supports_sql_option_without_value()
    }
    fn supports_explain_with_utility_options(&self) -> bool {
        self.inner.supports_explain_with_utility_options()
    }
    fn supports_listen_notify(&self) -> bool {
        self.inner.supports_listen_notify()
    }
    fn supports_exclude_constraint(&self) -> bool {
        self.inner.supports_exclude_constraint()
    }
    fn supports_factorial_operator(&self) -> bool {
        self.inner.supports_factorial_operator()
    }
    fn supports_bitwise_shift_operators(&self) -> bool {
        self.inner.supports_bitwise_shift_operators()
    }
    fn supports_tilde_like_match_operator(&self) -> bool {
        self.inner.supports_tilde_like_match_operator()
    }
    fn supports_comparison_in_between_low_bound(&self) -> bool {
        // The bound's own number takes them, in the levels' order.
        false
    }
    fn supports_comment_on(&self) -> bool {
        self.inner.supports_comment_on()
    }
    fn supports_load_extension(&self) -> bool {
        self.inner.supports_load_extension()
    }
    fn supports_named_fn_args_with_colon_operator(&self) -> bool {
        self.inner.supports_named_fn_args_with_colon_operator()
    }
    fn supports_named_fn_args_with_expr_name(&self) -> bool {
        self.inner.supports_named_fn_args_with_expr_name()
    }
    fn supports_named_fn_args_with_assignment_operator(&self) -> bool {
        self.inner.supports_named_fn_args_with_assignment_operator()
    }
    fn supports_empty_projections(&self) -> bool {
        self.inner.supports_empty_projections()
    }
    fn supports_nested_comments(&self) -> bool {
        self.inner.supports_nested_comments()
    }
    fn supports_copy_from_stdin_data(&self) -> bool {
        self.inner.supports_copy_from_stdin_data()
    }
    fn supports_string_escape_constant(&self) -> bool {
        self.inner.supports_string_escape_constant()
    }
    fn supports_numeric_literal_underscores(&self) -> bool {
        self.inner.supports_numeric_literal_underscores()
    }
    fn supports_non_decimal_integer_literals(&self) -> bool {
        self.inner.supports_non_decimal_integer_literals()
    }
    fn supports_array_typedef_with_brackets(&self) -> bool {
        self.inner.supports_array_typedef_with_brackets()
    }
    fn supports_geometric_types(&self) -> bool {
        self.inner.supports_geometric_types()
    }
    fn supports_order_by_using_operator(&self) -> bool {
        self.inner.supports_order_by_using_operator()
    }
    fn supports_set_names(&self) -> bool {
        self.inner.supports_set_names()
    }
    fn supports_alter_column_type_using(&self) -> bool {
        self.inner.supports_alter_column_type_using()
    }
    // Not the PostgreSQL dialect's answer: with `false` the pin nests joins by a
    // recursion it does not count. [`group_joins`] groups them (card C-2r, D-1).
    fn supports_left_associative_joins_without_parens(&self) -> bool {
        true
    }
    fn supports_notnull_operator(&self) -> bool {
        self.inner.supports_notnull_operator()
    }
    fn supports_interval_options(&self) -> bool {
        self.inner.supports_interval_options()
    }
    fn is_interval_qualifier(&self, kw: Keyword) -> bool {
        self.inner.is_interval_qualifier(kw)
    }
    fn supports_insert_table_alias(&self) -> bool {
        self.inner.supports_insert_table_alias()
    }
    fn supports_create_table_like_parenthesized(&self) -> bool {
        self.inner.supports_create_table_like_parenthesized()
    }
    fn supports_select_wildcard_with_alias(&self) -> bool {
        self.inner.supports_select_wildcard_with_alias()
    }
    fn supports_comma_separated_trim(&self) -> bool {
        self.inner.supports_comma_separated_trim()
    }
    fn supports_xml_expressions(&self) -> bool {
        self.inner.supports_xml_expressions()
    }
    fn is_custom_type_typed_string(&self, _first_keyword: Keyword, _qualified: bool) -> bool {
        self.inner
            .is_custom_type_typed_string(_first_keyword, _qualified)
    }
    fn supports_aliased_function_args(&self) -> bool {
        self.inner.supports_aliased_function_args()
    }
    fn supports_comment_optimizer_hint(&self) -> bool {
        self.inner.supports_comment_optimizer_hint()
    }
    fn supports_add_column_if_not_exists(&self) -> bool {
        self.inner.supports_add_column_if_not_exists()
    }
    fn supports_attach_partition_of(&self) -> bool {
        self.inner.supports_attach_partition_of()
    }
    fn supports_detach_partition_of(&self) -> bool {
        self.inner.supports_detach_partition_of()
    }
    fn supports_table_inheritance_markers(&self) -> bool {
        self.inner.supports_table_inheritance_markers()
    }
    fn supports_column_generic_options(&self) -> bool {
        self.inner.supports_column_generic_options()
    }
}

/// The operand of a NOT that stands before EXISTS: `Parser::parse_subexpr`
/// without the nesting level it counts, since the pin reads `NOT EXISTS` as one
/// construct and counts none for the NOT (card C-2q, D-1). `EXISTS (…)` takes no
/// subscript or field, so only the loop over the operators is left of it.
fn parse_after_not(parser: &mut Parser, level: u8) -> Result<Expr, ParserError> {
    let mut operand = parser.parse_prefix()?;
    loop {
        let next = parser.get_next_precedence()?;
        if next <= level || parser.peek_token_ref().token == Token::Period {
            return Ok(operand);
        }
        operand = parser.parse_infix(operand, next)?;
    }
}

/// Parse a query string (card C-2a, D-3; docs/C-2-binder.md §1.3, §4).
///
/// The errors, in the order they can happen: a tokenizer error is 42601
/// with its text; an operator depth over 10,000 is 54001 before the parser
/// runs, and so is a token inside more than 64 open brackets (card C-2r, D-2);
/// the parser's nesting refusal is 54001; any other parser error is
/// 0A000 when §4's staged forms are found in the tokens, else 42601 with
/// the parser's text; and a parser that stops before the end of the tokens
/// is 42601 at the token it stopped at. The parser is handed the tokens with
/// the words it would read and drop written as PG17's grammar takes them
/// ([`keep_words`]; card C-2o, D-3), and with the parentheses the grammar implies
/// around a join that is a join's input ([`group_joins`]; card C-2r, D-1). A query
/// string that parses is never searched for a staged form.
pub fn parse(sql: &str) -> Result<Parsed, BindError> {
    let postgres = PostgreSqlDialect {};
    let tokens = Tokenizer::new(&postgres, sql)
        .tokenize_with_location()
        .map_err(|e| BindError::Syntax(e.to_string()))?;
    if operator_depth(&tokens) > MAX_OPERATOR_DEPTH {
        return Err(BindError::OperatorDepth);
    }
    if most_open_brackets(&tokens) > MAX_OPEN_BRACKETS {
        return Err(BindError::NestingDepth);
    }
    if let Some(error) = refuse_identifier(&tokens) {
        return Err(error);
    }
    // §4's staged forms are looked for in the tokens as written.
    let for_detection = tokens;
    let tokens = group_joins(keep_words(&for_detection));
    let dialect = PgDialect::default();
    let mut parser = Parser::new(&dialect)
        .with_recursion_limit(PARSE_RECURSION_LIMIT)
        .with_tokens_with_locations(tokens);
    match parser.parse_statements() {
        // The pin takes an END after a complete statement for the end of a block, and
        // stops there: what follows it would be dropped (card C-2o, D-3).
        Ok(statements) => match parser.peek_token().token {
            Token::EOF => Ok(Parsed { statements }),
            token => Err(near(&token.to_string())),
        },
        Err(ParserError::RecursionLimitExceeded) => Err(BindError::NestingDepth),
        Err(ParserError::TokenizerError(text)) => Err(BindError::Syntax(text)),
        Err(ParserError::ParserError(text)) => Err(match detect_staged_form(&for_detection) {
            Some(form) => form.error(),
            None => BindError::Syntax(text),
        }),
    }
}

/// The refusal of the first quoted identifier the pin's tokens do not hold as PG17's lexer
/// reads it (card C-2x, D-3): `U&"…"`, which they hold as the name `U`, the operator `&` and
/// a name, 0A000; and the empty `""`, which is 42601.
fn refuse_identifier(tokens: &[TokenWithSpan]) -> Option<BindError> {
    let mut before: [Option<&Token>; 2] = [None, None];
    for TokenWithSpan { token, .. } in tokens {
        if let Token::Word(word) = token
            && word.quote_style.is_some()
        {
            if let [Some(Token::Word(prefix)), Some(Token::Ampersand)] = before
                && prefix.quote_style.is_none()
                && prefix.value.eq_ignore_ascii_case("U")
            {
                return Some(BindError::NotSupported {
                    form: "Unicode-escaped identifiers".to_owned(),
                    hint: None,
                });
            }
            if word.value.is_empty() {
                return Some(BindError::Syntax(
                    "zero-length delimited identifier at or near \"\"\"\"".to_owned(),
                ));
            }
        }
        before = [before[1], Some(token)];
    }
    None
}

// ---------------------------------------------------------------------------
// The words the pin reads and drops (card C-2o, D-3)
// ---------------------------------------------------------------------------

/// The words after which `ISNULL` is no postfix operator: an expression or a
/// name begins there. PG17 lets none of them but UPDATE be the bare name of a
/// column, so none ends an expression, and UPDATE is read here only where it
/// begins a statement. BY, SET, VALUES and BETWEEN can be one too, and are not
/// here: `SELECT by ISNULL` is a test in PG17, and `ORDER BY isnull` 42601.
const BEFORE_EXPRESSION: &[Keyword] = &[
    Keyword::SELECT,
    Keyword::DISTINCT,
    Keyword::ALL,
    Keyword::FROM,
    Keyword::JOIN,
    Keyword::WHERE,
    Keyword::HAVING,
    Keyword::ON,
    Keyword::WHEN,
    Keyword::THEN,
    Keyword::ELSE,
    Keyword::CASE,
    Keyword::AND,
    Keyword::OR,
    Keyword::NOT,
    Keyword::LIKE,
    Keyword::ILIKE,
    Keyword::IN,
    Keyword::RETURNING,
    Keyword::LIMIT,
    Keyword::OFFSET,
    Keyword::INTO,
    Keyword::UPDATE,
    Keyword::USING,
    Keyword::TABLE,
    Keyword::ONLY,
    Keyword::AS,
    Keyword::IS,
];

/// The words that can follow a whole `LIMIT ALL`.
const AFTER_LIMIT: &[Keyword] = &[
    Keyword::OFFSET,
    Keyword::FETCH,
    Keyword::FOR,
    Keyword::LIMIT,
    Keyword::ON,
    Keyword::RETURNING,
];

/// The tokens with the words the pin reads and leaves out of its tree written
/// so that it keeps or refuses them (card C-2o, D-3): the `ALL` of a whole
/// `LIMIT ALL` is `NULL`, as PG17's grammar makes it a null constant; `GLOBAL`,
/// `LOCAL` after `INSERT` or `INTO`, and a `FILTER` that `(` and `WHERE` do not
/// follow, are plain names; a postfix `ISNULL`, which the pin takes for an
/// alias, is `IS NULL`; and an `INTERVAL` whose constant stands after a
/// precision or after fields, which the pin reads as a type and drops, is a cast
/// or a plain name ([`qualified_interval`]). Only unquoted words change, in any
/// case; whitespace and comments are skipped between neighbours, and a word
/// after a period is a name whatever it spells. The parentheses of a query after
/// an operator and ANY, ALL or SOME are written twice (card C-2q, D-2): the pin
/// parses an expression that begins with the query there, so that what follows
/// its `)` would go inside; within a second pair the expression ends with the
/// query. One pass: each run of whitespace is read again a fixed number of times
/// at most.
fn keep_words(written: &[TokenWithSpan]) -> Vec<TokenWithSpan> {
    // The next token from `from` on that is no whitespace, with its place.
    let next = |from: usize| {
        written
            .iter()
            .enumerate()
            .skip(from)
            .map(|(place, token)| (place, &token.token))
            .find(|(_, token)| !matches!(token, Token::Whitespace(_)))
    };
    let mut kept = Vec::with_capacity(written.len());
    // The token before this one that is no whitespace, and the word it is when it
    // is one that its own place does not make a name.
    let mut before: Option<&Token> = None;
    let mut before_word = Keyword::NoKeyword;
    // The place of the constant of an INTERVAL written as a cast.
    let mut cast_constant = None;
    // Whether the token before this one is an ANY, ALL or SOME after an operator, and
    // for each open parenthesis whether it was written twice.
    let mut quantifies = false;
    let mut doubled: Vec<bool> = Vec::new();
    for (place, token) in written.iter().enumerate() {
        let spelled = |keyword: &str| TokenWithSpan {
            token: Token::make_keyword(keyword),
            span: token.span,
        };
        let word = match &token.token {
            Token::Whitespace(_) => {
                kept.push(token.clone());
                continue;
            }
            Token::Word(word) if word.quote_style.is_none() => Some(word),
            _ => None,
        };
        let after = next(place + 1);
        let interval = match word {
            Some(word) if word.keyword == Keyword::INTERVAL && before != Some(&Token::Period) => {
                qualified_interval(next, place)
            }
            _ => None,
        };
        match word {
            // `INTERVAL (p) 'c'` is `CAST('c' AS INTERVAL (p))`, the cast PG17's grammar
            // makes of it: the constant moves to the front, and the `)` takes its place.
            Some(_) if let Some(QualifiedInterval::Precision(constant)) = interval => {
                kept.push(spelled("CAST"));
                kept.push(TokenWithSpan {
                    token: Token::LParen,
                    span: token.span,
                });
                kept.push(written[constant].clone());
                kept.push(spelled("AS"));
                kept.push(token.clone());
                cast_constant = Some(constant);
            }
            None if cast_constant == Some(place) => kept.push(TokenWithSpan {
                token: Token::RParen,
                span: token.span,
            }),
            Some(word)
                if word.keyword == Keyword::ALL
                    && before_word == Keyword::LIMIT
                    && ends_limit(after.map(|(_, token)| token)) =>
            {
                kept.push(spelled("NULL"));
            }
            Some(word)
                if word.keyword == Keyword::GLOBAL
                    || interval == Some(QualifiedInterval::Refused)
                    || (word.keyword == Keyword::LOCAL
                        && matches!(before_word, Keyword::INSERT | Keyword::INTO))
                    || (word.keyword == Keyword::FILTER
                        && !after.is_some_and(|(open, token)| {
                            *token == Token::LParen
                                && is_word(next(open + 1).map(|(_, token)| token), Keyword::WHERE)
                        })) =>
            {
                // Folded here as §2.1 folds an unquoted name: an error that prints a
                // relation's name prints it as it stands in the tree.
                let mut name = word.clone();
                name.value.make_ascii_lowercase();
                name.keyword = Keyword::NoKeyword;
                kept.push(TokenWithSpan {
                    token: Token::Word(name),
                    span: token.span,
                });
            }
            Some(word)
                if word.value.eq_ignore_ascii_case("ISNULL")
                    && is_postfix(before, before_word, after.map(|(_, token)| token)) =>
            {
                kept.push(spelled("IS"));
                kept.push(spelled("NULL"));
            }
            None if token.token == Token::LParen => {
                let query = after.is_some_and(|(_, token)| {
                    is_word(Some(token), Keyword::SELECT) || is_word(Some(token), Keyword::WITH)
                });
                kept.push(token.clone());
                if quantifies && query {
                    kept.push(token.clone());
                }
                doubled.push(quantifies && query);
            }
            None if token.token == Token::RParen => {
                kept.push(token.clone());
                if doubled.pop() == Some(true) {
                    kept.push(token.clone());
                }
            }
            _ => kept.push(token.clone()),
        }
        // The depth rule's operator words (AND, UNION, LIKE …) take no quantifier.
        quantifies = is_quantifier(&token.token)
            && before.is_some_and(|operator| {
                kind(operator) == Kind::Operator && !matches!(operator, Token::Word(_))
            });
        before_word = match word {
            // `x.on` is a name, and so is an UPDATE that begins no statement.
            Some(_) if before == Some(&Token::Period) => Keyword::NoKeyword,
            Some(word)
                if word.keyword == Keyword::UPDATE
                    && !matches!(before, None | Some(Token::SemiColon)) =>
            {
                Keyword::NoKeyword
            }
            Some(word) => word.keyword,
            None => Keyword::NoKeyword,
        };
        before = Some(&token.token);
    }
    kept
}

/// An `INTERVAL` with a precision or fields between it and its constant. The pin
/// parses them as a type, then the constant by itself, and leaves the type out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum QualifiedInterval {
    /// `INTERVAL (p) 'c'`, with the constant's place: the precision is the
    /// input's, as in `'c'::interval(p)`.
    Precision(usize),
    /// `INTERVAL DAY 'c'` and every other form with fields before the constant, and
    /// `INTERVAL (p) 'c' DAY`: 42601 on PG17. The word is left as a plain name,
    /// for the parser to stop at what follows it.
    Refused,
}

/// Read what follows the `INTERVAL` at `place`; `next` is the next token from a
/// place on that is no whitespace, with its place. `None` for every other
/// `INTERVAL`: before its constant, a type, or a name.
fn qualified_interval<'t>(
    next: impl Fn(usize) -> Option<(usize, &'t Token)>,
    place: usize,
) -> Option<QualifiedInterval> {
    let field = |from: usize| next(from).filter(|(_, token)| is_interval_field(token));
    let mut at = place;
    let mut has_fields = false;
    if let Some((first, _)) = field(at + 1) {
        has_fields = true;
        at = first;
        if let Some((to, token)) = next(at + 1)
            && is_word(Some(token), Keyword::TO)
            && let Some((last, _)) = field(to + 1)
        {
            at = last;
        }
    }
    let mut has_precision = false;
    if let Some((open, Token::LParen)) = next(at + 1)
        && let Some((number, Token::Number(..))) = next(open + 1)
        && let Some((close, Token::RParen)) = next(number + 1)
    {
        has_precision = true;
        at = close;
    }
    let (constant, token) = next(at + 1)?;
    match token {
        Token::SingleQuotedString(_)
        | Token::EscapedStringLiteral(_)
        | Token::UnicodeStringLiteral(_)
        | Token::DollarQuotedString(_) => {}
        _ => return None,
    }
    if has_fields || (has_precision && field(constant + 1).is_some()) {
        Some(QualifiedInterval::Refused)
    } else if has_precision {
        Some(QualifiedInterval::Precision(constant))
    } else {
        None
    }
}

/// Whether a token is one of the six words PG17 takes as an interval's field.
fn is_interval_field(token: &Token) -> bool {
    [
        Keyword::YEAR,
        Keyword::MONTH,
        Keyword::DAY,
        Keyword::HOUR,
        Keyword::MINUTE,
        Keyword::SECOND,
    ]
    .iter()
    .any(|&keyword| is_word(Some(token), keyword))
}

/// Whether `LIMIT ALL` is whole before this token; else it is left, for the
/// parser to refuse.
fn ends_limit(after: Option<&Token>) -> bool {
    match after {
        None | Some(Token::EOF | Token::SemiColon | Token::RParen) => true,
        Some(token) => AFTER_LIMIT
            .iter()
            .any(|&keyword| is_word(Some(token), keyword)),
    }
}

/// Whether an unquoted `ISNULL` between these tokens is the postfix operator:
/// an expression ends before it, and it is not itself a name that goes on (a
/// call, an argument's name, a qualified name, or a type before its constant).
fn is_postfix(before: Option<&Token>, before_word: Keyword, after: Option<&Token>) -> bool {
    if let Some(
        Token::LParen
        | Token::RArrow
        | Token::Assignment
        | Token::Period
        | Token::SingleQuotedString(_),
    ) = after
    {
        return false;
    }
    match before {
        None | Some(Token::Period | Token::LParen | Token::Comma | Token::SemiColon) => false,
        Some(Token::Word(_)) => !BEFORE_EXPRESSION.contains(&before_word),
        // `::` is one of the depth rule's operator tokens.
        Some(token) => kind(token) != Kind::Operator,
    }
}

// ---------------------------------------------------------------------------
// Operator depth (§1.3)
// ---------------------------------------------------------------------------

/// The kind of bracket a group was opened with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Bracket {
    /// `(`.
    Paren,
    /// `[`: its two brackets are operator tokens of the segment opening it.
    Square,
    /// `{`.
    Brace,
}

/// One open group: the statement, or a bracket or CASE group inside it.
#[derive(Debug, Default)]
struct Group {
    /// Whether CASE opened this group.
    is_case: bool,
    /// The operator tokens of the segment still open.
    segment_operators: usize,
    /// The deepest group the open segment has closed.
    segment_groups: usize,
    /// The deepest segment this group has closed.
    deepest_segment: usize,
}

impl Group {
    fn open_segment(&self) -> usize {
        self.segment_operators + self.segment_groups
    }

    fn close_segment(&mut self) {
        let depth = self.open_segment();
        self.deepest_segment = self.deepest_segment.max(depth);
        self.segment_operators = 0;
        self.segment_groups = 0;
    }

    fn depth(&self) -> usize {
        self.deepest_segment.max(self.open_segment())
    }
}

/// What a token is to the depth rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    /// An operator token: counts one in the open segment.
    Operator,
    /// A word that is not an operator.
    Word,
    /// PIVOT or UNPIVOT: counts two in the open segment.
    Pivot,
    /// A word that opens a CASE group.
    Case,
    /// A word that closes a CASE group.
    End,
    /// A word that divides a segment inside a CASE group.
    Divider,
    /// An opening bracket of the given kind.
    Open(Bracket),
    /// A closing bracket of the given kind.
    Close(Bracket),
    /// `,`: ends the open segment.
    Comma,
    /// `;`: ends the statement.
    Semi,
    /// A number, a string, a placeholder, whitespace, `.`, end of input.
    Nothing,
}

/// Whether an unquoted word is one of the words the pin can take as an infix
/// or postfix operator or a set operation (§1.3): the doc's list, whole.
/// `ISNULL` is not a keyword of the pin and is compared by its text; every
/// other word of the list is one (`NOTNULL` included, the pin's PostgreSQL
/// dialect taking it as a postfix operator), and one missing here would let a
/// statement of any depth past the limit.
fn is_operator_word(word: &sqlparser::tokenizer::Word) -> bool {
    use Keyword::*;
    match word.keyword {
        AND | OR | XOR | NOT | IS | NOTNULL | LIKE | ILIKE | SIMILAR | RLIKE | REGEXP | GLOB
        | MATCH | MEMBER | IN | GLOBAL | BETWEEN | OVERLAPS | OPERATOR | DIV | COLLATE | AT
        | UNION | INTERSECT | EXCEPT | MINUS => true,
        NoKeyword => word.value.eq_ignore_ascii_case("ISNULL"),
        _ => false,
    }
}

fn kind(token: &Token) -> Kind {
    match token {
        Token::Word(w) if w.quote_style.is_none() => match w.keyword {
            Keyword::CASE => Kind::Case,
            Keyword::END => Kind::End,
            Keyword::WHEN | Keyword::THEN | Keyword::ELSE => Kind::Divider,
            Keyword::PIVOT | Keyword::UNPIVOT => Kind::Pivot,
            _ if is_operator_word(w) => Kind::Operator,
            _ => Kind::Word,
        },
        Token::Word(_) => Kind::Word,
        Token::Number(..)
        | Token::SingleQuotedString(_)
        | Token::DoubleQuotedString(_)
        | Token::TripleSingleQuotedString(_)
        | Token::TripleDoubleQuotedString(_)
        | Token::DollarQuotedString(_)
        | Token::SingleQuotedByteStringLiteral(_)
        | Token::DoubleQuotedByteStringLiteral(_)
        | Token::TripleSingleQuotedByteStringLiteral(_)
        | Token::TripleDoubleQuotedByteStringLiteral(_)
        | Token::SingleQuotedRawStringLiteral(_)
        | Token::DoubleQuotedRawStringLiteral(_)
        | Token::TripleSingleQuotedRawStringLiteral(_)
        | Token::TripleDoubleQuotedRawStringLiteral(_)
        | Token::NationalStringLiteral(_)
        | Token::QuoteDelimitedStringLiteral(_)
        | Token::NationalQuoteDelimitedStringLiteral(_)
        | Token::EscapedStringLiteral(_)
        | Token::UnicodeStringLiteral(_)
        | Token::HexStringLiteral(_)
        | Token::Placeholder(_)
        | Token::Whitespace(_)
        | Token::EOF
        | Token::CopyData { .. }
        | Token::Period => Kind::Nothing,
        Token::LParen => Kind::Open(Bracket::Paren),
        Token::RParen => Kind::Close(Bracket::Paren),
        Token::LBracket => Kind::Open(Bracket::Square),
        Token::RBracket => Kind::Close(Bracket::Square),
        Token::LBrace => Kind::Open(Bracket::Brace),
        Token::RBrace => Kind::Close(Bracket::Brace),
        Token::Comma => Kind::Comma,
        Token::SemiColon => Kind::Semi,
        _ => Kind::Operator,
    }
}

/// The greatest operator depth of the query string's statements, by §1.3's
/// rule: a segment's depth is its operator tokens (the `[` and `]` of each
/// group it opens counted among them) plus the greatest depth among the
/// groups it opens; a group's is the greatest of its segments'; a
/// statement's is the greatest of its top-level segments'. PIVOT and UNPIVOT
/// count as two operator tokens: dropping the tree of one costs the stack of two
/// (card C-2r, D-2). One pass, with a stack of open groups: no recursion,
/// whatever the input.
pub fn operator_depth(tokens: &[TokenWithSpan]) -> usize {
    let mut stack: Vec<Group> = vec![Group::default()];
    let mut brackets: Vec<Bracket> = Vec::new();
    let mut deepest = 0;
    for token in tokens {
        match kind(&token.token) {
            Kind::Operator => {
                if let Some(top) = stack.last_mut() {
                    top.segment_operators += 1;
                }
            }
            Kind::Pivot => {
                if let Some(top) = stack.last_mut() {
                    top.segment_operators += 2;
                }
            }
            Kind::Open(bracket) => {
                if bracket == Bracket::Square
                    && let Some(top) = stack.last_mut()
                {
                    top.segment_operators += 1;
                }
                stack.push(Group::default());
                brackets.push(bracket);
            }
            Kind::Close(bracket) => {
                if brackets.last() == Some(&bracket) {
                    // The groups CASE opened inside this bracket's group close first.
                    while stack.len() > 1 && stack[stack.len() - 1].is_case {
                        close_group(&mut stack);
                    }
                    brackets.pop();
                    close_group(&mut stack);
                    if bracket == Bracket::Square
                        && let Some(top) = stack.last_mut()
                    {
                        top.segment_operators += 1;
                    }
                }
                // A closing token that closes no group is skipped; the parser reports it.
            }
            Kind::Comma => {
                if let Some(top) = stack.last_mut() {
                    top.close_segment();
                }
            }
            Kind::Case => {
                stack.push(Group {
                    is_case: true,
                    ..Group::default()
                });
            }
            Kind::End => {
                if stack.len() > 1 && stack[stack.len() - 1].is_case {
                    close_group(&mut stack);
                }
            }
            Kind::Divider => {
                let is_case = stack.last().is_some_and(|g| g.is_case);
                if is_case && let Some(top) = stack.last_mut() {
                    top.close_segment();
                }
            }
            Kind::Semi => {
                end_statement(&mut stack, &mut brackets, &mut deepest);
            }
            Kind::Word | Kind::Nothing => {}
        }
    }
    end_statement(&mut stack, &mut brackets, &mut deepest);
    deepest
}

/// The most brackets a token may stand in (card C-2r, D-2). What the parser
/// accepts within its nesting limit opens at most 48; the forms it nests without
/// counting (a JSON_TABLE's NESTED, a role option's `key=(…)`) stop here.
const MAX_OPEN_BRACKETS: usize = 64;

/// The most brackets open at one token.
fn most_open_brackets(tokens: &[TokenWithSpan]) -> usize {
    let (mut open, mut most) = (0usize, 0);
    for token in tokens {
        match kind(&token.token) {
            Kind::Open(_) => {
                open += 1;
                most = most.max(open);
            }
            Kind::Close(_) => open = open.saturating_sub(1),
            _ => {}
        }
    }
    most
}

/// A join waiting for its ON or USING.
struct WaitingJoin {
    /// The place of its JOIN.
    place: usize,
    /// Whether another join stands after its input.
    holds_join: bool,
}

/// What [`group_joins`] keeps for the innermost open bracket, and for each around it.
#[derive(Default)]
struct JoinLevel {
    /// The joins still without their condition, the nearest last.
    waiting: Vec<WaitingJoin>,
    /// Whether the token stands in a select or RETURNING list, or after one that no
    /// FROM follows. No join stands there: JOIN, ON and USING are labels, or the
    /// words of ON CONFLICT, DISTINCT ON and ORDER BY … USING.
    in_list: bool,
}

/// The tokens with the input of a join in parentheses where it is a join itself:
/// `t JOIN u JOIN v ON c ON d` is `t JOIN (u JOIN v ON c) ON d` (card C-2r, D-1).
/// The pin reads such joins by a recursion it does not count; it counts the
/// parentheses. An ON or USING belongs to the nearest join before it, in the same
/// brackets, that has none; CROSS and NATURAL joins take none. One pass and one
/// stack of open brackets: no recursion, whatever the input.
fn group_joins(tokens: Vec<TokenWithSpan>) -> Vec<TokenWithSpan> {
    let mut level = JoinLevel::default();
    let mut around: Vec<JoinLevel> = Vec::new();
    let mut opens = Vec::new();
    let mut closes = Vec::new();
    let mut after_period = false;
    // The two words before this token, the nearer last.
    let mut before = [Keyword::NoKeyword; 2];
    let mut takes_no_condition = false;
    for (place, token) in tokens.iter().enumerate() {
        let word = match &token.token {
            Token::Whitespace(_) => continue,
            // A word after a period is a name whatever it spells, and so is one after
            // AS, but the SELECT of `CREATE VIEW v AS SELECT`; a quoted one is no keyword.
            Token::Word(word)
                if !after_period
                    && (before[1] != Keyword::AS || word.keyword == Keyword::SELECT) =>
            {
                word.keyword
            }
            _ => Keyword::NoKeyword,
        };
        after_period = token.token == Token::Period;
        match (kind(&token.token), word) {
            (Kind::Open(_), _) => around.push(std::mem::take(&mut level)),
            (Kind::Close(_), _) => level = around.pop().unwrap_or_default(),
            (Kind::Semi, _) => {
                level = JoinLevel::default();
                around.clear();
            }
            (_, Keyword::SELECT | Keyword::RETURNING) => {
                level = JoinLevel {
                    in_list: true,
                    ..JoinLevel::default()
                };
            }
            // The FROM of IS [NOT] DISTINCT FROM begins no list of tables.
            (_, Keyword::FROM)
                if !matches!(before, [Keyword::IS | Keyword::NOT, Keyword::DISTINCT]) =>
            {
                level = JoinLevel::default();
            }
            (_, Keyword::JOIN) if !level.in_list => {
                if let Some(outer) = level.waiting.last_mut() {
                    outer.holds_join = true;
                }
                if !takes_no_condition {
                    level.waiting.push(WaitingJoin {
                        place,
                        holds_join: false,
                    });
                }
            }
            (_, Keyword::ON | Keyword::USING) if !level.in_list => {
                if let Some(join) = level.waiting.pop()
                    && join.holds_join
                {
                    opens.push(join.place);
                    closes.push(place);
                }
            }
            _ => {}
        }
        before = [before[1], word];
        takes_no_condition = match word {
            Keyword::CROSS | Keyword::NATURAL => true,
            Keyword::INNER | Keyword::LEFT | Keyword::RIGHT | Keyword::FULL | Keyword::OUTER => {
                takes_no_condition
            }
            _ => false,
        };
    }
    if opens.is_empty() {
        return tokens;
    }
    // The inner join's condition comes first, so its JOIN, the later one, does too.
    opens.sort_unstable();
    let (mut opens, mut closes) = (opens.into_iter().peekable(), closes.into_iter().peekable());
    let mut grouped = Vec::with_capacity(tokens.len() + 2 * opens.len());
    for (place, token) in tokens.into_iter().enumerate() {
        let span = token.span;
        if closes.next_if_eq(&place).is_some() {
            grouped.push(TokenWithSpan {
                token: Token::RParen,
                span,
            });
        }
        grouped.push(token);
        if opens.next_if_eq(&place).is_some() {
            grouped.push(TokenWithSpan {
                token: Token::LParen,
                span,
            });
        }
    }
    grouped
}

/// Close the innermost group into the segment of the group around it.
fn close_group(stack: &mut Vec<Group>) {
    if stack.len() <= 1 {
        return;
    }
    let group = stack.pop().unwrap_or_default();
    if let Some(parent) = stack.last_mut() {
        parent.segment_groups = parent.segment_groups.max(group.depth());
    }
}

/// End the statement: close what is still open and keep its depth.
fn end_statement(stack: &mut Vec<Group>, brackets: &mut Vec<Bracket>, deepest: &mut usize) {
    while stack.len() > 1 {
        close_group(stack);
    }
    brackets.clear();
    if let Some(top) = stack.first_mut() {
        let depth = top.depth();
        *deepest = (*deepest).max(depth);
        *top = Group::default();
    }
}

// ---------------------------------------------------------------------------
// §4's staged forms, found in the tokens when the parser has rejected the query string
// ---------------------------------------------------------------------------

/// A form of PG17 syntax the pin cannot parse (docs/C-2-binder.md §4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StagedForm {
    /// `FOR NO KEY UPDATE`.
    ForNoKeyUpdate,
    /// `FOR KEY SHARE`.
    ForKeyShare,
    /// An OF list of more than one relation.
    OfList,
    /// `WHERE CURRENT OF`.
    WhereCurrentOf,
}

impl StagedForm {
    /// The 0A000 the doc gives the form.
    pub(crate) fn error(self) -> BindError {
        match self {
            StagedForm::ForNoKeyUpdate => BindError::NotSupported {
                form: "FOR NO KEY UPDATE".to_owned(),
                hint: None,
            },
            StagedForm::ForKeyShare => BindError::NotSupported {
                form: "FOR KEY SHARE".to_owned(),
                hint: None,
            },
            StagedForm::OfList => BindError::NotSupported {
                form: "OF with more than one relation".to_owned(),
                hint: Some(
                    "Write one locking clause per relation, as in FOR UPDATE OF t FOR UPDATE OF u."
                        .to_owned(),
                ),
            },
            StagedForm::WhereCurrentOf => BindError::NotSupported {
                form: "WHERE CURRENT OF".to_owned(),
                hint: None,
            },
        }
    }
}

fn is_word(token: Option<&Token>, keyword: Keyword) -> bool {
    matches!(token, Some(Token::Word(w)) if w.quote_style.is_none() && w.keyword == keyword)
}

/// Whether a token is one of the words that quantify an operator.
fn is_quantifier(token: &Token) -> bool {
    [Keyword::ANY, Keyword::ALL, Keyword::SOME]
        .iter()
        .any(|&keyword| is_word(Some(token), keyword))
}

fn is_identifier(token: Option<&Token>) -> bool {
    matches!(token, Some(Token::Word(_)))
}

/// Find the first of §4's staged forms in the tokens: unquoted words in any
/// case, whitespace and comments skipped; the words `FOR NO KEY UPDATE`;
/// `FOR KEY SHARE`; `FOR UPDATE OF` or `FOR SHARE OF`, then a name of
/// identifiers joined by periods, then a comma; and `WHERE CURRENT OF`.
pub(crate) fn detect_staged_form(tokens: &[TokenWithSpan]) -> Option<StagedForm> {
    let words: Vec<&Token> = tokens
        .iter()
        .map(|t| &t.token)
        .filter(|t| !matches!(t, Token::Whitespace(_)))
        .collect();
    for i in 0..words.len() {
        let at = |n: usize| words.get(i + n).copied();
        if is_word(at(0), Keyword::FOR) {
            if is_word(at(1), Keyword::NO)
                && is_word(at(2), Keyword::KEY)
                && is_word(at(3), Keyword::UPDATE)
            {
                return Some(StagedForm::ForNoKeyUpdate);
            }
            if is_word(at(1), Keyword::KEY) && is_word(at(2), Keyword::SHARE) {
                return Some(StagedForm::ForKeyShare);
            }
            if (is_word(at(1), Keyword::UPDATE) || is_word(at(1), Keyword::SHARE))
                && is_word(at(2), Keyword::OF)
            {
                let mut n = 3;
                if !is_identifier(at(n)) {
                    continue;
                }
                n += 1;
                while matches!(at(n), Some(Token::Period)) && is_identifier(at(n + 1)) {
                    n += 2;
                }
                if matches!(at(n), Some(Token::Comma)) {
                    return Some(StagedForm::OfList);
                }
            }
        }
        if is_word(at(0), Keyword::WHERE)
            && is_word(at(1), Keyword::CURRENT)
            && is_word(at(2), Keyword::OF)
        {
            return Some(StagedForm::WhereCurrentOf);
        }
    }
    None
}
