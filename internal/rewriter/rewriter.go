// Package rewriter transforms Snowflake SQL into DuckDB-compatible SQL.
// It applies a chain of regex-based rewrite rules in order.
package rewriter

import (
	"fmt"
	"regexp"
	"strings"
)

// RewriteRule is a single transformation applied to a SQL string.
type RewriteRule func(sql string) string

// rules is the ordered list of rewrite rules. Order matters —
// some rules must run before others (e.g., VARIANT access before type casting).
var rules []RewriteRule

func init() {
	rules = []RewriteRule{
		rewriteRoutines, // first: routine bodies must reach the orchestrator untouched
		rewriteUseStatements,
		rewritePutGet,
		rewriteCopyInto,
		rewriteStageCommands,
		rewriteStreams,
		rewriteTasks,
		rewritePipes,
		rewriteShowParameters,
		rewriteUndrop,
		rewriteTimeTravel,
		rewriteMerge,
		rewriteShowCommands,
		rewriteDescribe,
		rewriteIdentifierFunc,
		rewriteVariantAccess,
		rewriteFlatten,
		rewriteTableFunctionCall,
		rewriteIFF,
		rewriteNVL2,
		rewriteNVL,
		rewriteDIV0NULL,
		rewriteDIV0,
		rewriteSquare,
		rewriteArrayConstruct,
		rewriteArraySize,
		rewriteIsArray,
		rewriteToVariant,
		rewriteObjectConstruct,
		rewriteParseJSON,
		rewriteRegexpLike,
		rewriteRLike,
		rewriteListAgg,
		rewriteStrtokToArray,
		rewriteNiladicDateTime,
		rewriteConvertTimezone,
		rewriteTimestampTypes,
		rewriteToTimestampVariants,
		rewriteDateAdd,
		rewriteDateDiff,
		rewriteToVarchar,
		rewriteToNumber,
		rewriteToDate,
		rewriteToTimestamp,
		rewriteDataTypes,
	}
}

// Rewrite transforms a single Snowflake SQL statement to DuckDB-compatible SQL.
func Rewrite(sql string) (string, error) {
	sql = strings.TrimSpace(sql)
	if sql == "" {
		return "", nil
	}
	for _, rule := range rules {
		sql = rule(sql)
	}
	return strings.TrimSpace(sql), nil
}

// RewriteMulti splits a multi-statement string on semicolons and rewrites each.
func RewriteMulti(sql string) ([]string, error) {
	stmts := splitStatements(sql)
	var results []string
	for _, s := range stmts {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		r, err := Rewrite(s)
		if err != nil {
			return nil, err
		}
		if r != "" {
			results = append(results, r)
		}
	}
	return results, nil
}

// splitStatements splits on semicolons that are not inside single-quoted strings.
func splitStatements(sql string) []string {
	var stmts []string
	var current strings.Builder
	inQuote := false
	for i := 0; i < len(sql); i++ {
		ch := sql[i]
		if ch == '\'' && !inQuote {
			inQuote = true
			current.WriteByte(ch)
		} else if ch == '\'' && inQuote {
			// handle escaped quote ''
			if i+1 < len(sql) && sql[i+1] == '\'' {
				current.WriteByte(ch)
				current.WriteByte(sql[i+1])
				i++
			} else {
				inQuote = false
				current.WriteByte(ch)
			}
		} else if ch == ';' && !inQuote {
			stmts = append(stmts, current.String())
			current.Reset()
		} else {
			current.WriteByte(ch)
		}
	}
	if current.Len() > 0 {
		stmts = append(stmts, current.String())
	}
	return stmts
}

// ---------------------------------------------------------------------------
// Helper: balanced parenthesis argument extraction
// ---------------------------------------------------------------------------

// extractFuncArgs extracts the arguments of a function call starting at the
// opening paren position. Returns the list of top-level comma-separated args
// and the index of the closing paren. Commas inside nested (), [] and {} do
// not split arguments. Returns nil, -1 on failure.
func extractFuncArgs(sql string, openParen int) ([]string, int) {
	if openParen >= len(sql) || sql[openParen] != '(' {
		return nil, -1
	}
	depth := 0
	start := openParen + 1
	var args []string
	inQuote := false
	for i := openParen; i < len(sql); i++ {
		ch := sql[i]
		if ch == '\'' && !inQuote {
			inQuote = true
			continue
		}
		if ch == '\'' && inQuote {
			if i+1 < len(sql) && sql[i+1] == '\'' {
				i++
				continue
			}
			inQuote = false
			continue
		}
		if inQuote {
			continue
		}
		switch ch {
		case '(', '[', '{':
			depth++
		case ']', '}':
			depth--
		case ')':
			depth--
			if depth == 0 {
				arg := strings.TrimSpace(sql[start:i])
				if arg != "" {
					args = append(args, arg)
				}
				return args, i
			}
		case ',':
			if depth == 1 {
				args = append(args, strings.TrimSpace(sql[start:i]))
				start = i + 1
			}
		}
	}
	return nil, -1
}

// findFuncCall finds a case-insensitive function call by name and returns
// the start index, open-paren index, args, and close-paren index.
// Returns -1 for start if not found.
func findFuncCall(sql, funcName string) (startIdx, openParen int, args []string, closeParen int) {
	pat := regexp.MustCompile(`(?i)\b` + funcName + `\s*\(`)
	loc := pat.FindStringIndex(sql)
	if loc == nil {
		return -1, -1, nil, -1
	}
	// find the actual '(' position
	op := strings.Index(sql[loc[0]:], "(")
	if op == -1 {
		return -1, -1, nil, -1
	}
	op += loc[0]
	args, cp := extractFuncArgs(sql, op)
	if cp == -1 {
		return -1, -1, nil, -1
	}
	return loc[0], op, args, cp
}

// replaceFuncCall replaces the first occurrence of funcName(...) with replacement text.
// The replacer receives the extracted args and returns the replacement string.
func replaceFuncCall(sql, funcName string, replacer func(args []string) string) string {
	for {
		start, _, args, cp := findFuncCall(sql, funcName)
		if start == -1 {
			break
		}
		replacement := replacer(args)
		sql = sql[:start] + replacement + sql[cp+1:]
	}
	return sql
}

// ---------------------------------------------------------------------------
// Rewrite rules
// ---------------------------------------------------------------------------

// 18. USE DATABASE/SCHEMA/WAREHOUSE/ROLE → special markers
var reUse = regexp.MustCompile(`(?i)^\s*USE\s+(DATABASE|SCHEMA|WAREHOUSE|ROLE)\s+(.+)$`)

// reUseBare matches USE <name> with no object keyword. Snowflake reads it as
// USE DATABASE <name>, or USE SCHEMA <db>.<schema> for a qualified name.
var reUseBare = regexp.MustCompile(`(?i)^\s*USE\s+("[^"]+"|[A-Za-z_][\w$]*)(\s*\.\s*("[^"]+"|[A-Za-z_][\w$]*))?\s*;?\s*$`)

func rewriteUseStatements(sql string) string {
	m := reUse.FindStringSubmatch(sql)
	if m != nil {
		kind := strings.ToUpper(m[1])
		name := strings.TrimSpace(strings.TrimRight(m[2], ";"))
		return fmt.Sprintf("/* MINIFLAKE_USE_%s %s */", kind, name)
	}
	if m := reUseBare.FindStringSubmatch(sql); m != nil {
		if strings.EqualFold(m[1], "SECONDARY") {
			return sql
		}
		if m[3] != "" {
			return fmt.Sprintf("/* MINIFLAKE_USE_SCHEMA %s.%s */", m[1], m[3])
		}
		return fmt.Sprintf("/* MINIFLAKE_USE_DATABASE %s */", m[1])
	}
	return sql
}

// 17. PUT/GET → special markers
var rePut = regexp.MustCompile(`(?i)^\s*PUT\b`)
var reGet = regexp.MustCompile(`(?i)^\s*GET\b`)

func rewritePutGet(sql string) string {
	if rePut.MatchString(sql) {
		return "/* MINIFLAKE_PUT " + sql + " */"
	}
	if reGet.MatchString(sql) {
		return "/* MINIFLAKE_GET " + sql + " */"
	}
	return sql
}

// 16. COPY INTO → special markers
var reCopyInto = regexp.MustCompile(`(?i)^\s*COPY\s+INTO\b`)

func rewriteCopyInto(sql string) string {
	if reCopyInto.MatchString(sql) {
		return "/* MINIFLAKE_COPY_INTO " + sql + " */"
	}
	return sql
}

// 13. SHOW commands
var reShowDatabases = regexp.MustCompile(`(?i)^\s*SHOW\s+DATABASES\s*$`)
var reShowSchemas = regexp.MustCompile(`(?i)^\s*SHOW\s+SCHEMAS(\s+IN\s+(DATABASE\s+)?(\S+))?\s*$`)
var reShowTables = regexp.MustCompile(`(?i)^\s*SHOW\s+TABLES(\s+IN\s+(SCHEMA\s+|DATABASE\s+)?(\S+))?\s*$`)
var reShowColumns = regexp.MustCompile(`(?i)^\s*SHOW\s+COLUMNS\s+IN\s+(\S+)\s*$`)
var reShowWarehouses = regexp.MustCompile(`(?i)^\s*SHOW\s+WAREHOUSES\s*$`)

func rewriteShowCommands(sql string) string {
	if reShowDatabases.MatchString(sql) {
		return "SELECT DISTINCT catalog_name AS \"name\" FROM information_schema.schemata"
	}
	if m := reShowSchemas.FindStringSubmatch(sql); m != nil {
		if m[3] != "" {
			return fmt.Sprintf("SELECT schema_name AS \"name\" FROM information_schema.schemata WHERE catalog_name = '%s'", m[3])
		}
		return "SELECT schema_name AS \"name\" FROM information_schema.schemata"
	}
	if m := reShowTables.FindStringSubmatch(sql); m != nil {
		if m[3] != "" {
			return fmt.Sprintf("SELECT table_name AS \"name\" FROM information_schema.tables WHERE table_schema = '%s'", m[3])
		}
		return "SELECT table_name AS \"name\" FROM information_schema.tables"
	}
	if m := reShowColumns.FindStringSubmatch(sql); m != nil {
		return fmt.Sprintf("SELECT column_name AS \"name\", data_type AS \"type\" FROM information_schema.columns WHERE table_name = '%s'", m[1])
	}
	if reShowWarehouses.MatchString(sql) {
		return "SELECT 'MINIFLAKE_WH' AS \"name\", 'STARTED' AS \"state\", 'X-SMALL' AS \"size\""
	}
	return sql
}

// 14. DESCRIBE/DESC TABLE
var reDescribe = regexp.MustCompile(`(?i)^\s*(DESCRIBE|DESC)\s+TABLE\s+(\S+)\s*$`)

func rewriteDescribe(sql string) string {
	m := reDescribe.FindStringSubmatch(sql)
	if m != nil {
		return "DESCRIBE " + m[2]
	}
	return sql
}

// 19. IDENTIFIER('name') → name
var reIdentifier = regexp.MustCompile(`(?i)IDENTIFIER\s*\(\s*'([^']+)'\s*\)`)

func rewriteIdentifierFunc(sql string) string {
	return reIdentifier.ReplaceAllString(sql, "$1")
}

// 1. VARIANT / semi-structured access
// col:key::type → CAST(col->>'key' AS type)
// col:key       → col->>'key'
// col[0]        → (CAST(col AS JSON)->>0)
// Nested: col:key1.key2 → col->>'key1'->>'key2'
var reVariantCastNested = regexp.MustCompile(`(?i)\b([a-zA-Z_][a-zA-Z0-9_]*):([a-zA-Z_][a-zA-Z0-9_.]*)::([\w]+(?:\([^)]*\))?)`)
var reVariantAccessNested = regexp.MustCompile(`\b([a-zA-Z_][a-zA-Z0-9_]*):([a-zA-Z_][a-zA-Z0-9_.]*)`)

func expandNestedKeys(col, keys string) string {
	parts := strings.Split(keys, ".")
	result := col + "->>" + "'" + parts[0] + "'"
	for _, p := range parts[1:] {
		result += "->>" + "'" + p + "'"
	}
	return result
}

// Only text outside string literals is rewritten: 'HH24:MI' or 'a:b' in a
// literal is data, not a path.
func rewriteVariantAccess(sql string) string {
	// col:key::type → CAST(col->>'key' AS type) (must run before plain access)
	sql = replaceOutsideStrings(sql, reVariantCastNested, func(match string) string {
		m := reVariantCastNested.FindStringSubmatch(match)
		expanded := expandNestedKeys(m[1], m[2])
		return "CAST(" + expanded + " AS " + m[3] + ")"
	})
	// col:key → col->>'key'
	sql = replaceOutsideStrings(sql, reVariantAccessNested, func(match string) string {
		m := reVariantAccessNested.FindStringSubmatch(match)
		return expandNestedKeys(m[1], m[2])
	})
	// col[0] → (CAST(col AS JSON)->>0)
	return rewriteElementAccess(sql)
}

// rewriteElementAccess rewrites x[n] to (CAST(x AS JSON)->>n), where x is a
// column (t.col), a call (TO_VARIANT(col)[0], PARSE_JSON('[1]')[0]) or a
// parenthesized expression, written right before the '['. The parentheses
// keep a following cast on the element: col->>0::STRING would cast the index
// and look up the key '0'. The cast lets JSON values (ARRAY / VARIANT
// columns) and native lists (ARRAY_CONSTRUCT) share one form, and makes
// chains such as col[0][1] work.
func rewriteElementAccess(sql string) string {
	for {
		start, bracket, end := findElementAccess(sql)
		if start == -1 {
			return sql
		}
		sql = sql[:start] + "(CAST(" + sql[start:bracket] + " AS JSON)->>" + sql[bracket+1:end-1] + ")" + sql[end:]
	}
}

// findElementAccess finds the first [n] subscript (n a non-negative integer)
// outside string literals and quoted identifiers, written right after a
// column name or a closing parenthesis. It returns the start of the operand,
// the index of '[' and the index after ']', or -1, -1, -1.
func findElementAccess(sql string) (start, bracket, end int) {
	var opens []int               // positions of the unclosed '('
	lastOpen, lastClose := -1, -1 // the most recently closed (...) pair
	for i := 0; i < len(sql); i++ {
		switch ch := sql[i]; ch {
		case '\'', '"':
			// Skip the literal or quoted identifier; '' and "" escape the quote.
			for i++; i < len(sql); i++ {
				if sql[i] == ch {
					if i+1 < len(sql) && sql[i+1] == ch {
						i++
						continue
					}
					break
				}
			}
		case '(':
			opens = append(opens, i)
		case ')':
			if len(opens) > 0 {
				lastOpen, lastClose = opens[len(opens)-1], i
				opens = opens[:len(opens)-1]
			}
		case '[':
			j := i + 1
			for j < len(sql) && sql[j] >= '0' && sql[j] <= '9' {
				j++
			}
			if j == i+1 || j >= len(sql) || sql[j] != ']' || i == 0 {
				continue
			}
			s := i
			if sql[i-1] == ')' {
				if lastClose != i-1 {
					continue
				}
				s = lastOpen
			}
			// Extend over the column or function name before it.
			for s > 0 && isIdentOrDot(sql[s-1]) {
				s--
			}
			if s == i || (sql[s] >= '0' && sql[s] <= '9') || sql[s] == '.' {
				continue
			}
			return s, i, j + 1
		}
	}
	return -1, -1, -1
}

func isIdentOrDot(ch byte) bool {
	return ch == '_' || ch == '$' || ch == '.' ||
		(ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9')
}

// 2. FLATTEN → a subquery with one row per element of the input array, in a
// column named value: LATERAL FLATTEN(input => x) AS f and
// TABLE(FLATTEN(input => x)) f are both read as f.value. The alias and the
// join around the call are left as they are.
//
// The input is cast to JSON, so ARRAY and VARIANT columns (stored as JSON)
// and native lists (ARRAY_CONSTRUCT, [1, 2]) are read alike, and the
// elements come from the JSON path $[*]: a scalar, an object, an empty
// array or NULL has none. The value is the element as text (->>'$'), as for
// col:key, so f.value::STRING of the element "abc" is abc, without quotes.
// With OUTER => TRUE, an input without elements gives one row with a NULL
// value, as in Snowflake.
//
// PATH, RECURSIVE and MODE are not supported: such a call is left unchanged,
// so DuckDB fails on FLATTEN rather than return wrong rows.
var (
	reLateralFlattenCall = regexp.MustCompile(`(?i)\bLATERAL\s+FLATTEN\s*\(`)
	reTableFlattenCall   = regexp.MustCompile(`(?i)\bTABLE\s*\(\s*FLATTEN\s*\(`)
	reNamedArg           = regexp.MustCompile(`(?s)^([A-Za-z_]+)\s*=>\s*(.*)$`)
)

func rewriteFlatten(sql string) string {
	sql = rewriteFlattenCalls(sql, reLateralFlattenCall, false)
	return rewriteFlattenCalls(sql, reTableFlattenCall, true)
}

// rewriteFlattenCalls rewrites every call matched by re (which ends with
// FLATTEN's '(') outside string literals. In the TABLE(...) form the closing
// parenthesis of TABLE is replaced too.
func rewriteFlattenCalls(sql string, re *regexp.Regexp, tableForm bool) string {
	from := 0
	for from < len(sql) {
		loc := re.FindStringIndex(sql[from:])
		if loc == nil {
			break
		}
		start, open := from+loc[0], from+loc[1]-1
		from += loc[1]
		if inStringLiteral(sql, start) {
			continue
		}
		args, end := extractFuncArgs(sql, open)
		if end == -1 {
			continue
		}
		if tableForm {
			rest := strings.TrimLeft(sql[end+1:], " \t\r\n")
			if !strings.HasPrefix(rest, ")") {
				continue
			}
			end = len(sql) - len(rest)
		}
		sub, ok := flattenSubquery(args)
		if !ok {
			continue
		}
		if !tableForm {
			sub = "LATERAL " + sub
		}
		sql = sql[:start] + sub + sql[end+1:]
		// Resume at the subquery: a FLATTEN nested in the input comes next.
		from = start
	}
	return sql
}

// flattenSubquery translates FLATTEN's arguments: INPUT (named, or the only
// positional argument) and an optional OUTER => TRUE | FALSE. It returns
// false for any other argument.
func flattenSubquery(args []string) (string, bool) {
	input, outer := "", false
	for i, arg := range args {
		m := reNamedArg.FindStringSubmatch(arg)
		if m == nil {
			if i > 0 {
				return "", false
			}
			input = arg
			continue
		}
		value := strings.TrimSpace(m[2])
		switch strings.ToUpper(m[1]) {
		case "INPUT":
			input = value
		case "OUTER":
			switch strings.ToUpper(value) {
			case "TRUE":
				outer = true
			case "FALSE":
				outer = false
			default:
				return "", false
			}
		default:
			return "", false
		}
	}
	if input == "" {
		return "", false
	}
	// The outer CAST keeps the type JSON[] when the input is a NULL literal.
	elems := "CAST(json_extract(CAST(" + input + " AS JSON), '$[*]') AS JSON[])"
	if outer {
		elems = "coalesce(nullif(" + elems + ", []), [NULL::JSON])"
	}
	return "(SELECT unnest(" + elems + ")->>'$' AS value)", true
}

// inStringLiteral reports whether position i of sql is inside a
// single-quoted string literal. A doubled quote (an escaped quote) toggles
// the state twice, so it cancels out.
func inStringLiteral(sql string, i int) bool {
	in := false
	for j := 0; j < i; j++ {
		if sql[j] == '\'' {
			in = !in
		}
	}
	return in
}

// 5. IFF(cond, true_val, false_val) → CASE WHEN cond THEN true_val ELSE false_val END
func rewriteIFF(sql string) string {
	return replaceFuncCall(sql, "IFF", func(args []string) string {
		if len(args) < 3 {
			return "IFF(" + strings.Join(args, ", ") + ")"
		}
		return "CASE WHEN " + args[0] + " THEN " + args[1] + " ELSE " + args[2] + " END"
	})
}

// 6. NVL2(a, b, c) → CASE WHEN a IS NOT NULL THEN b ELSE c END
func rewriteNVL2(sql string) string {
	return replaceFuncCall(sql, "NVL2", func(args []string) string {
		if len(args) < 3 {
			return "NVL2(" + strings.Join(args, ", ") + ")"
		}
		return "CASE WHEN " + args[0] + " IS NOT NULL THEN " + args[1] + " ELSE " + args[2] + " END"
	})
}

// 6. NVL(a, b) → COALESCE(a, b)
func rewriteNVL(sql string) string {
	return replaceFuncCall(sql, "NVL", func(args []string) string {
		return "COALESCE(" + strings.Join(args, ", ") + ")"
	})
}

// 7. DIV0NULL(a, b) → CASE WHEN COALESCE(b, 0) = 0 THEN 0 ELSE a / b END
// Snowflake returns 0 (not NULL) when the divisor is 0 or NULL.
func rewriteDIV0NULL(sql string) string {
	return replaceFuncCall(sql, "DIV0NULL", func(args []string) string {
		if len(args) < 2 {
			return "DIV0NULL(" + strings.Join(args, ", ") + ")"
		}
		return "CASE WHEN COALESCE(" + args[1] + ", 0) = 0 THEN 0 ELSE " + args[0] + " / " + args[1] + " END"
	})
}

// 7. DIV0(a, b) → CASE WHEN b = 0 THEN 0 ELSE a / b END
func rewriteDIV0(sql string) string {
	return replaceFuncCall(sql, "DIV0", func(args []string) string {
		if len(args) < 2 {
			return "DIV0(" + strings.Join(args, ", ") + ")"
		}
		return "CASE WHEN " + args[1] + " = 0 THEN 0 ELSE " + args[0] + " / " + args[1] + " END"
	})
}

// 7. SQUARE(x) → POWER(x, 2)
func rewriteSquare(sql string) string {
	return replaceFuncCall(sql, "SQUARE", func(args []string) string {
		if len(args) < 1 {
			return "SQUARE()"
		}
		return "POWER(" + args[0] + ", 2)"
	})
}

// 8. ARRAY_CONSTRUCT(a, b, c) → [a, b, c]
func rewriteArrayConstruct(sql string) string {
	return replaceFuncCall(sql, "ARRAY_CONSTRUCT", func(args []string) string {
		return "[" + strings.Join(args, ", ") + "]"
	})
}

// 8. ARRAY_SIZE(arr) → json_array_length(CAST(arr AS JSON)). ARRAY / VARIANT
// columns are JSON, where len() would count characters; the cast keeps
// native lists such as ARRAY_CONSTRUCT(...) working.
func rewriteArraySize(sql string) string {
	return replaceFuncCall(sql, "ARRAY_SIZE", func(args []string) string {
		if len(args) < 1 {
			return "json_array_length()"
		}
		return "json_array_length(CAST(" + args[0] + " AS JSON))"
	})
}

// 8. IS_ARRAY(v) → (json_type(CAST(v AS JSON)) = 'ARRAY'). It is NULL for a
// NULL input, and FALSE for a value that is not an array (JSON null included).
func rewriteIsArray(sql string) string {
	return replaceFuncCall(sql, "IS_ARRAY", func(args []string) string {
		return "(json_type(CAST(" + strings.Join(args, ", ") + " AS JSON)) = 'ARRAY')"
	})
}

// 8. TO_VARIANT(x) → to_json(x): a string becomes a JSON string ('a' is
// "a"), a JSON value (VARIANT, OBJECT or ARRAY column) is kept as is, and a
// native list or struct becomes a JSON array or object.
func rewriteToVariant(sql string) string {
	return replaceFuncCall(sql, "TO_VARIANT", func(args []string) string {
		return "to_json(" + strings.Join(args, ", ") + ")"
	})
}

// 9. OBJECT_CONSTRUCT('k1', v1, 'k2', v2) → {'k1': v1, 'k2': v2}
func rewriteObjectConstruct(sql string) string {
	return replaceFuncCall(sql, "OBJECT_CONSTRUCT", func(args []string) string {
		if len(args)%2 != 0 {
			// odd number of args — can't form pairs, pass through
			return "OBJECT_CONSTRUCT(" + strings.Join(args, ", ") + ")"
		}
		var pairs []string
		for i := 0; i < len(args); i += 2 {
			pairs = append(pairs, args[i]+": "+args[i+1])
		}
		return "{" + strings.Join(pairs, ", ") + "}"
	})
}

// 10. PARSE_JSON(str) → str::JSON
func rewriteParseJSON(sql string) string {
	return replaceFuncCall(sql, "PARSE_JSON", func(args []string) string {
		if len(args) < 1 {
			return "PARSE_JSON()"
		}
		return args[0] + "::JSON"
	})
}

// 20. REGEXP_LIKE(col, pattern) → regexp_full_match(col, pattern)
// Snowflake implicitly anchors the pattern at both ends, so 'abc' RLIKE 'b'
// is FALSE. DuckDB's regexp_matches is a partial match; regexp_full_match
// has Snowflake's semantics.
func rewriteRegexpLike(sql string) string {
	return replaceFuncCall(sql, "REGEXP_LIKE", func(args []string) string {
		return "regexp_full_match(" + strings.Join(args, ", ") + ")"
	})
}

// 20. col [NOT] RLIKE|REGEXP pattern → [NOT] regexp_full_match(col, pattern)
// The pattern operand may be a quoted literal containing spaces.
var reRlike = regexp.MustCompile(`(?i)(\S+)\s+(NOT\s+)?(?:RLIKE|REGEXP)\s+('(?:[^']|'')*'|\S+)`)

func rewriteRLike(sql string) string {
	return reRlike.ReplaceAllStringFunc(sql, func(m string) string {
		sub := reRlike.FindStringSubmatch(m)
		not := ""
		if sub[2] != "" {
			not = "NOT "
		}
		return not + "regexp_full_match(" + sub[1] + ", " + sub[3] + ")"
	})
}

// 21. LISTAGG(col, ',') → STRING_AGG(col, ',')
func rewriteListAgg(sql string) string {
	return replaceFuncCall(sql, "LISTAGG", func(args []string) string {
		return "STRING_AGG(" + strings.Join(args, ", ") + ")"
	})
}

// 22. STRTOK_TO_ARRAY(str, delim) → STRING_SPLIT(str, delim)
func rewriteStrtokToArray(sql string) string {
	return replaceFuncCall(sql, "STRTOK_TO_ARRAY", func(args []string) string {
		return "STRING_SPLIT(" + strings.Join(args, ", ") + ")"
	})
}

// 12. DATEADD(part, n, col) → col + INTERVAL 'n part'
func rewriteDateAdd(sql string) string {
	return replaceFuncCall(sql, "DATEADD", func(args []string) string {
		if len(args) < 3 {
			return "DATEADD(" + strings.Join(args, ", ") + ")"
		}
		part := strings.Trim(strings.TrimSpace(args[0]), "'\"")
		n := strings.TrimSpace(args[1])
		col := strings.TrimSpace(args[2])
		return col + " + INTERVAL '" + n + " " + part + "'"
	})
}

// 12. DATEDIFF(part, a, b) → DATE_DIFF('part', a, b)
func rewriteDateDiff(sql string) string {
	return replaceFuncCall(sql, "DATEDIFF", func(args []string) string {
		if len(args) < 3 {
			return "DATEDIFF(" + strings.Join(args, ", ") + ")"
		}
		part := strings.Trim(strings.TrimSpace(args[0]), "'\"")
		return "DATE_DIFF('" + part + "', " + args[1] + ", " + args[2] + ")"
	})
}

// 11. TO_VARCHAR / TO_CHAR → CAST(x AS VARCHAR), or strftime when a
// date/time format is given (TO_VARCHAR(ts, 'YYYY-MM-DD')). Numeric format
// models ('999.00') are not translated.
func rewriteToVarchar(sql string) string {
	for _, name := range []string{"TO_VARCHAR", "TO_CHAR"} {
		fn := name
		sql = replaceFuncCall(sql, fn, func(args []string) string {
			if len(args) < 1 {
				return fn + "()"
			}
			if len(args) >= 2 {
				if expr, ok := strftimeExpr(args[0], args[1]); ok {
					return expr
				}
			}
			return "CAST(" + args[0] + " AS VARCHAR)"
		})
	}
	return sql
}

// 11. TO_NUMBER → CAST(x AS NUMERIC) or CAST(x AS DECIMAL(p,s))
func rewriteToNumber(sql string) string {
	return replaceFuncCall(sql, "TO_NUMBER", func(args []string) string {
		if len(args) < 1 {
			return "TO_NUMBER()"
		}
		if len(args) == 3 {
			return "CAST(" + args[0] + " AS DECIMAL(" + strings.TrimSpace(args[1]) + ", " + strings.TrimSpace(args[2]) + "))"
		}
		return "CAST(" + args[0] + " AS NUMERIC)"
	})
}

// 11. TO_DATE → CAST(x AS DATE); with a format, CAST(strptime(x, fmt) AS DATE)
func rewriteToDate(sql string) string {
	return replaceFuncCall(sql, "TO_DATE", func(args []string) string {
		if len(args) < 1 {
			return "TO_DATE()"
		}
		if len(args) >= 2 {
			if f, ok := strptimeFormat(args[1]); ok {
				return "CAST(strptime(" + args[0] + ", " + f + ") AS DATE)"
			}
		}
		return "CAST(" + args[0] + " AS DATE)"
	})
}

// 11. TO_TIMESTAMP → CAST(x AS TIMESTAMP); with a format, strptime(x, fmt)
func rewriteToTimestamp(sql string) string {
	return replaceFuncCall(sql, "TO_TIMESTAMP", func(args []string) string {
		if len(args) < 1 {
			return "TO_TIMESTAMP()"
		}
		if len(args) >= 2 {
			if f, ok := strptimeFormat(args[1]); ok {
				return "CAST(strptime(" + args[0] + ", " + f + ") AS TIMESTAMP)"
			}
		}
		return "CAST(" + args[0] + " AS TIMESTAMP)"
	})
}

// 23. Data type mapping in CREATE TABLE / column definitions
var dataTypeReplacements = []struct {
	pat  *regexp.Regexp
	repl string
}{
	// NUMBER(38,0) → BIGINT (exact match for the common Snowflake integer pattern)
	{regexp.MustCompile(`(?i)\bNUMBER\s*\(\s*38\s*,\s*0\s*\)`), "BIGINT"},
	// NUMBER(p,s) → DECIMAL(p,s)
	{regexp.MustCompile(`(?i)\bNUMBER\s*\(\s*(\d+)\s*,\s*(\d+)\s*\)`), "DECIMAL($1, $2)"},
	// TIMESTAMP_NTZ / _LTZ / _TZ are mapped for every statement by
	// rewriteTimestampTypes.
	// BINARY → BLOB
	{regexp.MustCompile(`(?i)\bBINARY\b`), "BLOB"},
}

// VARIANT, OBJECT and ARRAY (with an optional structured-type parameter list
// such as OBJECT(a INT) or ARRAY(INT)) are all JSON in DuckDB.
var (
	reAnySegment   = regexp.MustCompile(`(?s).+`)
	reSemiTypeName = regexp.MustCompile(`(?i)\b(?:VARIANT|OBJECT|ARRAY)\b`)
	rePrevWord     = regexp.MustCompile(`(\w+)\s*$`)
)

// notTypePrecedingWords are keywords after which OBJECT / ARRAY / VARIANT is
// a name (table, alias, ...) rather than a column type.
var notTypePrecedingWords = map[string]bool{
	"TABLE": true, "VIEW": true, "EXISTS": true, "SCHEMA": true, "DATABASE": true,
	"FROM": true, "JOIN": true, "INTO": true, "AS": true, "SELECT": true,
	"DISTINCT": true, "WHERE": true, "AND": true, "OR": true, "NOT": true,
	"ON": true, "BY": true, "THEN": true, "ELSE": true, "WHEN": true,
}

// rewriteSemiStructuredTypes rewrites the semi-structured type names in one
// string-free segment of SQL. A name directly after '(', ',' or '.' (or
// before '.') is a column or qualifier, not a type, and is left alone.
func rewriteSemiStructuredTypes(seg string) string {
	var out strings.Builder
	cursor := 0
	for _, m := range reSemiTypeName.FindAllStringIndex(seg, -1) {
		a, b := m[0], m[1]
		if a < cursor {
			continue
		}
		before := strings.TrimRight(seg[:a], " \t\r\n")
		if before == "" || strings.ContainsRune("(,.:", rune(before[len(before)-1])) {
			continue
		}
		if w := rePrevWord.FindStringSubmatch(before); w != nil && notTypePrecedingWords[strings.ToUpper(w[1])] {
			continue
		}
		rest := strings.TrimLeft(seg[b:], " \t\r\n")
		if strings.HasPrefix(rest, ".") {
			continue
		}
		end := b
		if strings.HasPrefix(rest, "(") {
			start := b + (len(seg[b:]) - len(rest))
			depth := 0
			for i := start; i < len(seg); i++ {
				if seg[i] == '(' {
					depth++
				} else if seg[i] == ')' {
					depth--
					if depth == 0 {
						end = i + 1
						break
					}
				}
			}
		}
		out.WriteString(seg[cursor:a])
		out.WriteString("JSON")
		cursor = end
	}
	out.WriteString(seg[cursor:])
	return out.String()
}

// reNumberBare matches bare NUMBER (not followed by parens). Since Go regexp
// lacks negative lookahead, we match NUMBER with optional trailing parens and
// only replace the bare ones.
var reNumberWithContext = regexp.MustCompile(`(?i)\bNUMBER\s*(\()?`)

func rewriteDataTypes(sql string) string {
	// Only apply data type rewrites in DDL-like statements
	upper := strings.ToUpper(strings.TrimSpace(sql))
	if !strings.HasPrefix(upper, "CREATE") && !strings.HasPrefix(upper, "ALTER") {
		return sql
	}
	for _, r := range dataTypeReplacements {
		sql = r.pat.ReplaceAllString(sql, r.repl)
	}
	sql = replaceOutsideStrings(sql, reAnySegment, rewriteSemiStructuredTypes)
	// Handle bare NUMBER (not followed by '(') — must run after NUMBER(p,s) rules
	sql = reNumberWithContext.ReplaceAllStringFunc(sql, func(match string) string {
		if strings.Contains(match, "(") {
			return match // NUMBER( — already handled by earlier rules or pass through
		}
		return "BIGINT"
	})
	return sql
}
