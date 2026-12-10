package rewriter

import (
	"regexp"
	"strings"
)

// Semi-structured data (#42): FLATTEN, IS_ARRAY / IS_OBJECT, TO_VARIANT,
// bracket element access on any expression, and VARIANT → string casts.
//
// VARIANT, OBJECT and ARRAY values are DuckDB JSON. Native DuckDB lists and
// structs (ARRAY_CONSTRUCT, OBJECT_CONSTRUCT, ARRAY_AGG) are turned into
// JSON with to_json where a VARIANT is expected.

// ---------------------------------------------------------------------------
// Scanning helpers
// ---------------------------------------------------------------------------

// literalStarts maps every byte inside a single-quoted string literal or a
// double-quoted identifier (quotes included) to the index of its opening
// quote; every other byte maps to -1.
func literalStarts(sql string) []int {
	starts := make([]int, len(sql))
	for i := range starts {
		starts[i] = -1
	}
	for i := 0; i < len(sql); i++ {
		q := sql[i]
		if q != '\'' && q != '"' {
			continue
		}
		j := i + 1
		for j < len(sql) {
			if sql[j] == q {
				if j+1 < len(sql) && sql[j+1] == q {
					j += 2
					continue
				}
				break
			}
			j++
		}
		if j >= len(sql) {
			j = len(sql) - 1
		}
		for k := i; k <= j; k++ {
			starts[k] = i
		}
		i = j
	}
	return starts
}

func isIdentByte(c byte) bool {
	return c == '_' || c == '$' || c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z'
}

// typedLiteralKeywords may prefix a string literal (DATE '2020-01-01'); the
// keyword and the literal form one operand.
var typedLiteralKeywords = map[string]bool{
	"DATE": true, "TIME": true, "TIMESTAMP": true, "TIMESTAMPTZ": true, "INTERVAL": true, "JSON": true,
}

// operandStart returns where the postfix operand that ends at end begins:
// the expression a `::` cast or a `[n]` subscript applies to. It covers
// identifiers and qualified names (t.col, "Quoted".col), literals, function
// calls, parenthesized expressions, and chains of those with [..] and ::type.
// It returns end when there is no operand.
func operandStart(sql string, lits []int, end int) int {
	i := end
	for i > 0 && sql[i-1] == ' ' {
		i--
	}
	start := end
	for i > 0 {
		c := sql[i-1]
		switch {
		case lits[i-1] >= 0:
			i = lits[i-1]
			// A typed literal keyword before it belongs to the operand.
			k := i
			for k > 0 && sql[k-1] == ' ' {
				k--
			}
			w := k
			for w > 0 && isIdentByte(sql[w-1]) {
				w--
			}
			if w < k && typedLiteralKeywords[strings.ToUpper(sql[w:k])] {
				i = w
			}
		case c == ')':
			open := matchingOpen(sql, lits, i-1)
			if open < 0 {
				return start
			}
			i = open
			// A function name directly before '(' is part of the call.
			for i > 0 && lits[i-1] < 0 && isIdentByte(sql[i-1]) {
				i--
			}
		case c == ']':
			open := matchingOpen(sql, lits, i-1)
			if open < 0 {
				return start
			}
			i = open
			// A subscript applies to the operand right before it; with
			// nothing there it is a list literal.
			if i > 0 && lits[i-1] < 0 && (isIdentByte(sql[i-1]) || sql[i-1] == ')' || sql[i-1] == ']') ||
				i > 0 && lits[i-1] >= 0 {
				start = i
				continue
			}
		case isIdentByte(c):
			for i > 0 && lits[i-1] < 0 && isIdentByte(sql[i-1]) {
				i--
			}
		default:
			return start
		}
		start = i
		// Continue through a qualifier dot or a :: cast.
		switch {
		case i > 0 && sql[i-1] == '.':
			i--
		case i > 1 && sql[i-1] == ':' && sql[i-2] == ':':
			i -= 2
			for i > 0 && sql[i-1] == ' ' {
				i--
			}
		default:
			return start
		}
	}
	return start
}

// matchingOpen returns the index of the '(' or '[' that matches the closer at
// close, skipping literals; -1 if unbalanced.
func matchingOpen(sql string, lits []int, close int) int {
	depth := 0
	for i := close; i >= 0; i-- {
		if lits[i] >= 0 {
			i = lits[i]
			continue
		}
		switch sql[i] {
		case ')', ']':
			depth++
		case '(', '[':
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

// ---------------------------------------------------------------------------
// Bracket element access: expr[n]
// ---------------------------------------------------------------------------

var reSubscript = regexp.MustCompile(`^\[\s*(\d+|'(?:[^']|'')*')\s*\]`)

// rewriteSubscripts turns expr[n] and expr['key'] (and chains such as
// expr[n]['k']) into ((expr->n)->>'k'). The operand can be a column, a function call such as
// PARSE_JSON(s) or TO_VARIANT(c), or a parenthesized expression. The result
// is parenthesized so a following ::type applies to the element, not to the
// index.
func rewriteSubscripts(sql string) string {
	for pos := 0; pos < len(sql); pos++ {
		if sql[pos] != '[' {
			continue
		}
		lits := literalStarts(sql)
		if lits[pos] >= 0 || pos == 0 {
			continue
		}
		prev := sql[pos-1]
		if !(isIdentByte(prev) || prev == ')' || prev == ']' || prev == '"') {
			continue
		}
		var idx []string
		end := pos
		for {
			m := reSubscript.FindStringSubmatch(sql[end:])
			if m == nil {
				break
			}
			idx = append(idx, m[1])
			end += len(m[0])
		}
		if len(idx) == 0 {
			continue
		}
		start := operandStart(sql, lits, pos)
		if start == pos {
			continue
		}
		operand := sql[start:pos]
		// Array type names in DDL (INTEGER[3]) are not element access.
		if typeNameBeforeSubscript(operand) {
			continue
		}
		// DuckDB does not associate a mixed -> / ->> chain to the left, so
		// every step is parenthesized: ((x->'a')->>0).
		repl := operand
		for i, n := range idx {
			op := "->"
			if i == len(idx)-1 {
				op = "->>"
			}
			repl = "(" + repl + op + n + ")"
		}
		sql = sql[:start] + repl + sql[end:]
		pos = start + len(repl) - 1
	}
	return sql
}

var reTypeNameOperand = regexp.MustCompile(`(?i)^(INT|INTEGER|BIGINT|SMALLINT|TINYINT|DOUBLE|FLOAT|VARCHAR|TEXT|BOOLEAN|DATE|TIMESTAMP|DECIMAL|JSON)$`)

func typeNameBeforeSubscript(operand string) bool {
	return reTypeNameOperand.MatchString(strings.TrimSpace(operand))
}

// ---------------------------------------------------------------------------
// VARIANT → string casts
// ---------------------------------------------------------------------------

// stringTypePattern matches the Snowflake string type names (with an
// optional length) as the target of a cast.
const stringTypePattern = `(?:VARCHAR|STRING|TEXT|CHAR|CHARACTER|NVARCHAR|NVARCHAR2|NCHAR)\b(?:\s*\(\s*\d+\s*\))?`

var (
	reStringCastOp = regexp.MustCompile(`(?i)^::\s*` + stringTypePattern)
	reCastAsString = regexp.MustCompile(`(?is)^(.*)\s+AS\s+(` + stringTypePattern + `)$`)
	reCastCall     = regexp.MustCompile(`(?i)\bCAST\s*\(`)
	reTextAccess   = regexp.MustCompile(`^\(?[\w."]+(?:->>?(?:\d+|'(?:[^']|'')*'))*->>(?:\d+|'(?:[^']|'')*')\)?$`)
)

// stringCast casts x to the string type t. A JSON value (VARIANT, OBJECT,
// ARRAY, FLATTEN's VALUE) is cast as Snowflake does: a string loses its JSON
// quotes, JSON null is NULL, anything else is its JSON text. DuckDB folds
// typeof(x) when binding, so only one branch remains.
func stringCast(x, t string) string {
	if reTextAccess.MatchString(x) {
		// col->>'key' / (col->>0) is already text.
		return "CAST(" + x + " AS " + t + ")"
	}
	return "(CASE WHEN typeof(" + x + ") = 'JSON' THEN CAST(json_extract_string(CAST(" + x +
		" AS JSON), '$') AS " + t + ") ELSE CAST(" + x + " AS " + t + ") END)"
}

// rewriteStringCasts rewrites expr::STRING (and the other string types) and
// CAST(expr AS STRING) with stringCast. Without it DuckDB casts the JSON
// string "a" to the VARCHAR '"a"'.
func rewriteStringCasts(sql string) string {
	// CAST(expr AS TYPE), right to left so nested casts are rewritten first
	// and earlier positions stay valid. This runs before the :: pass, whose
	// output is made of CASTs.
	locs := reCastCall.FindAllStringIndex(sql, -1)
	for i := len(locs) - 1; i >= 0; i-- {
		start := locs[i][0]
		if lits := literalStarts(sql); lits[start] >= 0 || (start > 0 && isIdentByte(sql[start-1])) {
			continue
		}
		open := locs[i][1] - 1
		args, closeIdx := extractFuncArgs(sql, open)
		if closeIdx < 0 || len(args) != 1 {
			continue
		}
		m := reCastAsString.FindStringSubmatch(args[0])
		if m == nil {
			continue
		}
		sql = sql[:start] + stringCast(strings.TrimSpace(m[1]), m[2]) + sql[closeIdx+1:]
	}
	// expr::TYPE, left to right: a chained cast's operand is the earlier one.
	for pos := 0; pos+1 < len(sql); pos++ {
		if sql[pos] != ':' || sql[pos+1] != ':' {
			continue
		}
		lits := literalStarts(sql)
		if lits[pos] >= 0 {
			continue
		}
		m := reStringCastOp.FindString(sql[pos:])
		if m == "" {
			continue
		}
		start := operandStart(sql, lits, pos)
		if start == pos {
			continue
		}
		operand := strings.TrimSpace(sql[start:pos])
		typ := strings.TrimSpace(strings.TrimLeft(m, ":"))
		repl := stringCast(operand, typ)
		sql = sql[:start] + repl + sql[pos+len(m):]
		pos = start + len(repl) - 1
	}
	return sql
}

// ---------------------------------------------------------------------------
// TO_VARIANT, IS_ARRAY, IS_OBJECT
// ---------------------------------------------------------------------------

// asVariant converts x to JSON for a function that takes a VARIANT. Text
// that is valid JSON is parsed: MiniFlake's col:path access yields the
// element as JSON text, which Snowflake would hand over as a VARIANT. Other
// text becomes a JSON string, and lists and structs their JSON form.
func asVariant(x string) string {
	return "(CASE WHEN typeof(" + x + ") = 'VARCHAR' THEN (CASE WHEN json_valid(" + x + ") THEN CAST(" + x +
		" AS JSON) ELSE to_json(" + x + ") END) ELSE to_json(" + x + ") END)"
}

func rewriteVariantFunctions(sql string) string {
	// TO_VARIANT(x): a VARCHAR becomes a JSON string, as in Snowflake.
	sql = replaceFuncCall(sql, "TO_VARIANT", func(args []string) string {
		if len(args) != 1 {
			return "TO_VARIANT__(" + strings.Join(args, ", ") + ")"
		}
		return "to_json(" + args[0] + ")"
	})
	for _, f := range []struct{ name, jsonType string }{{"IS_ARRAY", "ARRAY"}, {"IS_OBJECT", "OBJECT"}} {
		sql = replaceFuncCall(sql, f.name, func(args []string) string {
			if len(args) != 1 {
				return f.name + "__(" + strings.Join(args, ", ") + ")"
			}
			// JSON null and scalars are FALSE; SQL NULL stays NULL.
			return "(json_type(" + asVariant(args[0]) + ") = '" + f.jsonType + "')"
		})
	}
	// Wrong-arity calls were renamed so the loop above terminates; restore
	// them for DuckDB to report.
	for _, n := range []string{"TO_VARIANT", "IS_ARRAY", "IS_OBJECT"} {
		sql = strings.ReplaceAll(sql, n+"__(", n+"(")
	}
	return sql
}

// ---------------------------------------------------------------------------
// FLATTEN
// ---------------------------------------------------------------------------

var (
	reFlattenCall    = regexp.MustCompile(`(?i)\bFLATTEN\s*\(`)
	reTablePrefix    = regexp.MustCompile(`(?i)\bTABLE\s*\(\s*$`)
	reLateralPrefix  = regexp.MustCompile(`(?i)\bLATERAL\s+$`)
	reNamedArg       = regexp.MustCompile(`(?is)^(INPUT|PATH|OUTER|RECURSIVE|MODE)\s*=>\s*(.+)$`)
	reStringLiteral  = regexp.MustCompile(`^'((?:[^']|'')*)'$`)
	flattenPositions = []string{"INPUT", "PATH", "OUTER", "RECURSIVE", "MODE"}
)

// rewriteFlatten translates TABLE(FLATTEN(...)) and LATERAL FLATTEN(...) into
// a lateral subquery over DuckDB's json_each / json_tree with Snowflake's
// output columns SEQ, KEY, PATH, INDEX, VALUE and THIS. Arguments may be
// named (INPUT => x, OUTER => TRUE, ...) or positional. SEQ is NULL: a
// lateral subquery cannot number the input rows.
func rewriteFlatten(sql string) string {
	searchFrom := 0
	for {
		loc := reFlattenCall.FindStringIndex(sql[searchFrom:])
		if loc == nil {
			return sql
		}
		callStart, open := searchFrom+loc[0], searchFrom+loc[1]-1
		searchFrom = open
		if literalStarts(sql)[callStart] >= 0 {
			continue
		}
		args, closeIdx := extractFuncArgs(sql, open)
		if closeIdx < 0 {
			continue
		}
		sub, ok := flattenSubquery(args)
		if !ok {
			continue
		}
		before := sql[:callStart]
		if m := reTablePrefix.FindStringIndex(before); m != nil {
			// TABLE(FLATTEN(...)) → (subquery); the TABLE( paren must close
			// right after FLATTEN's.
			rest := strings.TrimLeft(sql[closeIdx+1:], " \t\r\n")
			if !strings.HasPrefix(rest, ")") {
				continue
			}
			after := len(sql) - len(rest) + 1
			sql = sql[:m[0]] + sub + sql[after:]
			searchFrom = m[0] + len(sub)
			continue
		}
		if reLateralPrefix.MatchString(before) {
			sql = sql[:callStart] + sub + sql[closeIdx+1:]
			searchFrom = callStart + len(sub)
		}
	}
}

func flattenSubquery(args []string) (string, bool) {
	named := map[string]string{}
	for i, a := range args {
		if m := reNamedArg.FindStringSubmatch(a); m != nil {
			named[strings.ToUpper(m[1])] = strings.TrimSpace(m[2])
		} else if i < len(flattenPositions) {
			named[flattenPositions[i]] = a
		} else {
			return "", false
		}
	}
	input, ok := named["INPUT"]
	if !ok || input == "" {
		return "", false
	}
	outer, ok1 := boolArg(named["OUTER"])
	recursive, ok2 := boolArg(named["RECURSIVE"])
	if !ok1 || !ok2 {
		return "", false
	}
	mode := "BOTH"
	if v, ok := named["MODE"]; ok {
		m := reStringLiteral.FindStringSubmatch(v)
		if m == nil {
			return "", false
		}
		mode = strings.ToUpper(m[1])
		if mode != "BOTH" && mode != "ARRAY" && mode != "OBJECT" {
			return "", false
		}
	}
	path := ""
	if v, ok := named["PATH"]; ok {
		m := reStringLiteral.FindStringSubmatch(v)
		if m == nil {
			return "", false
		}
		path = strings.ReplaceAll(m[1], "''", "'")
	}

	j := asVariant(input)
	if path != "" {
		jp := "$." + path
		if strings.HasPrefix(path, "[") {
			jp = "$" + path
		}
		j = "json_extract(" + j + ", " + quoteLiteral(jp) + ")"
	}

	// Which containers are expanded.
	var types string
	switch mode {
	case "ARRAY":
		types = "('ARRAY')"
	case "OBJECT":
		types = "('OBJECT')"
	default:
		types = "('ARRAY', 'OBJECT')"
	}
	cond := "json_type(s.j) IN " + types
	fn, this := "json_each", "s.j"
	if recursive {
		fn, this = "json_tree", "json_extract(s.j, e.path)"
		cond += " AND e.fullkey <> '$'"
		// Only descend through containers of the requested kind: an array
		// element's parent path ends in ']', an object member's in a key.
		switch mode {
		case "ARRAY":
			cond += " AND e.path NOT LIKE '%.%'"
		case "OBJECT":
			cond += " AND e.path NOT LIKE '%[%'"
		}
	}
	join := "JOIN"
	if outer {
		// One row of NULLs when nothing is expanded.
		join = "LEFT JOIN"
	}
	// fullkey is $[0] / $.key / $.a[1].b; Snowflake's PATH is [0] / key /
	// a[1].b, prefixed with the PATH argument.
	rel := "substr(e.fullkey, 2)"
	pathExpr := "CASE WHEN left(" + rel + ", 1) = '.' THEN substr(" + rel + ", 2) ELSE " + rel + " END"
	if path != "" {
		pathExpr = quoteLiteral(path) + " || " + rel
	}
	isElem := "e.fullkey LIKE '%]'"
	return "(SELECT CAST(NULL AS BIGINT) AS \"SEQ\", " +
		"CASE WHEN " + isElem + " THEN NULL ELSE e.key END AS \"KEY\", " +
		pathExpr + " AS \"PATH\", " +
		"CASE WHEN " + isElem + " THEN CAST(e.key AS BIGINT) END AS \"INDEX\", " +
		"e.value AS \"VALUE\", " +
		this + " AS \"THIS\" " +
		"FROM (SELECT " + j + " AS j) s " + join + " " + fn + "(s.j) e ON " + cond +
		" ORDER BY e.id)", true
}

func boolArg(v string) (val, ok bool) {
	switch strings.ToUpper(strings.TrimSpace(v)) {
	case "":
		return false, true
	case "TRUE":
		return true, true
	case "FALSE":
		return false, true
	}
	return false, false
}

func quoteLiteral(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}
