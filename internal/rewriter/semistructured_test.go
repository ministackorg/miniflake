package rewriter

import (
	"strings"
	"testing"
)

// #42: bracket access, string casts, TO_VARIANT / IS_ARRAY / IS_OBJECT.
func TestSemiStructuredRewrites(t *testing.T) {
	jsonStr := func(x string) string {
		return "(CASE WHEN typeof(" + x + ") = 'JSON' THEN CAST(json_extract_string(CAST(" + x +
			" AS JSON), '$') AS STRING) ELSE CAST(" + x + " AS STRING) END)"
	}
	tests := []struct{ name, in, want string }{
		{"subscript then cast", "SELECT cat[0]::STRING FROM t", "SELECT CAST((cat->>0) AS STRING) FROM t"},
		{"subscript on function", "SELECT PARSE_JSON('[\"x\"]')[0]", "SELECT (CAST('[\"x\"]' AS JSON)->>0)"},
		{"subscript on to_variant", "SELECT TO_VARIANT(t.tags)[1] FROM t", "SELECT (to_json(t.tags)->>1) FROM t"},
		{"subscript chain", "SELECT c['a']['b'][1] FROM t", "SELECT (((c->'a')->'b')->>1) FROM t"},
		{"qualified subscript", "SELECT t.c[2] FROM t", "SELECT (t.c->>2) FROM t"},
		{"subscript in literal untouched", "SELECT 'a[0]'", "SELECT 'a[0]'"},
		{"list literal untouched", "SELECT [1, 2]", "SELECT [1, 2]"},
		{"colon path with index", "SELECT v:a.b[1]::INT FROM t", "SELECT CAST(v->>'a'->>'b'->>1 AS INT) FROM t"},
		{"qualified colon path", "SELECT f.value:name FROM t", "SELECT f.value->>'name' FROM t"},
		{"variant to string", "SELECT f.value::STRING FROM t", "SELECT " + jsonStr("f.value") + " FROM t"},
		{"cast as string", "SELECT CAST(v AS STRING) FROM t", "SELECT " + jsonStr("v") + " FROM t"},
		{"string cast keeps length", "SELECT v::VARCHAR(5) FROM t",
			"SELECT (CASE WHEN typeof(v) = 'JSON' THEN CAST(json_extract_string(CAST(v AS JSON), '$') AS VARCHAR(5)) ELSE CAST(v AS VARCHAR(5)) END) FROM t"},
		{"non-string cast untouched", "SELECT v::INT, CAST(v AS DATE) FROM t", "SELECT v::INT, CAST(v AS DATE) FROM t"},
		{"chained cast", "SELECT v::JSON::STRING", "SELECT " + jsonStr("v::JSON")},
		{"to_variant", "SELECT TO_VARIANT(site) FROM t", "SELECT to_json(site) FROM t"},
		{"is_array", "SELECT IS_ARRAY(v) FROM t",
			"SELECT (json_type((CASE WHEN typeof(v) = 'VARCHAR' THEN (CASE WHEN json_valid(v) THEN CAST(v AS JSON) ELSE to_json(v) END) ELSE to_json(v) END)) = 'ARRAY') FROM t"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, _ := Rewrite(tc.in)
			if got != tc.want {
				t.Errorf("Rewrite(%q)\n  got:  %q\n  want: %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestFlattenRewrite(t *testing.T) {
	tests := []struct {
		name, in   string
		contains   []string
		notContain []string
	}{
		{name: "lateral", in: "SELECT f.value FROM t, LATERAL FLATTEN(input => t.arr) AS f",
			contains: []string{"FROM t, LATERAL (SELECT ", "json_each(s.j) e ON json_type(s.j) IN ('ARRAY', 'OBJECT')", ") AS f", " JOIN json_each"}},
		{name: "table form", in: "SELECT * FROM TABLE(FLATTEN(input => col)) f",
			contains: []string{"FROM (SELECT ", ") f"}, notContain: []string{"TABLE(", "FLATTEN"}},
		{name: "positional", in: "SELECT * FROM TABLE(FLATTEN(col))",
			contains: []string{"to_json(col)"}, notContain: []string{"FLATTEN"}},
		{name: "outer", in: "SELECT f.value FROM t, LATERAL FLATTEN(input => t.arr, OUTER => TRUE) f",
			contains: []string{"LEFT JOIN json_each(s.j)"}, notContain: []string{"OUTER =>"}},
		{name: "nested input", in: "SELECT f.value FROM t, LATERAL FLATTEN(input => TO_VARIANT(t.tags), outer => true) f",
			contains: []string{"to_json(to_json(t.tags))", "LEFT JOIN"}, notContain: []string{"FLATTEN"}},
		{name: "path", in: "SELECT * FROM t, LATERAL FLATTEN(input => t.v, path => 'a.b') f",
			contains: []string{"json_extract(", "'$.a.b'", "'a.b' || substr(e.fullkey, 2)"}},
		{name: "recursive", in: "SELECT * FROM TABLE(FLATTEN(input => v, recursive => TRUE))",
			contains: []string{"json_tree(s.j)", "e.fullkey <> '$'", "json_extract(s.j, e.path) AS \"THIS\""}},
		{name: "mode", in: "SELECT * FROM TABLE(FLATTEN(input => v, mode => 'array'))",
			contains: []string{"IN ('ARRAY')"}},
		{name: "columns", in: "SELECT * FROM TABLE(FLATTEN(v))",
			contains: []string{`AS "SEQ"`, `AS "KEY"`, `AS "PATH"`, `AS "INDEX"`, `AS "VALUE"`, `AS "THIS"`}},
		{name: "non-constant outer left alone", in: "SELECT * FROM TABLE(FLATTEN(input => v, outer => x))",
			contains: []string{"FLATTEN("}},
		{name: "in string literal", in: "SELECT 'LATERAL FLATTEN(input => x) f'",
			contains: []string{"'LATERAL FLATTEN(input => x) f'"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, _ := Rewrite(tc.in)
			for _, c := range tc.contains {
				if !strings.Contains(got, c) {
					t.Errorf("Rewrite(%q) = %q, missing %q", tc.in, got, c)
				}
			}
			for _, c := range tc.notContain {
				if strings.Contains(got, c) {
					t.Errorf("Rewrite(%q) = %q, should not contain %q", tc.in, got, c)
				}
			}
		})
	}
}
