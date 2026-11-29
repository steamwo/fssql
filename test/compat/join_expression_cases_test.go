package compat_test

import "fmt"

// Compare multiplicity, NULL extension and hidden-column layouts with DuckDB.
// Both sides intentionally contain duplicate keys, NULLs and unmatched rows.
func expressionJoinSQLCases() []deepSQLCase {
	const data = `WITH l AS (
 SELECT CAST(0 AS BIGINT) id, 1 g UNION ALL SELECT 0,1
 UNION ALL SELECT 1,2 UNION ALL SELECT 3,2 UNION ALL SELECT NULL,3
 ), r AS (
 SELECT CAST(-1 AS BIGINT) id, 1 g UNION ALL SELECT -1,1
 UNION ALL SELECT 0,2 UNION ALL SELECT 2,2 UNION ALL SELECT NULL,3
 UNION ALL SELECT 7,9
 ) `
	var cases []deepSQLCase
	for i, join := range []string{"JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN", "SEMI JOIN", "ANTI JOIN"} {
		for j, condition := range []string{"l.id=r.id+1", "l.id+1=r.id+2", "CAST(l.id AS INTEGER)=r.id+1", "r.id+1=l.id AND l.g=r.g", "l.id=r.id+1 AND r.g<3"} {
			projection, order := "l.id,l.g,r.id,r.g", "l.id NULLS LAST,l.g,r.id NULLS LAST,r.g"
			if join == "SEMI JOIN" || join == "ANTI JOIN" {
				projection, order = "l.id,l.g", "l.id NULLS LAST,l.g"
			}
			cases = append(cases, deepSQLCase{id: fmt.Sprintf("JOIN-EXPR-%d-%d", i, j), sql: data + " SELECT " + projection + " FROM l " + join + " r ON " + condition + " ORDER BY " + order})
		}
	}
	for i, tail := range []string{
		`SELECT l.id,l.g,r.id,r.g FROM l JOIN r ON l.id=r.id+1 WHERE l.id<3 AND r.g=1 ORDER BY l.id,l.g,r.id,r.g`,
		`SELECT d.x,d.y FROM (SELECT r.g x,l.id y FROM l JOIN r ON l.id=r.id+1) d WHERE d.x=1 AND d.y<3 ORDER BY d.x,d.y`,
		`SELECT l.id,r.id FROM l LEFT JOIN r ON l.id=r.id+1 WHERE r.id IS NULL ORDER BY l.id NULLS LAST,r.id NULLS LAST`,
		`SELECT d.id,d.rn FROM (SELECT l.id,row_number() OVER (ORDER BY l.id,l.g,r.id,r.g) rn FROM l JOIN r ON l.id=r.id+1) d WHERE d.id=1 ORDER BY d.rn`,
		`SELECT d.id FROM (SELECT l.id FROM l JOIN r ON l.id=r.id+1 ORDER BY l.id LIMIT 2) d WHERE d.id=1 ORDER BY d.id`,
		`SELECT l.id,r.id FROM l FULL JOIN (SELECT * FROM r WHERE FALSE) r ON l.id+1=r.id+2 ORDER BY l.id NULLS LAST,l.g`,
	} {
		cases = append(cases, deepSQLCase{id: fmt.Sprintf("JOIN-FILTER-%d", i), sql: data + tail})
	}
	cases = append(cases, deepSQLCase{id: "JOIN-EXPR-OVERFLOW", sql: `SELECT l.id FROM (SELECT CAST(1 AS BIGINT) id) l JOIN (SELECT CAST('9223372036854775807' AS BIGINT) id) r ON l.id=r.id+1`, expectError: true})
	return cases
}
