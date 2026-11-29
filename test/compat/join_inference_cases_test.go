package compat_test

import "fmt"

func inferredJoinSQLCases() []deepSQLCase {
	const data = `WITH l AS (SELECT id FROM range(-8,12) t(id) UNION ALL SELECT CAST(NULL AS BIGINT) UNION ALL SELECT 0),
 r AS (SELECT id FROM range(-10,15) t(id) UNION ALL SELECT CAST(NULL AS BIGINT) UNION ALL SELECT 0) `
	var cases []deepSQLCase
	for i, query := range []string{
		`SELECT l.id,r.id FROM (SELECT * FROM l WHERE id<4) l JOIN (SELECT * FROM r WHERE id<10) r ON l.id=r.id+1 ORDER BY l.id,r.id`,
		`SELECT l.id,r.id FROM (SELECT * FROM l WHERE id> -3) l JOIN (SELECT * FROM r WHERE id>= -10) r ON l.id=r.id-1 ORDER BY l.id,r.id`,
		`SELECT l.id,r.id FROM l JOIN (SELECT * FROM r WHERE id<10) r ON l.id=1+r.id WHERE 4>l.id ORDER BY l.id,r.id`,
		`SELECT l.id,r.id FROM l JOIN (SELECT * FROM r WHERE id>= -10 AND id<10) r ON l.id=r.id-2 WHERE l.id>= -3 AND l.id!=2 ORDER BY l.id,r.id`,
		`SELECT l.id,r.id FROM (SELECT * FROM l WHERE id<4) l JOIN (SELECT * FROM r WHERE id<10) r ON l.id+2=r.id+1 ORDER BY l.id,r.id`,
		`SELECT l.id,r.id FROM l JOIN (SELECT * FROM r WHERE id>= -10 AND id<10) r ON l.id=r.id+1 WHERE l.id<=3 OR l.id>=7 ORDER BY l.id,r.id`,
		`SELECT l.id,r.id FROM (SELECT * FROM l WHERE id<4) l LEFT JOIN (SELECT * FROM r WHERE id<10) r ON l.id=r.id+1 ORDER BY l.id NULLS LAST,r.id NULLS LAST`,
		`SELECT l.id,r.id FROM l JOIN (SELECT * FROM r ORDER BY id DESC NULLS LAST LIMIT 5) r ON l.id=r.id WHERE l.id<4 ORDER BY l.id,r.id`,
		`SELECT l.id,r.id FROM l JOIN (SELECT id,row_number() OVER (ORDER BY id NULLS LAST) rn FROM r) r ON l.id=r.id WHERE l.id<4 ORDER BY r.rn,l.id`,
		`SELECT l.id,r.id FROM (SELECT * FROM l WHERE id<4) l JOIN (SELECT * FROM r WHERE id>= -10 AND id<10) r ON l.id=r.id AND l.id+1=r.id+1 ORDER BY l.id,r.id`,
	} {
		cases = append(cases, deepSQLCase{id: fmt.Sprintf("JOIN-INFER-%d", i), sql: data + query})
	}
	cases = append(cases,
		deepSQLCase{id: "JOIN-INFER-UNSIGNED", sql: `SELECT l.id,r.id FROM (SELECT CAST(id AS UBIGINT) id FROM range(10) t(id)) l JOIN (SELECT CAST(id AS UBIGINT) id FROM range(10) t(id)) r ON l.id=r.id+CAST(1 AS UBIGINT) WHERE l.id<CAST(4 AS UBIGINT) ORDER BY l.id`},
		deepSQLCase{id: "JOIN-INFER-MAX", sql: `SELECT l.id,r.id FROM (SELECT CAST(9223372036854775807 AS BIGINT) id) l JOIN (SELECT CAST(9223372036854775806 AS BIGINT) id) r ON l.id=r.id+1 WHERE l.id>=9223372036854775806 ORDER BY l.id`},
		deepSQLCase{id: "JOIN-INFER-OVERFLOW", sql: `SELECT l.id FROM (SELECT CAST(1 AS BIGINT) id) l JOIN (SELECT CAST(9223372036854775807 AS BIGINT) id) r ON l.id=r.id+1 WHERE l.id<100`, expectError: true},
		deepSQLCase{id: "JOIN-INFER-UNDERFLOW", sql: `SELECT l.id FROM (SELECT CAST(1 AS BIGINT) id) l JOIN (SELECT CAST('-9223372036854775808' AS BIGINT) id) r ON l.id=r.id-1 WHERE l.id>0`, expectError: true},
	)
	return cases
}
