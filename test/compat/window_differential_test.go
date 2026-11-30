package compat_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"os/exec"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/steamwo/fssql/pkg/gosql"
)

// All cells, NULLs, metadata and row order are checked. The only numerical
// tolerance is the project's documented FLOAT/DOUBLE bound; exact numerics
// never pass through a floating conversion.
func compareWindowTyped(ours, reference typedResult, ordered bool, expectedError string) error {
	if expectedError != "" || ours.Error != "" || reference.Error != "" {
		return compareTyped(ours, reference, ordered, expectedError)
	}
	if !reflect.DeepEqual(ours.Names, reference.Names) || !reflect.DeepEqual(ours.Types, reference.Types) || len(ours.Rows) != len(reference.Rows) {
		return fmt.Errorf("window result metadata/row count mismatch: fssql names=%v types=%v rows=%d; duckdb names=%v types=%v rows=%d", ours.Names, ours.Types, len(ours.Rows), reference.Names, reference.Types, len(reference.Rows))
	}
	if !ordered {
		return compareTyped(ours, reference, ordered, expectedError)
	}
	for row, cells := range ours.Rows {
		if len(cells) != len(ours.Types) || len(reference.Rows[row]) != len(ours.Types) {
			return fmt.Errorf("window row %d has wrong column count", row)
		}
		for col, actual := range cells {
			expected := reference.Rows[row][col]
			if actual == nil && expected == nil {
				continue
			}
			if actual == nil || expected == nil {
				return fmt.Errorf("window NULL mismatch at row=%d col=%d", row, col)
			}
			if *actual == *expected {
				continue
			}
			if ours.Types[col] == "DOUBLE" || ours.Types[col] == "FLOAT" {
				a, ae := strconv.ParseFloat(*actual, 64)
				b, be := strconv.ParseFloat(*expected, 64)
				epsilon := 1e-12
				if ours.Types[col] == "FLOAT" {
					epsilon = 1e-6
				}
				if ae == nil && be == nil && !math.IsNaN(a) && !math.IsNaN(b) && !math.IsInf(a, 0) && !math.IsInf(b, 0) && math.Abs(a-b) <= epsilon+epsilon*math.Max(math.Abs(a), math.Abs(b)) {
					continue
				}
			}
			return fmt.Errorf("window value mismatch at row=%d col=%d type=%s: fssql=%s duckdb=%s", row, col, ours.Types[col], *actual, *expected)
		}
	}
	return nil
}

func TestDuckDBTypedWindows(t *testing.T) {
	for _, workers := range []int{1, 4} {
		for _, spill := range []int64{2 << 20, 1} {
			t.Run(fmt.Sprintf("workers_%d/spill_%d", workers, spill), func(t *testing.T) {
				runTypedWorkloadConfig(t, "typed_window_workload.json", workers, spill, compareWindowTyped)
			})
		}
	}
}

func TestWindowComparisonRejectsMismatches(t *testing.T) {
	cell := func(s string) *string { return &s }
	for _, tc := range []struct {
		typ   string
		a, b  *string
		match bool
	}{
		{"HUGEINT", cell("9007199254740992"), cell("9007199254740993"), false},
		{"DECIMAL(38,2)", cell("1.00"), cell("1.01"), false},
		{"VARCHAR", nil, cell("NULL"), false},
		{"DOUBLE", cell("nan"), cell("0"), false},
		{"DOUBLE", cell("inf"), cell("-inf"), false},
		{"DOUBLE", cell("1"), cell("1.0000000000001"), true},
		{"DOUBLE", cell("0"), cell("1"), false},
	} {
		a := typedResult{Names: []string{"v"}, Types: []string{tc.typ}, Rows: [][]*string{{tc.a}}}
		b := typedResult{Names: []string{"v"}, Types: []string{tc.typ}, Rows: [][]*string{{tc.b}}}
		if err := compareWindowTyped(a, b, true, ""); (err == nil) != tc.match {
			t.Fatalf("type=%s expected match=%v: %v", tc.typ, tc.match, err)
		}
	}
}

// These are explicit compatibility boundaries, not successful value matches.
// Keep them separate from the supported-signature matrix and its pass count.
func TestDuckDBWindowBoundaries(t *testing.T) {
	if os.Getenv("FSSQL_REQUIRE_DUCKDB") != "1" {
		t.Skip("set FSSQL_REQUIRE_DUCKDB=1 in the acceptance gate")
	}
	cases := []struct{ name, expr, rejection string }{
		{"rank_frame", "RANK() OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)", "RANK frame is not supported"},
		{"range", "SUM(id) OVER (ORDER BY id RANGE BETWEEN 2 PRECEDING AND CURRENT ROW)", "only the ROWS frame is supported"},
		{"groups", "SUM(id) OVER (ORDER BY id GROUPS BETWEEN 2 PRECEDING AND CURRENT ROW)", "only the ROWS frame is supported"},
		{"following", "SUM(id) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING)", "N PRECEDING AND CURRENT ROW only"},
		{"unbounded_current", "SUM(id) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)", "1 PRECEDING end only"},
		{"distinct", "SUM(DISTINCT id) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)", "DISTINCT window functions are not supported"},
		{"count_expr", "COUNT(id) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)", "COUNT(*) only"},
		{"avg", "AVG(id) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)", "window function avg is not supported"},
		{"implicit_frame", "SUM(id) OVER (ORDER BY id)", "without explicit frame supports OVER () only"},
	}
	request := duckDBRequest{Typed: true, Threads: 1}
	for _, c := range cases {
		request.Queries = append(request.Queries, "SELECT "+c.expr+" AS v FROM range(4) t(id) ORDER BY id")
	}
	const intermediate = `WITH t AS (SELECT id, CASE WHEN id % 3 = 0
		THEN CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))
		ELSE CAST(0 AS DECIMAL(38,0)) END AS x FROM range(19) r(id))
		SELECT id,SUM(x) OVER (PARTITION BY id%2 ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS total FROM t ORDER BY id`
	request.Queries = append(request.Queries, intermediate)
	payload, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(duckDBPython(), "duckdb_runner.py")
	cmd.Stdin = bytes.NewReader(payload)
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("DuckDB boundary reference: %v: %s", err, output)
	}
	var reference struct {
		Version string        `json:"duckdb_version"`
		Results []typedResult `json:"results"`
	}
	if err := json.Unmarshal(output, &reference); err != nil {
		t.Fatal(err)
	}
	if reference.Version != loadDeviationRegistry(t).Reference.Version || len(reference.Results) != len(request.Queries) {
		t.Fatalf("invalid DuckDB boundary response: version=%s results=%d", reference.Version, len(reference.Results))
	}
	db, err := gosql.OpenSQLDB(gosql.Config{TempDir: t.TempDir(), ManifestDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	resetDiffEvidence(t)
	for i, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ours := queryTyped(context.Background(), db, request.Queries[i])
			duck := reference.Results[i]
			verified := duck.Error == "" && strings.HasPrefix(ours.Error, "sql parser ") && strings.Contains(ours.Error, c.rejection)
			recordDiffEvidence(t, diffEvidence{Suite: "window-unsupported", Case: c.name, SQL: request.Queries[i], Capability: "UNSUPPORTED", FSSQLTyped: &ours, DuckDBTyped: &duck, Match: verified})
			if !verified {
				t.Fatalf("unsupported boundary changed: fssql=%s duckdb=%s", ours.Error, duck.Error)
			}
		})
	}
	t.Run("duckdb_intermediate_overflow_difference", func(t *testing.T) {
		ours := queryTyped(context.Background(), db, intermediate)
		duck := reference.Results[len(cases)]
		// Every three-row frame contains at most one maximum DECIMAL value.
		// DuckDB 2.0.0 nevertheless overflows while building its segment tree.
		if ours.Error != "" || len(ours.Rows) != 19 || duck.ErrorCategory != "overflow" {
			t.Fatalf("intermediate overflow boundary changed: fssql=%s rows=%d duckdb=%s category=%s", ours.Error, len(ours.Rows), duck.Error, duck.ErrorCategory)
		}
		for row, cells := range ours.Rows {
			want := "99999999999999999999999999999999999999"
			if row == 1 {
				want = "0"
			}
			if len(cells) != 2 || cells[0] == nil || *cells[0] != strconv.Itoa(row) || cells[1] == nil || *cells[1] != want {
				t.Fatalf("invalid fitting frame at row %d: %v", row, cells)
			}
		}
		recordDiffEvidence(t, diffEvidence{Suite: "window-known-difference", Case: "DECIMAL-INTERMEDIATE-OVERFLOW", SQL: intermediate, Capability: "KNOWN_DIFFERENCE", FSSQLTyped: &ours, DuckDBTyped: &duck, Match: false})
		t.Log("KNOWN_DIFFERENCE: fssql checks each frame's DECIMAL range; DuckDB 2.0.0 can overflow on segment-tree intermediates even when every frame fits")
	})
}
