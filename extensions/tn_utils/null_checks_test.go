package tn_utils

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/trufnetwork/kwil-db/node/engine/parse"
)

// In the statements of an action, AND and OR give NULL as soon as one side is
// NULL. So TRUE OR NULL is NULL, unlike in PostgreSQL, and an if on NULL does
// not run its block. The SQL queries of an action follow PostgreSQL.
//
// The tests below find every condition in the migrations that holds an IS test
// but can be NULL, where it decides if the action ends with ERROR or RETURN, or
// is stored in a variable or returned.

// nullCheck names a condition by its action and its text with the whitespace
// collapsed, so edits around the condition do not change its name.
type nullCheck struct {
	action    string
	condition string
}

// reviewedNullChecks lists the conditions that may stay as they are. The comment above
// an entry says why its action is right when the condition is NULL.
var reviewedNullChecks = []nullCheck{
	// The fee transfer refuses a NULL amount.
	{"create_streams", "$stream_ids IS NULL OR array_length($stream_ids) IS NULL OR array_length($stream_ids) = 0"},
	// NULL is the default for every stream.
	{"create_streams", "$allow_zeros IS NOT NULL AND array_length($allow_zeros) != array_length($stream_ids)"},
	// NULL arrays hold no records to insert.
	{"insert_records", "$num_records IS NULL OR $num_records = 0"},
	// The event_time column is NOT NULL.
	{"truflation_insert_records", "$num_records IS NULL OR $num_records = 0"},

	// A range that is open on one side has no order to check.
	{"get_record_composed", "$from IS NOT NULL AND $to IS NOT NULL AND $from > $to"},
	{"get_index_composed", "$from IS NOT NULL AND $to IS NOT NULL AND $from > $to"},
	{"truflation_get_record_composed", "$from IS NOT NULL AND $to IS NOT NULL AND $from > $to"},
	{"truflation_get_index_composed", "$from IS NOT NULL AND $to IS NOT NULL AND $from > $to"},

	// $found_metadata, $found and @caller are never NULL.
	{"get_base_value", "!$found_metadata OR $effective_base_time IS NULL"},
	{"truflation_get_base_value", "!$found_metadata OR $effective_base_time IS NULL"},
	{"price_above_threshold", "NOT $found OR $value IS NULL"},
	{"price_below_threshold", "NOT $found OR $value IS NULL"},
	{"value_in_range", "NOT $found OR $value IS NULL"},
	{"value_equals", "NOT $found OR $value IS NULL"},
	{"ob_get_or_create_participant", "@caller IS NULL OR length(@caller) != 42 OR substring(LOWER(@caller), 1, 2) != '0x'"},

	// GREATEST ignores NULL, so the batch size is 1.
	{"auto_digest", "$expected_records_per_stream IS NULL OR $expected_records_per_stream < 1"},
	// NULL sets no maximum fee.
	{"request_attestation", "$max_fee IS NOT NULL AND $max_fee > 0::NUMERIC(78, 0)"},
	// An event may have no fee recipient.
	{"record_transaction_event", "$fee_recipient IS NOT NULL AND $fee_recipient != ''"},

	// NULL matches no row, so the result is empty.
	{"list_transaction_fees", "$wallet IS NULL OR trim($wallet) = ''"},
	{"get_transaction_streams", "$tx_id IS NULL OR trim($tx_id) = ''"},
	{"get_transaction_records", "$tx_id IS NULL OR trim($tx_id) = ''"},
	{"get_transaction_taxonomies", "$tx_id IS NULL OR trim($tx_id) = ''"},
	{"get_transaction_metadata", "$tx_id IS NULL OR trim($tx_id) = ''"},
	{"get_transaction_attestation", "$tx_id IS NULL OR trim($tx_id) = ''"},
	// The result is NULL with and without the if.
	{"ob_get_participant_id", "$wallet_address IS NULL OR length($wallet_address) != 42 OR substring(LOWER($wallet_address), 1, 2) != '0x'"},
	// An empty array gives NULL, which the callers treat as empty.
	{"helper_lowercase_array", "$input_array IS NULL OR array_length($input_array) = 0"},

	// The node always passes a height and a limit.
	{"sample_all_active_lp_rewards", "$block IS NULL OR $block <= 0"},
	{"sample_all_active_lp_rewards", "$market_limit IS NULL OR $market_limit <= 0"},
	// The action only reads the ids of active markets.
	{"get_active_markets_for_sampling", "$limit IS NULL OR $limit < 1"},

	// The columns are NOT NULL.
	{"update_settlement_config", "$schedule IS NULL OR $schedule = ''"},
	{"update_settlement_config", "$max_markets_per_run IS NULL OR $max_markets_per_run < 1 OR $max_markets_per_run > 1000"},
	{"update_settlement_config", "$retry_attempts IS NULL OR $retry_attempts < 1 OR $retry_attempts > 10"},
	{"update_lp_rewards_config", "$sampling_interval_blocks IS NULL OR $sampling_interval_blocks < 1"},
	{"update_lp_rewards_config", "$max_markets_per_run IS NULL OR $max_markets_per_run < 1 OR $max_markets_per_run > 1000"},

	// $effective_enable_cache comes from COALESCE and is never NULL.
	{"get_record_composed", "$effective_enable_cache AND $frozen_at IS NULL"},
	{"get_last_record_composed", "$effective_enable_cache AND $frozen_at IS NULL"},
	{"get_first_record_composed", "$effective_enable_cache AND $frozen_at IS NULL"},
	{"get_index_composed", "$effective_enable_cache AND $frozen_at IS NULL"},
	{"truflation_get_record_composed", "$effective_enable_cache AND $frozen_at IS NULL"},
	{"truflation_last_rc_composed", "$effective_enable_cache AND $frozen_at IS NULL"},
	{"truflation_first_rc_composed", "$effective_enable_cache AND $frozen_at IS NULL"},
	{"truflation_get_index_composed", "$effective_enable_cache AND $frozen_at IS NULL"},
}

func TestNullChecksAreSeparate(t *testing.T) {
	var found []foundNullCheck
	err := filepath.WalkDir("../../internal/migrations", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		// The scripts in backfill-digest are for psql and define no actions.
		if d.IsDir() && d.Name() == "backfill-digest" {
			return fs.SkipDir
		}
		if d.IsDir() || !strings.HasSuffix(path, ".sql") {
			return nil
		}
		src, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		name := strings.TrimPrefix(filepath.ToSlash(path), "../../")
		checks, err := findNullChecks(name, string(src))
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		found = append(found, checks...)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	problems := nullCheckProblems(found, reviewedNullChecks)
	for _, p := range problems {
		t.Error(p)
	}
	if len(problems) > 0 {
		t.Log("In an action, TRUE OR NULL is NULL, and an if on NULL does not run its block. Give the NULL test " +
			"an if of its own, or compare with (a IS DISTINCT FROM b), in parentheses, or COALESCE, which do not " +
			"give NULL. If the action is right when the condition is NULL, add it to reviewedNullChecks with the reason")
	}
}

func TestNullCheckFindsJoinedTests(t *testing.T) {
	const src = `
CREATE OR REPLACE ACTION or_on_one_line($a TEXT) PUBLIC {
    if $a IS NULL OR $a = '' { ERROR('a is required'); }
};

CREATE OR REPLACE ACTION or_on_several_lines($a TEXT, $b INT8) PUBLIC {
    if $b < 0
       OR $a = ''
       OR $a IS NULL
    {
        ERROR('a is required and b must not be negative');
    }
};

CREATE OR REPLACE ACTION and_on_one_line($a INT8, $b INT8) PUBLIC {
    IF $a IS NOT NULL AND $a > $b { ERROR('a must not be above b'); }
};

CREATE OR REPLACE ACTION and_on_several_lines($a INT8, $b INT8) PUBLIC {
    IF ($a IS NOT NULL)
       AND ($a > $b) {
        ERROR('a must not be above b');
    }
};

CREATE OR REPLACE ACTION in_not($a TEXT) PUBLIC {
    if NOT ($a IS NOT NULL AND $a = 'x') { ERROR('a must be x'); }
};

CREATE OR REPLACE ACTION in_else_if($a TEXT, $b BOOL) PUBLIC {
    if $b {
        $a := 'x';
    } else if $a IS NULL OR $a != 'x' {
        ERROR('a must be x');
    }
};

CREATE OR REPLACE ACTION in_loop($a TEXT) PUBLIC {
    for $i in 1..2 {
        if $a IS NULL OR $a != 'x' {
            if $i = 2 { ERROR('a must be x'); }
        }
    }
};

CREATE OR REPLACE ACTION returns_false($a TEXT) PUBLIC VIEW RETURNS (ok BOOL) {
    if $a IS NULL OR $a != 'x' { RETURN false; }
    RETURN true;
};

CREATE OR REPLACE ACTION distinct_and_plain($a TEXT, $b INT8) PUBLIC {
    if ($a IS DISTINCT FROM 'x') OR $b < 0 { ERROR('a must be x and b must not be negative'); }
};

CREATE OR REPLACE ACTION distinct_without_parentheses($a TEXT, $b INT8) PUBLIC {
    if $a IS DISTINCT FROM 'x' OR $b < 0 { ERROR('a must be x and b must not be negative'); }
};

CREATE OR REPLACE ACTION stored_first($a TEXT) PUBLIC {
    $ok BOOL := $a IS NOT NULL
        AND $a = 'x';
    if NOT $ok { ERROR('a must be x'); }
};

CREATE OR REPLACE ACTION returned($a TEXT) PUBLIC VIEW RETURNS (ok BOOL) {
    RETURN $a IS NOT NULL AND $a = 'x';
};

CREATE OR REPLACE ACTION returned_next($a TEXT) PUBLIC VIEW RETURNS TABLE(ok BOOL) {
    RETURN NEXT $a IS NOT NULL AND $a = 'x';
};

CREATE OR REPLACE ACTION listed($a TEXT) PUBLIC {
    if   $a IS NULL
         OR $a = ''   { ERROR('a is required'); }
};

CREATE OR REPLACE ACTION separate_ifs($a TEXT) PUBLIC {
    if $a IS NULL { ERROR('a is required'); }
    if $a = '' { ERROR('a is required'); }
};

CREATE OR REPLACE ACTION null_tests_only($a TEXT, $b INT8) PUBLIC {
    if $a IS NULL OR $b IS NULL { ERROR('a and b are required'); }
};

CREATE OR REPLACE ACTION never_null($a TEXT, $b INT8) PUBLIC {
    if ($a IS DISTINCT FROM 'x') OR $b IS NULL OR COALESCE($b, 0) = 0 { ERROR('a must be x and b is required'); }
};

CREATE OR REPLACE ACTION in_query($a INT8) PUBLIC VIEW RETURNS TABLE(id INT8) {
    RETURN SELECT id FROM probe WHERE $a IS NULL OR id = $a;
};
`
	found, err := findNullChecks("probe.sql", src)
	if err != nil {
		t.Fatal(err)
	}
	problems := nullCheckProblems(found, []nullCheck{
		{"listed", "$a IS NULL OR $a = ''"},
		{"separate_ifs", "$a IS NULL OR $a = ''"}, // matches nothing
	})

	want := []string{
		"probe.sql:2: or_on_one_line: $a IS NULL OR $a = '' can be NULL",
		"probe.sql:6: or_on_several_lines: $b < 0 OR $a = '' OR $a IS NULL can be NULL",
		"probe.sql:15: and_on_one_line: $a IS NOT NULL AND $a > $b can be NULL",
		"probe.sql:19: and_on_several_lines: ($a IS NOT NULL) AND ($a > $b) can be NULL",
		"probe.sql:26: in_not: NOT ($a IS NOT NULL AND $a = 'x') can be NULL",
		"probe.sql:32: in_else_if: $a IS NULL OR $a != 'x' can be NULL",
		"probe.sql:39: in_loop: $a IS NULL OR $a != 'x' can be NULL",
		"probe.sql:46: returns_false: $a IS NULL OR $a != 'x' can be NULL",
		"probe.sql:51: distinct_and_plain: ($a IS DISTINCT FROM 'x') OR $b < 0 can be NULL",
		"probe.sql:55: distinct_without_parentheses: $a IS DISTINCT FROM 'x' OR $b < 0 can be NULL",
		"probe.sql:59: stored_first: $a IS NOT NULL AND $a = 'x' can be NULL",
		"probe.sql:65: returned: $a IS NOT NULL AND $a = 'x' can be NULL",
		"probe.sql:69: returned_next: $a IS NOT NULL AND $a = 'x' can be NULL",
		"reviewedNullChecks lists separate_ifs: $a IS NULL OR $a = '', but no migration has it, so remove or update the entry",
	}
	if got := strings.Join(problems, "\n"); got != strings.Join(want, "\n") {
		t.Errorf("got:\n%s\nwant:\n%s", got, strings.Join(want, "\n"))
	}
}

// foundNullCheck is a nullCheck with the place it was found in.
type foundNullCheck struct {
	nullCheck
	where string
}

// findNullChecks parses one migration file and returns every condition that
// holds an IS test but can still be NULL, where it ends the action, is stored in
// a variable or is returned.
func findNullChecks(file, src string) ([]foundNullCheck, error) {
	stmts, err := parse.Parse(src)
	if err != nil {
		return nil, err
	}
	// Parse trims src, so its positions count from the first character left.
	lines := strings.SplitAfter(strings.TrimSpace(src), "\n")
	var found []foundNullCheck
	for _, stmt := range stmts {
		action, ok := stmt.(*parse.CreateActionStatement)
		if !ok {
			continue
		}
		check := func(e parse.Expression, end string) {
			if !hasIsTest(e) || !canBeNull(e) {
				return
			}
			// The condition runs from its first token to end.
			pos := e.GetPosition()
			text := string([]rune(lines[*pos.StartLine-1])[*pos.StartCol:]) + strings.Join(lines[*pos.StartLine:], "")
			text, _, _ = strings.Cut(text, end)
			found = append(found, foundNullCheck{
				nullCheck: nullCheck{strings.ToLower(action.Name), strings.Join(strings.Fields(text), " ")},
				where:     fmt.Sprintf("%s:%d", file, *pos.StartLine),
			})
		}
		walkNodes(reflect.ValueOf(action.Statements), func(n any) {
			switch n := n.(type) {
			case *parse.IfThen:
				if endsAction(n.Then) {
					check(n.If, "{")
				}
			case *parse.ActionStmtAssign:
				check(n.Value, ";")
			case *parse.ActionStmtReturn:
				for _, value := range n.Values {
					check(value, ";")
				}
			case *parse.ActionStmtReturnNext:
				for _, value := range n.Values {
					check(value, ";")
				}
			}
		})
	}
	return found, nil
}

// nullCheckProblems returns a line for every found condition that is not
// reviewed and for every reviewed one that was not found.
func nullCheckProblems(found []foundNullCheck, reviewed []nullCheck) []string {
	var problems []string
	seen := map[nullCheck]bool{}
	for _, c := range found {
		seen[c.nullCheck] = true
		if !slices.Contains(reviewed, c.nullCheck) {
			problems = append(problems, fmt.Sprintf("%s: %s: %s can be NULL", c.where, c.action, c.condition))
		}
	}
	for _, c := range reviewed {
		if !seen[c] {
			problems = append(problems, fmt.Sprintf("reviewedNullChecks lists %s: %s, but no migration has it, so remove or update the entry", c.action, c.condition))
		}
	}
	return problems
}

// hasIsTest reports whether e holds IS NULL, IS NOT NULL or IS DISTINCT FROM.
func hasIsTest(e parse.Expression) bool {
	has := false
	walkNodes(reflect.ValueOf(e), func(n any) {
		if _, ok := n.(*parse.ExpressionIs); ok {
			has = true
		}
	})
	return has
}

// canBeNull reports whether e can be NULL. It knows the forms that give NULL
// only when a part of them is NULL, and says yes for everything else.
func canBeNull(e parse.Expression) bool {
	switch e := e.(type) {
	case *parse.ExpressionIs:
		// Without parentheses, an OR after IS DISTINCT FROM belongs to its right side.
		_, joined := e.Right.(*parse.ExpressionLogical)
		return joined
	case *parse.ExpressionLiteral:
		return e.Value == nil
	case *parse.ExpressionParenthesized:
		return canBeNull(e.Inner)
	case *parse.ExpressionUnary:
		return canBeNull(e.Expression)
	case *parse.ExpressionLogical:
		return canBeNull(e.Left) || canBeNull(e.Right)
	case *parse.ExpressionComparison:
		return canBeNull(e.Left) || canBeNull(e.Right)
	case *parse.ExpressionFunctionCall:
		if e.Namespace == "" && e.Name == "coalesce" {
			for _, arg := range e.Args {
				if !canBeNull(arg) {
					return false
				}
			}
		}
	}
	return true
}

// endsAction reports whether a block holds a call to ERROR or a RETURN.
func endsAction(block []parse.ActionStmt) bool {
	ends := false
	walkNodes(reflect.ValueOf(block), func(n any) {
		switch n := n.(type) {
		case *parse.ActionStmtReturn:
			ends = true
		case *parse.ExpressionFunctionCall:
			if n.Namespace == "" && n.Name == "error" {
				ends = true
			}
		}
	})
	return ends
}
