package mcp

import (
	"regexp"
	"strings"
)

// DestructiveMatch names a policy rule a command tripped and the text that
// tripped it, so a human reviewer sees exactly why approval is needed.
type DestructiveMatch struct {
	Rule    string `json:"rule"`
	Snippet string `json:"snippet"`
}

type rule struct {
	name string
	re   *regexp.Regexp
}

// Pattern rules. These are deliberately broad: a false positive costs one
// confirmation round-trip, a false negative costs data (recoverable via
// rollback, but still).
var destructiveRules = []rule{
	{"sql_drop", regexp.MustCompile(`(?i)\bDROP\s+(TABLE|DATABASE|SCHEMA|VIEW|INDEX|TRIGGER)\b`)},
	{"sql_truncate", regexp.MustCompile(`(?i)\bTRUNCATE\s+(TABLE\s+)?\w`)},
	{"sql_alter_drop", regexp.MustCompile(`(?i)\bALTER\s+TABLE\b[^;]*\bDROP\b`)},
	{"shell_rm_recursive", regexp.MustCompile(`(?i)\brm\s+(?:-[a-z]+\s+)*(?:-[a-z]*r[a-z]*|--recursive)\b`)},
	{"shell_disk_wipe", regexp.MustCompile(`\b(?:mkfs(?:\.\w+)?|shred|wipefs)\b|\bdd\s+[^|;]*\bof=`)},
	{"python_rmtree", regexp.MustCompile(`\bshutil\.rmtree\b`)},
	{"state_file_delete", regexp.MustCompile(`(?i)(?:\brm\b|os\.remove|os\.unlink|\bunlink\b|\.unlink\(|\btruncate\b)[^;\n]*(?:state\.db|DB_PATH|/workspace)`)},
}

// Unscoped DML: DELETE/UPDATE whose statement has no WHERE clause.
var dmlStart = regexp.MustCompile(`(?i)\b(DELETE\s+FROM|UPDATE\s+["'\x60\[]?\w+["'\x60\]]?\s+SET)\b`)
var whereRe = regexp.MustCompile(`(?i)\bWHERE\b`)

// FindDestructive returns every rule cmd matches; empty means "looks safe".
// It inspects the argv joined by spaces, so it sees SQL embedded in
// `python -c "..."` or `sh -c "..."` payloads.
//
// This is a heuristic speed bump, not a sandbox: obfuscated commands
// (base64, string concatenation) will evade it. Isolation and rollback remain
// the real safety net; this gate exists to put a human in the loop for the
// obvious cases.
func FindDestructive(cmd []string) []DestructiveMatch {
	text := strings.Join(cmd, " ")
	var out []DestructiveMatch
	for _, r := range destructiveRules {
		if loc := r.re.FindStringIndex(text); loc != nil {
			out = append(out, DestructiveMatch{Rule: r.name, Snippet: snippet(text, loc)})
		}
	}
	for _, loc := range dmlStart.FindAllStringIndex(text, -1) {
		stmt := statementFrom(text, loc[0])
		if whereRe.MatchString(stmt) {
			continue
		}
		name := "sql_delete_without_where"
		if strings.EqualFold(text[loc[0]:loc[0]+6], "UPDATE") {
			name = "sql_update_without_where"
		}
		out = append(out, DestructiveMatch{Rule: name, Snippet: stmt})
		break // one unscoped-DML hit is enough to require confirmation
	}
	return out
}

// statementFrom returns text from start up to the end of the SQL statement,
// approximated as the next ';', double quote, or newline. A single quote is
// not a terminator because SQL string literals use it ("... SET a='x' WHERE").
func statementFrom(text string, start int) string {
	end := len(text)
	if i := strings.IndexAny(text[start:], ";\"\n"); i >= 0 {
		end = start + i
	}
	return strings.TrimSpace(text[start:end])
}

func snippet(text string, loc []int) string {
	const pad = 20
	from, to := max(loc[0]-pad, 0), min(loc[1]+pad, len(text))
	return strings.TrimSpace(text[from:to])
}
