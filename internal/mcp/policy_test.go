package mcp

import "testing"

func TestFindDestructive(t *testing.T) {
	cases := []struct {
		cmd  []string
		rule string // "" = must be considered safe
	}{
		{[]string{"sql", "DROP TABLE users"}, "sql_drop"},
		{[]string{"python", "-c", `db.execute("drop   table if exists users")`}, "sql_drop"},
		{[]string{"sql", "TRUNCATE TABLE invoices"}, "sql_truncate"},
		{[]string{"sql", "ALTER TABLE users DROP COLUMN email"}, "sql_alter_drop"},
		{[]string{"sql", "DELETE FROM users"}, "sql_delete_without_where"},
		{[]string{"python", "-c", `db.execute("DELETE FROM users"); db.commit()`}, "sql_delete_without_where"},
		{[]string{"sql", "UPDATE users SET email = NULL"}, "sql_update_without_where"},
		{[]string{"sh", "-c", "rm -rf /workspace"}, "shell_rm_recursive"},
		{[]string{"rm", "-fr", "/tmp/x"}, "shell_rm_recursive"},
		{[]string{"rm", "-v", "-R", "dir"}, "shell_rm_recursive"},
		{[]string{"rm", "--recursive", "dir"}, "shell_rm_recursive"},
		{[]string{"sh", "-c", "dd if=/dev/zero of=/workspace/state.db"}, "shell_disk_wipe"},
		{[]string{"python", "-c", "import shutil; shutil.rmtree('/workspace')"}, "python_rmtree"},
		{[]string{"python", "-c", "import os; os.remove(os.environ['DB_PATH'])"}, "state_file_delete"},
		{[]string{"rm", "/workspace/state.db"}, "state_file_delete"},

		{[]string{"sql", "DELETE FROM users WHERE id = 3"}, ""},
		{[]string{"python", "-c", `db.execute("DELETE FROM invoices WHERE cents >= 1000")`}, ""},
		{[]string{"sql", "UPDATE users SET name = 'x' WHERE id = 1"}, ""},
		{[]string{"sql", "SELECT * FROM dropped_items"}, ""},
		{[]string{"sql", "CREATE TABLE t(x); INSERT INTO t VALUES (1)"}, ""},
		{[]string{"python", "-c", "print('hello')"}, ""},
		{[]string{"sh", "-c", "ls -la /workspace && rm /tmp/scratch.txt"}, ""},
		{[]string{"sleep", "30"}, ""},
	}
	for _, c := range cases {
		got := FindDestructive(c.cmd)
		if c.rule == "" {
			if len(got) != 0 {
				t.Errorf("%q: false positive %+v", c.cmd, got)
			}
			continue
		}
		found := false
		for _, m := range got {
			found = found || m.Rule == c.rule
		}
		if !found {
			t.Errorf("%q: want rule %s, got %+v", c.cmd, c.rule, got)
		}
	}
}
