package main

import (
	"os"
	"os/exec"
	"strings"
	"testing"
)

// The `scope` migration reads rows written before it by their Instrument ID.
//
// ClickHouse evaluates a column's DEFAULT expression for parts written before
// the ADD COLUMN, and every such row holds instrument_id 0 only when it names
// no instrument. So a channel-scoped row and an instrument row inserted into
// the table as it was read `channel` and `instrument` after the migration, with
// no backfill. A plain DEFAULT 'instrument' would read the first as instrument
// 0's.
//
// The table is the init file's own, with the column taken out, and the
// migration is the file an operator runs. It needs clickhouse-local, which
// runs the statements in-process with no server.
func TestEventsScopeMigrationReadsEarlierRowsByTheirInstrumentID(t *testing.T) {
	bin, err := exec.LookPath("clickhouse-local")
	if err != nil {
		t.Skip("clickhouse-local is not on PATH, so the migration cannot be run here")
	}
	schema, err := os.ReadFile("../../demo/clickhouse/init/03_schema_mbp.sql")
	if err != nil {
		t.Fatal(err)
	}
	migration, err := os.ReadFile("../../demo/clickhouse/migrations/003_add_scope_to_marketbyprice_events.sql")
	if err != nil {
		t.Fatal(err)
	}
	const table = "CREATE TABLE IF NOT EXISTS marketbyprice.events ("
	start := strings.Index(string(schema), table)
	if start < 0 {
		t.Fatalf("the init file has no marketbyprice.events table")
	}
	create := string(schema[start:])
	// The statement ends at a semicolon that ends a line; a comment inside
	// it may hold one mid-line.
	create = create[:strings.Index(create, ";\n")+1]
	var before []string
	for _, line := range strings.Split(create, "\n") {
		if !strings.HasPrefix(strings.TrimSpace(line), "scope ") {
			before = append(before, line)
		}
	}
	if len(before) == len(strings.Split(create, "\n")) {
		t.Fatal("the init file's events table has no scope column to take out")
	}

	query := "CREATE DATABASE marketbyprice;\n" + strings.Join(before, "\n") + "\n" +
		"INSERT INTO marketbyprice.events (recv_ts, publisher_send_ts, channel_id, mktdata_seq, reset_count, kind, instrument_id, symbol) VALUES " +
		"(now64(9), now64(9), 0, 1, 1, 'batch_boundary', 0, ''), " +
		"(now64(9), now64(9), 0, 2, 1, 'level_update', 5, 'FIVE');\n" +
		string(migration) + "\n" +
		"SELECT kind, scope FROM marketbyprice.events ORDER BY mktdata_seq FORMAT TSV;\n"
	out, err := exec.Command(bin, "--multiquery", "--query", query).CombinedOutput()
	if err != nil {
		t.Fatalf("clickhouse-local: %v\n%s", err, out)
	}
	want := "batch_boundary\tchannel\nlevel_update\tinstrument\n"
	if string(out) != want {
		t.Errorf("after the migration:\n%s\nwant:\n%s", out, want)
	}
}
