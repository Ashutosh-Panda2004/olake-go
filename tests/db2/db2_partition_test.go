package db2

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils/integration"
)

// db2PartitionCases lists the partition tables of the DB2 suite.
// A table names each source column once, so the largest number of transforms one column needs sets the number of
// tables: the timestamp's six (identity, year, month, day, hour, bucket) give six. Every table is a clone of the first
// table (same schema, same rows, same default operations), so only its partition regex differs.
var db2PartitionCases = []integration.PartitionCase{
	{
		Key: "t1",
		Regex: "/{col_int,identity}/{col_bigint,identity}/{col_real,identity}" +
			"/{col_double,identity}/{col_cursor_decimal,identity}" +
			"/{col_bool,identity}/{col_varchar,identity}" +
			"/{col_timestamp,identity}/{col_dec31_0,bucket[4]}" +
			"/{col_smallint_edge,identity}/{col_int_edge,identity}" +
			"/{col_bigint_edge,identity}/{col_dec31_31,identity}" +
			"/{col_double_max,identity}/{col_double_tiny,identity}" +
			"/{col_real_max,identity}/{col_ts_edge,bucket[4]}" +
			"/{col_varchar_special,identity}/{col_varchar_empty,identity}" +
			"/{col_null_bigint,identity}/{col_null_decimal,bucket[4]}" +
			"/{col_null_varchar,truncate[3]}/{col_null_ts,day}" +
			"/{col_null_double,identity}/{col_null_bool,identity}",
	},
	{
		Key: "t2",
		Regex: "/{col_int,bucket[4]}/{col_bigint,bucket[4]}" +
			"/{col_cursor_decimal,bucket[4]}/{col_varchar,bucket[8]}" +
			"/{col_timestamp,bucket[4]}/{col_smallint_edge,bucket[4]}" +
			"/{col_int_edge,bucket[4]}/{col_bigint_edge,bucket[8]}" +
			"/{col_dec31_31,bucket[4]}" +
			"/{col_varchar_special,bucket[8]}/{col_varchar_empty,bucket[8]}",
	},
	{
		Key: "t3",
		Regex: "/{col_int,truncate[10]}/{col_bigint,bucket[8]}" +
			"/{col_cursor_decimal,truncate[50]}/{col_varchar,truncate[3]}" +
			"/{col_timestamp,year}/{col_smallint_edge,truncate[10]}" +
			"/{col_int_edge,truncate[10]}/{col_bigint_edge,truncate[100]}" +
			"/{col_varchar_special,truncate[3]}" +
			"/{col_varchar_empty,truncate[3]}",
	},
	{
		Key:   "t4",
		Regex: "/{col_bigint,truncate[100]}/{col_timestamp,month}",
	},
	{
		Key:   "t5",
		Regex: "/{col_timestamp,day}",
	},
	{
		Key:   "t6",
		Regex: "/{col_timestamp,hour}",
	},
}

// TestDB2PartitionSync runs the common sync over the first table and every partition table. The filter and
// excluded column are the first table's.
func TestDB2PartitionSync(t *testing.T) {
	t.Parallel()
	db2SyncConfig(t).TestPartitionTablesSync(t, integration.PartitionTables(DB2SettingsTable2, db2PartitionCases))
}
