package postgres

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils/integration"
)

// postgresPartitionCases lists the partition tables of the Postgres suite.
// A table names each source column once, so the largest number of transforms one column needs sets the number of
// tables: the timestamp's six (identity, year, month, day, hour, bucket) give six. Every table is a clone of the first
// table (same schema, same rows, same default operations), so only its partition regex differs.
var postgresPartitionCases = []integration.PartitionCase{
	{
		Key: "t1",
		Regex: "/{col_integer,identity}/{col_bigint,identity}" +
			"/{col_real,identity}/{col_double_precision,identity}" +
			"/{col_cursor_decimal,identity}/{col_bool,identity}" +
			"/{col_timestamp,identity}/{col_text,identity}" +
			"/{col_numeric_38,identity}/{col_character_varying,identity}" +
			"/{col_int2_edge,identity}/{col_int4_edge,identity}" +
			"/{col_int8_edge,identity}/{col_float8_max,identity}" +
			"/{col_float8_tiny,identity}/{col_float8_negzero,identity}" +
			"/{col_float_nan,identity}/{col_float_inf,identity}" +
			"/{col_float4_max,identity}/{col_text_empty,identity}" +
			"/{col_text_special,identity}/{col_tstz_offset,identity}" +
			"/{col_null_bigint,identity}/{col_null_text,bucket[8]}" +
			"/{col_null_ts,day}/{col_null_numeric,truncate[50]}" +
			"/{col_null_double,identity}/{col_bool_null,identity}" +
			"/{col_null_stay,truncate[10]}",
	},
	{
		Key: "t2",
		Regex: "/{col_integer,bucket[4]}/{col_bigint,bucket[4]}" +
			"/{col_cursor_decimal,bucket[4]}/{col_timestamp,bucket[4]}" +
			"/{col_text,bucket[8]}/{col_numeric_38,bucket[4]}" +
			"/{col_int2_edge,bucket[4]}/{col_int4_edge,bucket[4]}" +
			"/{col_int8_edge,bucket[8]}/{col_text_empty,bucket[8]}" +
			"/{col_ts_edge,bucket[4]}/{col_tstz_offset,bucket[4]}",
	},
	{
		Key: "t3",
		Regex: "/{col_integer,truncate[10]}/{col_bigint,bucket[8]}" +
			"/{col_cursor_decimal,truncate[50]}/{col_timestamp,year}" +
			"/{col_text,truncate[3]}/{col_int2_edge,truncate[10]}" +
			"/{col_int4_edge,truncate[10]}/{col_int8_edge,truncate[100]}" +
			"/{col_text_empty,truncate[3]}/{col_text_special,bucket[8]}" +
			"/{col_tstz_offset,day}",
	},
	{
		Key: "t4",
		Regex: "/{col_bigint,truncate[100]}/{col_timestamp,month}" +
			"/{col_text_special,truncate[3]}/{col_tstz_offset,hour}",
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

// TestPostgresPartitionSync runs the common sync over the first table and every partition table. The filter and
// excluded column are the first table's.
func TestPostgresPartitionSync(t *testing.T) {
	t.Parallel()
	postgresSyncConfig(t).TestPartitionTablesSync(t, integration.PartitionTables(PostgresSettingsTable2, postgresPartitionCases))
}
