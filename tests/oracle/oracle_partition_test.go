package oracle

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils/integration"
)

// oraclePartitionCases lists the partition tables of the Oracle suite.
// A table names each source column once, so the largest number of transforms one column needs sets the number of
// tables: the timestamp's six (identity, year, month, day, hour, bucket) give six. Every table is a clone of the first
// table (same schema, same rows, same default operations), so only its partition regex differs.
var oraclePartitionCases = []integration.PartitionCase{
	{
		Key: "t1",
		Regex: "/{col_smallint,identity}/{col_bigint,identity}" +
			"/{col_float,identity}/{col_double_precision,identity}" +
			"/{col_cursor_decimal,identity}/{col_varchar2,identity}" +
			"/{col_timestamp,identity}/{col_smallint_edge,identity}" +
			"/{col_int_edge,bucket[4]}/{col_bigint_edge,identity}" +
			"/{col_bd_max,identity}/{col_bd_tiny,identity}" +
			"/{col_bf_max,identity}/{col_date_edge,bucket[4]}" +
			"/{col_tstz_offset,identity}" +
			"/{col_varchar2_special,identity}/{col_varchar2_empty,identity}" +
			"/{col_null_bigint,identity}/{col_null_decimal,bucket[4]}" +
			"/{col_null_varchar2,truncate[3]}/{col_null_ts,day}" +
			"/{col_null_bd,identity}",
	},
	{
		Key: "t2",
		Regex: "/{col_smallint,bucket[4]}/{col_bigint,bucket[4]}" +
			"/{col_cursor_decimal,bucket[4]}/{col_varchar2,bucket[8]}" +
			"/{col_timestamp,bucket[4]}/{col_smallint_edge,bucket[4]}" +
			"/{col_int_edge,truncate[10]}/{col_bigint_edge,bucket[8]}" +
			"/{col_tstz_offset,bucket[4]}/{col_varchar2_special,bucket[8]}" +
			"/{col_varchar2_empty,bucket[8]}",
	},
	{
		Key: "t3",
		Regex: "/{col_smallint,truncate[10]}/{col_bigint,bucket[8]}" +
			"/{col_cursor_decimal,truncate[50]}/{col_varchar2,truncate[3]}" +
			"/{col_timestamp,year}/{col_smallint_edge,truncate[10]}" +
			"/{col_bigint_edge,truncate[100]}/{col_tstz_offset,day}" +
			"/{col_varchar2_special,truncate[3]}",
	},
	{
		Key: "t4",
		Regex: "/{col_bigint,truncate[100]}/{col_timestamp,month}" +
			"/{col_tstz_offset,hour}",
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

// TestOraclePartitionSync runs the common sync over the first table and every partition table. The filter and
// excluded column are the first table's.
func TestOraclePartitionSync(t *testing.T) {
	t.Parallel()
	oracleSyncConfig(t).TestPartitionTablesSync(t, integration.PartitionTables(OracleSettingsTable2, oraclePartitionCases))
}
