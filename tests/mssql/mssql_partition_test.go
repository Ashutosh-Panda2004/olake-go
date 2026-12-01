package mssql

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils/integration"
)

// mssqlPartitionCases lists the partition tables of the MSSQL suite.
// A table names each source column once, so the largest number of transforms one column needs sets the number of
// tables: the timestamp's six (identity, year, month, day, hour, bucket) give six. Every table is a clone of the first
// table (same schema, same rows, same default operations), so only its partition regex differs.
var mssqlPartitionCases = []integration.PartitionCase{
	{
		Key: "t1",
		Regex: "/{col_int,identity}/{col_bigint,identity}/{col_real,identity}" +
			"/{col_float,identity}/{col_cursor_decimal,identity}" +
			"/{col_bit,identity}/{col_varchar,identity}" +
			"/{col_datetime2,identity}/{col_decimal_38_0,bucket[4]}" +
			"/{col_smallint_edge,identity}/{col_int_edge,identity}" +
			"/{col_bigint_edge,identity}/{col_tinyint_edge,bucket[4]}" +
			"/{col_money_edge,identity}/{col_smallmoney_edge,bucket[4]}" +
			"/{col_float_max,identity}/{col_float_tiny,identity}" +
			"/{col_real_max,identity}" +
			"/{col_datetime_edge,bucket[4]}/{col_smalldt_edge,month}" +
			"/{col_dto_edge,identity}/{col_nvarchar_special,identity}" +
			"/{col_varchar_empty,identity}/{col_null_bigint,identity}" +
			"/{col_null_decimal,truncate[50]}/{col_null_nvarchar,bucket[8]}" +
			"/{col_null_datetime2,day}/{col_null_float,identity}",
	},
	{
		Key: "t2",
		Regex: "/{col_int,bucket[4]}/{col_bigint,bucket[4]}" +
			"/{col_cursor_decimal,bucket[4]}/{col_varchar,bucket[8]}" +
			"/{col_datetime2,bucket[4]}/{col_smallint_edge,bucket[4]}" +
			"/{col_int_edge,bucket[4]}/{col_bigint_edge,bucket[8]}" +
			"/{col_tinyint_edge,truncate[10]}/{col_money_edge,bucket[4]}" +
			"/{col_smallmoney_edge,truncate[50]}/{col_datetime_edge,year}" +
			"/{col_smalldt_edge,day}/{col_dto_edge,bucket[4]}" +
			"/{col_nvarchar_special,bucket[8]}/{col_varchar_empty,bucket[8]}",
	},
	{
		Key: "t3",
		Regex: "/{col_int,truncate[10]}/{col_bigint,bucket[8]}" +
			"/{col_cursor_decimal,truncate[50]}/{col_varchar,truncate[3]}" +
			"/{col_datetime2,year}/{col_smallint_edge,truncate[10]}" +
			"/{col_int_edge,truncate[10]}/{col_bigint_edge,truncate[100]}" +
			"/{col_money_edge,truncate[50]}/{col_smalldt_edge,hour}" +
			"/{col_dto_edge,day}/{col_nvarchar_special,truncate[3]}" +
			"/{col_varchar_empty,truncate[3]}",
	},
	{
		Key: "t4",
		Regex: "/{col_bigint,truncate[100]}/{col_datetime2,month}" +
			"/{col_dto_edge,hour}",
	},
	{
		Key:   "t5",
		Regex: "/{col_datetime2,day}",
	},
	{
		Key:   "t6",
		Regex: "/{col_datetime2,hour}",
	},
}

// TestMSSQLPartitionSync runs the common sync over the first table and every partition table. The filter and
// excluded column are the first table's.
func TestMSSQLPartitionSync(t *testing.T) {
	t.Parallel()
	mssqlSyncConfig(t).TestPartitionTablesSync(t, integration.PartitionTables(MSSQLSettingsTable2, mssqlPartitionCases))
}
