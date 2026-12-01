package mysql

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils/integration"
)

// mysqlPartitionCases lists the partition tables of the MySQL suite.
// A table names each source column once, so the largest number of transforms one column needs sets the number of
// tables: the timestamp's six (identity, year, month, day, hour, bucket) give six. Every table is a clone of the first
// table (same schema, same rows, same default operations), so only its partition regex differs.
var mysqlPartitionCases = []integration.PartitionCase{
	{
		Key: "t1",
		Regex: "/{id_integer,identity}/{id_bigint,identity}" +
			"/{price_float_max,identity}/{price_double,identity}" +
			"/{id_cursor_decimal,identity}/{name_varchar,identity}" +
			"/{created_timestamp,identity}/{data_varbinary,identity}" +
			"/{data_fixed_binary,identity}/{amount_decimal_9_2,bucket[4]}" +
			"/{amount_decimal_38_30,bucket[4]}/{id_tinyint_edge,identity}" +
			"/{id_mediumint_edge,truncate[10]}/{id_int_edge,identity}" +
			"/{id_bigint_edge,identity}/{id_int_unsigned_max,identity}" +
			"/{id_bigint_unsigned_max,identity}/{price_double_max,identity}" +
			"/{price_double_tiny,identity}/{price_double_negzero,identity}" +
			"/{col_decimal_neg,identity}/{name_text_special,identity}" +
			"/{name_text_empty,identity}/{col_date_edge,identity}" +
			"/{col_datetime_edge,bucket[4]}/{col_timestamp_edge,identity}" +
			"/{col_tinyblob,identity}/{col_null_decimal,bucket[4]}" +
			"/{col_null_text,truncate[3]}/{col_null_datetime,day}" +
			"/{col_null_double,identity}/{col_null_blob,bucket[4]}" +
			"/{col_null_tinyint,truncate[10]}",
	},
	{
		Key: "t2",
		Regex: "/{id_integer,bucket[4]}/{id_bigint,bucket[4]}" +
			"/{id_cursor_decimal,bucket[4]}/{name_varchar,bucket[8]}" +
			"/{created_timestamp,bucket[4]}/{data_varbinary,bucket[4]}" +
			"/{data_fixed_binary,bucket[4]}/{id_tinyint_edge,bucket[4]}" +
			"/{id_int_edge,bucket[4]}/{id_bigint_edge,bucket[8]}" +
			"/{id_int_unsigned_max,bucket[8]}" +
			"/{id_bigint_unsigned_max,bucket[8]}/{col_decimal_neg,bucket[4]}" +
			"/{name_text_special,bucket[8]}/{name_text_empty,bucket[8]}" +
			"/{col_date_edge,year}/{col_datetime_edge,month}" +
			"/{col_timestamp_edge,day}/{col_tinyblob,bucket[4]}",
	},
	{
		Key: "t3",
		Regex: "/{id_integer,truncate[10]}/{id_bigint,bucket[8]}" +
			"/{id_cursor_decimal,truncate[50]}/{name_varchar,truncate[3]}" +
			"/{created_timestamp,year}/{data_varbinary,truncate[2]}" +
			"/{id_tinyint_edge,truncate[10]}/{id_int_edge,truncate[10]}" +
			"/{id_bigint_edge,truncate[100]}" +
			"/{id_int_unsigned_max,truncate[100]}" +
			"/{id_bigint_unsigned_max,truncate[100]}" +
			"/{name_text_special,truncate[3]}/{name_text_empty,truncate[3]}" +
			"/{col_timestamp_edge,hour}/{col_tinyblob,truncate[2]}",
	},
	{
		Key:   "t4",
		Regex: "/{id_bigint,truncate[100]}/{created_timestamp,month}",
	},
	{
		Key:   "t5",
		Regex: "/{created_timestamp,day}",
	},
	{
		Key:   "t6",
		Regex: "/{created_timestamp,hour}",
	},
}

// TestMySQLPartitionSync runs the common sync over the first table and every partition table. The filter and
// excluded column are the first table's.
func TestMySQLPartitionSync(t *testing.T) {
	t.Parallel()
	mysqlSyncConfig(t).TestPartitionTablesSync(t, integration.PartitionTables(MySQLSettingsTable2, mysqlPartitionCases))
}
