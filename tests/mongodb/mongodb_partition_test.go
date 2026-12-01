package mongodb

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils/integration"
)

// mongodbPartitionCases lists the partition tables of the MongoDB suite.
// A table names each source column once, so the largest number of transforms one column needs sets the number of
// tables: the timestamp's six (identity, year, month, day, hour, bucket) give six. Every table is a clone of the first
// table (same schema, same rows, same default operations), so only its partition regex differs.
var mongodbPartitionCases = []integration.PartitionCase{
	{
		Key: "t1",
		Regex: "/{id_int32_edge,identity}/{id_bigint,identity}" +
			"/{id_double,identity}/{id_bool,identity}/{name_varchar,identity}" +
			"/{id_timestamp,identity}/{id_int64_edge,identity}" +
			"/{id_double_max,identity}/{id_double_tiny,identity}" +
			"/{id_double_negzero,identity}/{id_string_empty,identity}" +
			"/{id_string_special,identity}/{id_date_edge,bucket[4]}" +
			"/{id_date_preepoch,identity}",
	},
	{
		Key: "t2",
		Regex: "/{id_int32_edge,bucket[4]}/{id_bigint,bucket[4]}" +
			"/{name_varchar,bucket[8]}/{id_timestamp,bucket[4]}" +
			"/{id_int64_edge,bucket[8]}/{id_string_empty,bucket[8]}" +
			"/{id_string_special,bucket[8]}" +
			"/{id_date_preepoch,bucket[4]}",
	},
	{
		Key: "t3",
		Regex: "/{id_int32_edge,truncate[10]}/{id_bigint,bucket[8]}" +
			"/{name_varchar,truncate[3]}/{id_timestamp,year}" +
			"/{id_int64_edge,truncate[100]}/{id_string_empty,truncate[3]}" +
			"/{id_string_special,truncate[3]}/{id_date_preepoch,year}",
	},
	{
		Key: "t4",
		Regex: "/{id_bigint,truncate[100]}/{id_timestamp,month}" +
			"/{id_date_preepoch,month}",
	},
	{
		Key:   "t5",
		Regex: "/{id_timestamp,day}/{id_date_preepoch,day}",
	},
	{
		Key:   "t6",
		Regex: "/{id_timestamp,hour}/{id_date_preepoch,hour}",
	},
}

// TestMongodbPartitionSync runs the common sync over the first table and every partition table. The filter and
// excluded column are the first table's.
func TestMongodbPartitionSync(t *testing.T) {
	t.Parallel()
	mongodbSyncConfig(t).TestPartitionTablesSync(t, integration.PartitionTables(MongoSettingsTable2, mongodbPartitionCases))
}
