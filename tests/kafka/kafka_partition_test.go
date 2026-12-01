package kafka

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils/integration"
)

// kafkaJSONPartitionCases and kafkaAvroPartitionCases list the partition topics of each message format.
// A table names each source column once, so the largest number of transforms one column needs sets the number of
// tables: the timestamp's six (identity, year, month, day, hour, bucket) give six. Every table is a clone of the first
// table (same schema, same rows, same default operations), so only its partition regex differs.
var kafkaJSONPartitionCases = []integration.PartitionCase{
	{
		Key: "t1",
		Regex: "/{int_value,identity}/{float_value,identity}/{boolean,identity}" +
			"/{timestamp_value,identity}/{string_value,identity}" +
			"/{int_edge,identity}/{int_zero,identity}/{float_max,identity}" +
			"/{float_tiny,identity}/{float_negzero,identity}" +
			"/{string_empty,identity}/{string_special,identity}" +
			"/{ts_far,identity}/{ts_offset,day}",
	},
	{
		Key: "t2",
		Regex: "/{int_value,bucket[4]}/{timestamp_value,bucket[4]}" +
			"/{string_value,bucket[8]}/{int_edge,bucket[8]}" +
			"/{int_zero,bucket[8]}/{string_empty,bucket[8]}" +
			"/{string_special,bucket[8]}/{ts_far,bucket[4]}/{ts_offset,hour}",
	},
	{
		Key: "t3",
		Regex: "/{int_value,bucket[8]}/{timestamp_value,year}" +
			"/{string_value,truncate[3]}/{int_edge,truncate[100]}" +
			"/{int_zero,truncate[100]}/{string_empty,truncate[3]}" +
			"/{string_special,truncate[3]}/{ts_far,year}",
	},
	{
		Key: "t4",
		Regex: "/{int_value,truncate[100]}/{timestamp_value,month}" +
			"/{ts_far,month}",
	},
	{
		Key:   "t5",
		Regex: "/{timestamp_value,day}",
	},
	{
		Key:   "t6",
		Regex: "/{timestamp_value,hour}",
	},
}

var kafkaAvroPartitionCases = []integration.PartitionCase{
	{
		Key: "t1",
		Regex: "/{int32_value,identity}/{int64_value,identity}" +
			"/{float32_value,identity}/{float64_value,identity}" +
			"/{boolean,identity}/{timestamp_value,identity}" +
			"/{string_value,identity}/{int32_edge,identity}" +
			"/{int64_edge,identity}/{float32_max,identity}" +
			"/{float32_tiny,identity}/{float64_max,identity}" +
			"/{float64_tiny,identity}/{float64_negzero,identity}" +
			"/{string_empty,identity}/{string_special,identity}",
	},
	{
		Key: "t2",
		Regex: "/{int32_value,bucket[4]}/{int64_value,bucket[4]}" +
			"/{timestamp_value,bucket[4]}/{string_value,bucket[8]}" +
			"/{int32_edge,bucket[4]}/{int64_edge,bucket[8]}" +
			"/{string_empty,bucket[8]}/{string_special,bucket[8]}",
	},
	{
		Key: "t3",
		Regex: "/{int32_value,truncate[10]}/{int64_value,bucket[8]}" +
			"/{timestamp_value,year}/{string_value,truncate[3]}" +
			"/{int32_edge,truncate[10]}/{int64_edge,truncate[100]}" +
			"/{string_empty,truncate[3]}/{string_special,truncate[3]}",
	},
	{
		Key:   "t4",
		Regex: "/{int64_value,truncate[100]}/{timestamp_value,month}",
	},
	{
		Key:   "t5",
		Regex: "/{timestamp_value,day}",
	},
	{
		Key:   "t6",
		Regex: "/{timestamp_value,hour}",
	},
}

// TestKafkaPartitionSync runs the common sync over the first topic and every partition topic, once per message
// format. The filter and excluded column are the first topic's.
func TestKafkaPartitionSync(t *testing.T) {
	t.Parallel()
	t.Run("JSON-Format", func(t *testing.T) {
		t.Parallel()
		kafkaJSONBaseConfig(t).TestPartitionTablesSync(t, integration.PartitionTables(KafkaJSONSettingsTable2, kafkaJSONPartitionCases))
	})
	t.Run("AVRO-Format", func(t *testing.T) {
		t.Parallel()
		kafkaAvroBaseConfig(t).TestPartitionTablesSync(t, integration.PartitionTables(KafkaAvroSettingsTable2, kafkaAvroPartitionCases))
	})
}
