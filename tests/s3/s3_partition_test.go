package s3

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils/integration"
)

// The s3 partition tables, by source format.
// A table names each source column once, so the largest number of transforms one column needs sets the number of
// tables: the timestamp's six (identity, year, month, day, hour, bucket) give six. Every table is a clone of the first
// table (same schema, same rows, same default operations), so only its partition regex differs.
// Parquet has typed integer, long and decimal columns. CSV, JSON and XML infer numbers as double, so they get no
// bucket or truncate on numbers; JSON leaves out mixed_col, which holds raw numbers and cannot be a string partition,
// and XML keeps only its string and timestamp columns because it leaves every other value as a string.
var s3ParquetPartitionCases = []integration.PartitionCase{
	{
		Key: "t1",
		Regex: "/{int32_col,identity}/{int64_col,identity}" +
			"/{float32_col,identity}/{float_col,identity}" +
			"/{dec64_col,identity}/{bool_col,identity}/{str_col,identity}" +
			"/{ts_col,identity}/{dec32_col,bucket[4]}" +
			"/{dec_bytes_col,bucket[4]}/{unicode_col,identity}" +
			"/{float_max_col,identity}/{float_tiny_col,identity}" +
			"/{float32_max_col,identity}/{str_special_col,identity}" +
			"/{str_long_col,bucket[8]}/{ts_far_col,bucket[4]}" +
			"/{dec38_col,identity}" +
			"/{int_null_col,identity}/{bool_null_col,identity}",
	},
	{
		Key: "t2",
		Regex: "/{int32_col,bucket[4]}/{int64_col,bucket[4]}" +
			"/{dec64_col,bucket[4]}/{str_col,bucket[8]}/{ts_col,bucket[4]}" +
			"/{unicode_col,bucket[8]}/{str_special_col,bucket[8]}" +
			"/{str_long_col,truncate[3]}/{ts_far_col,year}" +
			"/{dec38_col,bucket[4]}",
	},
	{
		Key: "t3",
		Regex: "/{int32_col,truncate[10]}/{int64_col,bucket[8]}" +
			"/{dec64_col,truncate[50]}/{str_col,truncate[3]}/{ts_col,year}" +
			"/{unicode_col,truncate[3]}/{str_special_col,truncate[3]}" +
			"/{ts_far_col,month}",
	},
	{
		Key:   "t4",
		Regex: "/{int64_col,truncate[100]}/{ts_col,month}",
	},
	{
		Key:   "t5",
		Regex: "/{ts_col,day}",
	},
	{
		Key:   "t6",
		Regex: "/{ts_col,hour}",
	},
}

var s3CSVPartitionCases = []integration.PartitionCase{
	{
		Key: "t1",
		Regex: "/{str_col,identity}/{ts_col,identity}/{mixed_col,identity}" +
			"/{bool_col,identity}/{float_col,identity}/{id,identity}",
	},
	{
		Key:   "t2",
		Regex: "/{str_col,bucket[8]}/{ts_col,year}",
	},
	{
		Key:   "t3",
		Regex: "/{str_col,truncate[3]}/{ts_col,month}",
	},
	{
		Key:   "t4",
		Regex: "/{ts_col,day}",
	},
	{
		Key:   "t5",
		Regex: "/{ts_col,hour}",
	},
	{
		Key:   "t6",
		Regex: "/{ts_col,bucket[4]}",
	},
}

var s3JSONPartitionCases = []integration.PartitionCase{
	{
		Key: "t1",
		Regex: "/{str_col,identity}/{ts_col,identity}/{bool_col,identity}" +
			"/{float_col,identity}/{id,identity}",
	},
	{
		Key:   "t2",
		Regex: "/{str_col,bucket[8]}/{ts_col,year}",
	},
	{
		Key:   "t3",
		Regex: "/{str_col,truncate[3]}/{ts_col,month}",
	},
	{
		Key:   "t4",
		Regex: "/{ts_col,day}",
	},
	{
		Key:   "t5",
		Regex: "/{ts_col,hour}",
	},
	{
		Key:   "t6",
		Regex: "/{ts_col,bucket[4]}",
	},
}

var s3XMLPartitionCases = []integration.PartitionCase{
	{
		Key:   "t1",
		Regex: "/{str_col,identity}/{ts_col,identity}/{mixed_col,identity}",
	},
	{
		Key:   "t2",
		Regex: "/{str_col,bucket[8]}/{ts_col,year}",
	},
	{
		Key:   "t3",
		Regex: "/{str_col,truncate[3]}/{ts_col,month}",
	},
	{
		Key:   "t4",
		Regex: "/{ts_col,day}",
	},
	{
		Key:   "t5",
		Regex: "/{ts_col,hour}",
	},
	{
		Key:   "t6",
		Regex: "/{ts_col,bucket[4]}",
	},
}

// s3PartitionCases is the partition tables of the variant's source format.
func s3PartitionCases(variant S3TestVariant) []integration.PartitionCase {
	switch variant.DataFormat {
	case "csv":
		return s3CSVPartitionCases
	case "json":
		return s3JSONPartitionCases
	case "xml":
		return s3XMLPartitionCases
	default:
		return s3ParquetPartitionCases
	}
}

// TestS3PartitionSync runs the common sync over the first stream and every partition stream, once per variant. The
// filter and excluded column are the first stream's.
func TestS3PartitionSync(t *testing.T) {
	t.Parallel()
	for _, variant := range S3TestVariants {
		t.Run(variant.Name, func(t *testing.T) {
			t.Parallel()
			base := integration.TableSettings{ColumnToExclude: excludedColumn, FilterConfig: variant.FilterConfig}
			s3SyncConfig(t, variant).TestPartitionTablesSync(t, integration.PartitionTables(base, s3PartitionCases(variant)))
		})
	}
}
