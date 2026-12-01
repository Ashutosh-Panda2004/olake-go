package integration

import (
	"context"
	"fmt"
	"maps"
	"regexp"
	"strings"
	"testing"

	"github.com/apache/spark-connect-go/v35/spark/sql"
	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

// PartitionCase is one partition table of a suite: the table key and the partition regex it is synced with.
// A regex may list several fields, such as "/{col_int,bucket[4]}/{col_ts,day}". Iceberg rejects a second time
// transform (year, month, day or hour) on a column that already has one.
type PartitionCase struct {
	Key   string
	Regex string
}

// PartitionTables builds one table per case. Every table is a clone of the first table (same schema, same
// rows, same default operations) and inherits its expected rows and schemas, so only its partition regex
// differs. A table's Settings replace the partition regex, filter and excluded column together, so base
// carries the filter and excluded column of the first table; its PartitionRegex is ignored.
func PartitionTables(base TableSettings, cases []PartitionCase) map[string]*TableSpec {
	tables := make(map[string]*TableSpec, len(cases))
	for _, partitionCase := range cases {
		if _, exists := tables[partitionCase.Key]; exists {
			panic(fmt.Sprintf("integration.PartitionTables: two cases share the key %q", partitionCase.Key))
		}
		settings := base
		settings.PartitionRegex = partitionCase.Regex
		tables[partitionCase.Key] = &TableSpec{Settings: &settings}
	}
	return tables
}

// TestPartitionTablesSync runs the common sync (full load, CDC and incremental over the legacy and arrow Iceberg
// writers and Parquet) with the first table plus the given tables, each with its own partition regex. Every
// Iceberg verify checks the table's partition spec against its regex (the fields, their order and their
// transforms) and the partition every row landed in against Iceberg's own transform of that row's value. Use
// PartitionTables for one table per partition case, or pass tables the caller built itself, for example tables
// with their own seed operations and expected rows. The first table stays; every other table the handler had is
// replaced by tables. The handler must come from the driver's sync config, so the first table's expected rows
// are set.
func (th *TestHandler) TestPartitionTablesSync(t *testing.T, tables map[string]*TableSpec) {
	t.Helper()
	require.NotEmpty(t, tables, "TestPartitionTablesSync needs at least one table")
	// this suite drives the first table and the partition tables only
	for key := range th.Tables {
		if key != th.Driver {
			delete(th.Tables, key)
		}
	}
	maps.Copy(th.Tables, tables)
	th.TestCommonSync(t)

	if testutils.KeepTestData() {
		return
	}
	for _, spec := range th.tables() {
		th.TestConfig.ExecuteQuery(context.WithoutCancel(t.Context()), t, th.TestConfig, spec.Key, "drop")
	}
}

var partitionBucketOrTruncate = regexp.MustCompile(`^(bucket|truncate)\[(\d+)\]$`)

// partitionTransformSQL is the Iceberg reference implementation of a transform as a Spark SQL expression over
// the column, so the expected partition value does not come from OLake's own code.
func partitionTransformSQL(t *testing.T, field partitionField) string {
	t.Helper()
	column := "`" + field.Column + "`"
	system := testutils.IcebergCatalog + ".system."
	if match := partitionBucketOrTruncate.FindStringSubmatch(field.Transform); match != nil {
		return fmt.Sprintf("%s%s(%s, %s)", system, match[1], match[2], column)
	}
	switch field.Transform {
	case "identity":
		return column
	case "year":
		return system + "years(" + column + ")"
	case "month":
		return system + "months(" + column + ")"
	case "day":
		return system + "days(" + column + ")"
	case "hour":
		return system + "hours(" + column + ")"
	}
	require.Truef(t, false, "unknown partition transform %q of column %s", field.Transform, field.Column)
	return ""
}

// partitionStructNames reads the field names of Spark's "struct<name:type,...>" text, which lists them in spec
// order. A comma inside <> or () belongs to a nested type such as decimal(10,2).
func partitionStructNames(structType string) []string {
	body := strings.TrimSuffix(strings.TrimPrefix(strings.TrimSpace(structType), "struct<"), ">")
	var names []string
	depth, start := 0, 0
	for i := 0; i <= len(body); i++ {
		if i < len(body) {
			switch body[i] {
			case '<', '(':
				depth++
				continue
			case '>', ')':
				depth--
				continue
			case ',':
				if depth > 0 {
					continue
				}
			default:
				continue
			}
		}
		if name, _, ok := strings.Cut(body[start:i], ":"); ok {
			names = append(names, strings.TrimSpace(name))
		}
		start = i + 1
	}
	return names
}

// verifyIcebergPartitionValues checks the partition every row was written to, not only the spec: for each field of
// the spec, the partition of the data file a row sits in must equal the transform of the row's own column as Iceberg
// computes it (the catalog's system.bucket, truncate, years, months, days and hours functions). A bucket, truncate or
// time value OLake computes differently from Iceberg fails here, for example a day or hour before 1970.
//
// A row is tied to its file by input_file_name() and the file name, and the file's partition is read from the
// table's data_files. The _partition metadata column is not used: Spark fails to read it on a table that has
// identifier fields, which OLake sets ("Cannot add fieldId N as an identifier field: field does not exist").
func verifyIcebergPartitionValues(ctx context.Context, t *testing.T, spark sql.SparkSession, fullTableName string, fields []partitionField) {
	t.Helper()
	dataFiles := fullTableName + ".data_files"
	df, err := spark.Sql(ctx, "SELECT typeof(partition) AS partition_type FROM "+dataFiles+" LIMIT 1")
	require.NoErrorf(t, err, "failed to read the partition type of %s", fullTableName)
	rows, err := df.Collect(ctx)
	require.NoErrorf(t, err, "failed to collect the partition type of %s", fullTableName)
	if len(rows) == 0 {
		t.Logf("Table %s holds no data files, so there are no partition values to verify", fullTableName)
		return
	}
	structType, ok := rows[0].Value("partition_type").(string)
	require.Truef(t, ok, "typeof(partition) of %s is not a string: %T", dataFiles, rows[0].Value("partition_type"))
	names := partitionStructNames(structType)
	require.Len(t, names, len(fields), "the partition of %s is %s, which does not match the %d spec fields", fullTableName, structType, len(fields))

	// every field is checked before the test fails, so one run names every transform that disagrees
	var failures []string
	for i, field := range fields {
		expected := partitionTransformSQL(t, field)
		actual := "f.partition.`" + names[i] + "`"
		query := fmt.Sprintf("SELECT r.source_value AS source_value, %[1]s AS actual, r.expected AS expected "+
			"FROM (SELECT element_at(split(input_file_name(), '/'), -1) AS file_name, `%[2]s` AS source_value, %[3]s AS expected FROM %[4]s) r "+
			"JOIN (SELECT element_at(split(file_path, '/'), -1) AS file_name, partition FROM %[5]s) f ON r.file_name = f.file_name "+
			"WHERE NOT (%[1]s <=> r.expected) LIMIT 5",
			actual, field.Column, expected, fullTableName, dataFiles)
		df, err := spark.Sql(ctx, query)
		require.NoErrorf(t, err, "failed to run the partition value check: %s", query)
		mismatches, err := df.Collect(ctx)
		require.NoErrorf(t, err, "failed to collect the partition value check: %s", query)
		for _, row := range mismatches {
			failures = append(failures, fmt.Sprintf("%s of %s: source=%v partition=%v iceberg=%v",
				field.Transform, field.Column, row.Value("source_value"), row.Value("actual"), row.Value("expected")))
		}
	}
	require.Empty(t, failures, "%s: rows landed in a partition that differs from Iceberg's transform of their value:\n%s",
		fullTableName, strings.Join(failures, "\n"))
	t.Logf("Verified partition values of %s against Iceberg's transforms for %d fields", fullTableName, len(fields))
}
