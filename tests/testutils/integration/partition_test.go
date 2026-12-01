package integration

import (
	"reflect"
	"testing"
)

func TestPartitionTablesCloneTheFirstTableWithTheirOwnRegex(t *testing.T) {
	base := TableSettings{ColumnToExclude: "excluded", FilterConfig: "filter", PartitionRegex: "ignored"}
	tables := PartitionTables(base, []PartitionCase{
		{Key: "p01", Regex: "/{a,identity}"},
		{Key: "p02", Regex: "/{b,bucket[4]}/{c,day}"},
	})
	if len(tables) != 2 {
		t.Fatalf("got %d tables, want 2", len(tables))
	}
	want := map[string]TableSettings{
		"p01": {PartitionRegex: "/{a,identity}", ColumnToExclude: "excluded", FilterConfig: "filter"},
		"p02": {PartitionRegex: "/{b,bucket[4]}/{c,day}", ColumnToExclude: "excluded", FilterConfig: "filter"},
	}
	for key, settings := range want {
		spec := tables[key]
		if spec == nil || spec.Settings == nil || *spec.Settings != settings {
			t.Fatalf("table %s: got %+v, want settings %+v", key, spec, settings)
		}
		if spec.ExpectedData != nil || spec.Operations != nil {
			t.Fatalf("table %s sets rows or operations of its own; it should inherit the first table's", key)
		}
	}
	if base.PartitionRegex != "ignored" {
		t.Fatal("PartitionTables changed the base settings")
	}
}

func TestPartitionTablesRejectsDuplicateKeys(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("two cases with one key did not panic")
		}
	}()
	PartitionTables(TableSettings{}, []PartitionCase{{Key: "p01", Regex: "/{a,identity}"}, {Key: "p01", Regex: "/{b,identity}"}})
}

func TestPartitionStructNames(t *testing.T) {
	got := partitionStructNames("struct<a_bucket:int,b:decimal(10,2),c_day:date,d:struct<x:int,y:int>>")
	want := []string{"a_bucket", "b", "c_day", "d"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	if got := partitionStructNames("struct<>"); len(got) != 0 {
		t.Fatalf("empty struct gave %v", got)
	}
}

func TestPartitionTransformSQL(t *testing.T) {
	cases := map[partitionField]string{
		{Column: "c", Transform: "identity"}:     "`c`",
		{Column: "c", Transform: "bucket[8]"}:    "olake_iceberg.system.bucket(8, `c`)",
		{Column: "c", Transform: "truncate[10]"}: "olake_iceberg.system.truncate(10, `c`)",
		{Column: "c", Transform: "year"}:         "olake_iceberg.system.years(`c`)",
		{Column: "c", Transform: "month"}:        "olake_iceberg.system.months(`c`)",
		{Column: "c", Transform: "day"}:          "olake_iceberg.system.days(`c`)",
		{Column: "c", Transform: "hour"}:         "olake_iceberg.system.hours(`c`)",
	}
	for field, want := range cases {
		if got := partitionTransformSQL(t, field); got != want {
			t.Errorf("%+v: got %s, want %s", field, got, want)
		}
	}
}
