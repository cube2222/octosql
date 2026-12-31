package formats

import (
	"bytes"
	"encoding/csv"
	"reflect"
	"testing"

	"github.com/cube2222/octosql/octosql"
	"github.com/cube2222/octosql/physical"
)

func TestCSVFormatterCompositeValues(t *testing.T) {
	listType := octosql.Type{TypeID: octosql.TypeIDList}
	listType.List.Element = &octosql.String
	objectType := octosql.Type{TypeID: octosql.TypeIDStruct}
	objectType.Struct.Fields = []octosql.StructField{
		{Name: "name", Type: octosql.String},
		{Name: "tags", Type: listType},
	}
	tupleType := octosql.Type{TypeID: octosql.TypeIDTuple}
	tupleType.Tuple.Elements = []octosql.Type{octosql.Int, octosql.Null}

	var buf bytes.Buffer
	formatter := NewCSVFormatter(&buf)
	formatter.SetSchema(physical.Schema{Fields: []physical.SchemaField{
		{Name: "tags", Type: listType},
		{Name: "object", Type: objectType},
		{Name: "pair", Type: tupleType},
		{Name: "plain", Type: octosql.String},
	}})
	tags := octosql.NewList([]octosql.Value{octosql.NewString("a, b"), octosql.NewString("quote\"")})
	values := []octosql.Value{
		tags,
		octosql.NewStruct([]octosql.Value{octosql.NewString("item"), tags}),
		octosql.NewTuple([]octosql.Value{octosql.NewInt(1 << 40), octosql.NewNull()}),
		octosql.NewString("plain, text"),
	}
	if err := formatter.Write(values); err != nil {
		t.Fatal(err)
	}
	if err := formatter.Close(); err != nil {
		t.Fatal(err)
	}

	got, err := csv.NewReader(&buf).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	want := [][]string{
		{"tags", "object", "pair", "plain"},
		{"[\"a, b\",\"quote\\\"\"]", "{\"name\":\"item\",\"tags\":[\"a, b\",\"quote\\\"\"]}", "[1099511627776,null]", "plain, text"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("CSV records = %#v, want %#v", got, want)
	}
}

func TestCSVFormatterCompositeValueRequiresSchema(t *testing.T) {
	var buf bytes.Buffer
	formatter := NewCSVFormatter(&buf)
	if err := formatter.Write([]octosql.Value{octosql.NewList(nil)}); err == nil {
		t.Fatal("expected an error for a composite value without a schema")
	}
}
