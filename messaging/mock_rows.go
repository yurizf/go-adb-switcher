package messaging

import (
	"fmt"
	"reflect"
	"time"
)

// db, err := sql.Open("postgres", "postgresql://name:password@postgres:5432/tests")
var inField = []int64{1, 2, 3, 4, 5}
var strField = []string{"A", "מקלד בעברית", "لوحة المفاتيح العربية", "我们能在周", "今 いま 私 わたし は 東京 とうきょう に", "영어에서 한국어로 번역"}
var flField = []float64{2.12, 3.62, 4.12, 4.47, 5.30}
var byteaField = [][]byte{[]byte{1, 2, 3, 5}, []byte{10, 9, 11, 12, 7}, []byte{1, 2, 3, 5}, []byte{1, 2, 3, 5}, []byte{10, 9, 11, 12, 7}}
var timeField = []time.Time{
	time.Date(2020, 1, 2, 3, 4, 5, 6, time.UTC),
	time.Date(2021, 1, 2, 3, 4, 5, 6, time.UTC),
	time.Date(2022, 1, 2, 3, 4, 5, 6, time.UTC),
	time.Date(2023, 1, 2, 3, 4, 5, 6, time.UTC),
	time.Date(2024, 1, 2, 3, 4, 5, 6, time.UTC),
}

type mockRows struct {
	recordNum int
}

func (mr *mockRows) Next() bool {
	if mr.recordNum < len(inField)-1 {
		mr.recordNum++
		return true
	}
	return false
}

func (mr *mockRows) Scan(dest ...any) error {
	*(dest[0].(*any)) = inField[mr.recordNum]
	*(dest[1].(*any)) = strField[mr.recordNum]
	*(dest[2].(*any)) = flField[mr.recordNum]
	*(dest[3].(*any)) = byteaField[mr.recordNum]
	*(dest[4].(*any)) = timeField[mr.recordNum]
	return nil
}

func (mr *mockRows) Close() error {
	return nil
}

func (mr *mockRows) Columns() ([]string, error) {
	if mr.recordNum >= len(inField)-1 {
		return nil, fmt.Errorf("mr.recordNum is out of range")
	}

	return []string{"A", "B", "C", "D", "E"}, nil
}

func (mr *mockRows) Err() error {
	return nil
}

func (mr *mockRows) Fields() ([]Field, error) {
	fields := make([]Field, 5)
	// values below are real as received from running a simple test program
	fields[0] = Field{
		Name: "A",
		Type: Type{
			Name: "int",
			Size: 8,
			Kind: reflect.Int,
		},
	}
	fields[1] = Field{
		Name: "B",
		Type: Type{
			Name: "string",
			Size: 16,
			Kind: reflect.String,
		},
	}
	fields[2] = Field{
		Name: "C",
		Type: Type{
			Name: "float64",
			Size: 8,
			Kind: reflect.Float64,
		},
	}
	fields[3] = Field{
		Name: "D",
		Type: Type{
			Name: "",
			Size: 24,
			Kind: reflect.Slice,
		},
	}
	fields[4] = Field{
		Name: "E",
		Type: Type{
			Name:    "Time",
			PkgPath: "time",
			Size:    24,
			Kind:    reflect.Struct,
		},
	}
	return fields, nil
}
