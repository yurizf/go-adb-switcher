package encoding

import (
	"bytes"
	"database/sql"
	"encoding/gob"
	"fmt"
	"testing"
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

func (mockRows *mockRows) Next() bool {
	if mockRows.recordNum < len(inField)-1 {
		mockRows.recordNum++
		return true
	}
	return false
}

func (mockRows *mockRows) Scan(dest ...any) error {
	*(dest[0].(*any)) = inField[mockRows.recordNum]
	*(dest[1].(*any)) = strField[mockRows.recordNum]
	*(dest[2].(*any)) = flField[mockRows.recordNum]
	*(dest[3].(*any)) = byteaField[mockRows.recordNum]
	*(dest[4].(*any)) = timeField[mockRows.recordNum]
	return nil
}

func (mockRows *mockRows) Close() error {
	return nil
}

func (mockRows *mockRows) Columns() ([]string, error) {
	if mockRows.recordNum >= len(inField)-1 {
		return nil, fmt.Errorf("mockRows.recordNum is out of range")
	}

	return []string{"A", "B", "C", "D", "E"}, nil
}

func produce(t *testing.T, p MessageBuilder, rows Rows) ([]*bytes.Buffer, error) {
	payload := make([]*bytes.Buffer, len(inField)+1)
	cnt := 0
	b, err := p.Header(rows)
	if err != nil {
		t.Fatal(err)
	}
	payload[cnt] = b
	cnt++
	for {
		b, err = p.Next(rows)
		if err != nil {
			t.Logf("error on record # %d: %s", cnt, err.Error())
			break
		}
		payload[cnt] = b
		cnt++
	}
	return payload, err
}

func TestSendReceive(t *testing.T) {
	t.Logf("drivers %v", sql.Drivers())
	initGOB()

	p := &Producer{id: "test"}
	rows := &mockRows{-1}

	payload, _ := produce(t, p, rows)

	for i := range payload {
		t.Logf(payload[i].String())
	}
	footer := Footer{"test", len(payload) - 1}
	buf := new(bytes.Buffer)
	if err := gob.NewEncoder(buf).Encode(footer); err != nil {
		t.Fatal(err)
	}
	payload = append(payload, buf)

	// test messages coming out of order
	c := NewConsumer()
	// consume footer
	_, complete, err := c.Consume(payload[6].Bytes())
	if complete {
		t.Fatal("complete after receiving just footer")
	}
	if err != nil {
		t.Fatal("footer consumed ", err)
	}
	_, err = c.GetRows("test")
	if err != ErrNotReady {
		t.Fatal("GetRows after footer only: expected ErrNotReady, got ", err)
	}

	t.Logf("\n\n ---- Consumer testing --- \n\n")
	// consume last record
	_, complete, err = c.Consume(payload[5].Bytes())
	if complete {
		t.Fatal("complete after receiving just footer")
	}
	if err != nil {
		t.Fatal("last record consumed ", err)
	}
	_, err = c.GetRows("test")
	if err != ErrNotReady {
		t.Fatal("GetRows after footer only: expected ErrNotReady, got ", err)
	}
	// consume header
	_, complete, err = c.Consume(payload[0].Bytes())
	if complete {
		t.Fatal("complete after receiving just footer")
	}
	if err != nil {
		t.Fatal("last record consumed ", err)
	}
	_, err = c.GetRows("test")
	if err != ErrNotReady {
		t.Fatal("GetRows after footer only: expected ErrNotReady, got ", err)
	}

	for _, i := range []int{1, 2, 3, 4} {
		_, complete, err = c.Consume(payload[i].Bytes())
		if err != nil {
			t.Fatal("record consumed:", i, err)
		}
	}

	crows, err := c.GetRows("test")
	if err != nil {
		t.Fatal("GetRows:", err)
	}

	i := 0
	for crows.Next() {
		f1 := int64(0)
		f2 := "string"
		f3 := float64(0.0)
		f4 := make([]byte, 1024)
		f5 := time.Now()

		err = crows.Scan(&f1, &f2, &f3, &f4, &f5)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("f1:[%d] f2:[%s] f3:[%.2f] f4:[%v] f5:[%v]", f1, f2, f3, f4, f5)

		if f1 != inField[i] {
			t.Fatal(fmt.Sprintf("received value %d not equal to expected %d", f1, inField[i]))
		}

		if f2 != strField[i] {
			t.Fatal(fmt.Sprintf("received value %s not equal to expected %s", f2, strField[i]))
		}

		if f3 != flField[i] {
			t.Fatal(fmt.Sprintf("received value %.4f not equal to expected %.4f", f3, flField[i]))
		}

		for i, v := range byteaField[i] {
			if i > len(f4)-1 || v != f4[i] {
				t.Fatal(fmt.Sprintf("received value %x not equal to expected %x", f4, byteaField[i]))
			}
		}

		if !timeField[i].Equal(f5) {
			t.Fatal(fmt.Sprintf("received value %s not equal to expected %s", f5.Format(time.RFC3339Nano), timeField[i].Format(time.RFC3339Nano)))
		}

		i++
	}
	rows.Close()

}
