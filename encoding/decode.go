package encoding

import (
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

var ErrNotReady = errors.New("query is still running...")

type Consumer struct {
	records        map[string][]*Row //use pointers to know if we received n-th record
	headers        map[string]Header
	totalCnt       map[string]int
	count          map[string]int
	footerReceived map[string]bool
	headerReceived map[string]bool
}

// Note: this initial implementation is not thread safe
// we will later make it thread safe so that once the first
// message of the sequence is received and we determined the msg ID
// you could get an instance of Rows interface and do Next() in
// a separate thread
type MessageReceiver interface {
	// something reads a message off the wire
	// and calls Consume(msg bytes)
	// which returns message ID, completion, error
	Consume(buf []byte) (string, bool, error)
	GetRows(id string) (Rows, error)
}

func wrongTypeError(err error) bool {
	str := err.Error()
	if strings.Contains(str, " type") &&
		!strings.Contains(str, "bad data") &&
		!strings.Contains(str, "invalid") {
		return true
	}
	return false
}

func (c *Consumer) newMessage(id string) {
	c.records[id] = make([]*Row, 1024)
	c.totalCnt[id] = 0
	c.count[id] = 0
}

func (c *Consumer) complete(id string) bool {
	return c.headerReceived[id] && c.footerReceived[id] && c.count[id] == c.totalCnt[id]
}

// TODO: change records slice to slice-on-disk cuz can be long
func (c *Consumer) Consume(buf []byte) (string, bool, error) {
	h := &Header{}
	// reader := bytes.NewReader(buf)
	err := gob.NewDecoder(bytes.NewBuffer(buf)).Decode(h)
	if err != nil && !wrongTypeError(err) {
		return "", false, err
	}
	if err == nil {
		_, ok := c.records[h.HID]
		if !ok {
			c.newMessage(h.HID)
		}
		c.headerReceived[h.HID] = true
		c.headers[h.HID] = *h
		return h.HID, false, nil
	}

	f := &Footer{}
	err = gob.NewDecoder(bytes.NewReader(buf)).Decode(f)
	if err != nil && !wrongTypeError(err) {
		return "", false, err
	}
	if err == nil {
		_, ok := c.records[f.FID]
		if !ok {
			c.newMessage(f.FID)
			c.totalCnt[f.FID] = f.TotalCount
			c.footerReceived[f.FID] = true
		}
		return f.FID, c.complete(f.FID), nil
	}

	r := &Row{}
	err = gob.NewDecoder(bytes.NewReader(buf)).Decode(r)
	if err != nil {
		return "", false, err
	}
	records, ok := c.records[r.ID]
	if !ok {
		c.newMessage(r.ID)
		records = c.records[r.ID]
	}

	if r.Number >= len(records) {
		records = make([]*Row, r.Number+1)
		for i := range c.records[r.ID] {
			records[i] = c.records[r.ID][i]
		}
		c.records[r.ID] = records
	}

	c.records[r.ID][r.Number] = r
	c.count[r.ID]++

	if c.complete(r.ID) {
		// if the actual number of records < initially allocated array
		rows := make([]*Row, c.count[r.ID])
		for i := range rows {
			rows[i] = records[i]
		}
		c.records[r.ID] = rows
	}

	return r.ID, c.complete(r.ID), nil
}

func (c *Consumer) GetRows(id string) (Rows, error) {
	_, ok := c.records[id]
	if !ok {
		return nil, fmt.Errorf("no info on query %s", id)
	}

	if c.complete(id) {
		return &RowsImpl{
			current: -1,
			id:      id,
			fields:  c.headers[id].Fields,
			records: c.records[id],
		}, nil
	}
	return nil, ErrNotReady
}

type RowsImpl struct {
	current int
	id      string
	fields  []string
	records []*Row
}

func (r *RowsImpl) Next() bool {
	r.current++
	return r.current < len(r.records)
}

func (r *RowsImpl) Scan(dest ...any) error {
	if r.current >= len(r.records) {
		return fmt.Errorf("reached the end of the rows set")
	}

	record := r.records[r.current]

	if len(dest) != len(record.Fields) {
		return fmt.Errorf("expected %d fields, got %d", len(record.Fields), len(dest))
	}

	for i := range dest {
		err := assign(dest[i], record.Fields[i])
		if err != nil {
			return err
		}
	}
	return nil
}

func (r *RowsImpl) Close() error {
	return nil
}

func (r *RowsImpl) Columns() ([]string, error) {
	return r.fields, nil
}

func NewConsumer() MessageReceiver {
	return &Consumer{
		records:        make(map[string][]*Row),
		headers:        make(map[string]Header),
		totalCnt:       make(map[string]int),
		count:          make(map[string]int),
		footerReceived: make(map[string]bool),
		headerReceived: make(map[string]bool),
	}
}

// https://go101.org/article/type-system-overview.html
type Integer interface {
	int | int8 | int16 | int32 | int64 |
		uint | uint8 | uint16 | uint32 | uint64
}
type Float interface {
	float32 | float64
}

type Time interface {
	time.Time | time.Duration
}

func assignInt[T Integer](d *T, s any) error {
	var str string
	var x T

	switch v := s.(type) {
	case int, int8, uint8, int16, uint16, int32, uint32, int64, uint64, uint:
		str = fmt.Sprintf("%d", v)
	case string:
		str = v
	default:
		return fmt.Errorf("integer exepcted, got: %v", s)
	}

	i64, err := strconv.ParseInt(str, 10, 64)
	if err != nil {
		return fmt.Errorf("Integer exepcted, got: %s", str)
	}

	x = T(i64)
	if int64(x) == i64 {
		*d = x
		return nil
	}
	return fmt.Errorf("overflow for %T: %v", *d, s)
}

func assignFloat[T Float](d *T, s any) error {
	var str string
	var x T

	switch v := s.(type) {
	case float32, float64:
		str = fmt.Sprintf("%v", v)
	case string:
		str = v
	default:
		return fmt.Errorf("float exepcted, got: %v", s)
	}

	f64, err := strconv.ParseFloat(str, 64)
	if err != nil {
		return fmt.Errorf("Float exepcted, got: %s", str)
	}

	x = T(f64)
	if float64(x) == f64 {
		*d = x
		return nil
	}
	return fmt.Errorf("overflow for %T: %v", *d, s)
}

func assignString(d *string, s any) error {
	switch v := s.(type) {
	case string:
		*d = fmt.Sprintf("%v", v)
		return nil
	default:
		return fmt.Errorf("string exepcted, got: %T", v)

	}
}

func assignBytes(d *[]byte, s any) error {
	switch v := s.(type) {
	case []byte:
		*d = v
		return nil
	default:
		return fmt.Errorf("byte array expected, got: %T", v)

	}
}

var Layouts = []string{
	time.Layout,
	time.ANSIC,
	time.UnixDate,
	time.RubyDate,
	time.RFC822Z,
	time.RFC850,
	time.RFC1123Z,
	time.RFC3339,
	time.RFC3339Nano,
	time.Kitchen,
	time.Stamp,
	time.StampMilli,
	time.StampMicro,
	time.StampNano,
}

func assign(dest, src any) error {
	// deliberately not using reflect
	// 	 stupid: if we continue with *int8, *uint8, *int16, assignInt can't infer.
	//	probably because it infers it at compile time
	//	//
	switch v := dest.(type) {
	// integers
	case *int:
		return assignInt(v, src)
	case *uint:
		return assignInt(v, src)
	case *int8:
		return assignInt(v, src)
	case *uint8:
		return assignInt(v, src)
	case *int16:
		return assignInt(v, src)
	case *uint16:
		return assignInt(v, src)
	case *int32:
		return assignInt(v, src)
	case *uint32:
		return assignInt(v, src)
	case *int64:
		return assignInt(v, src)
	case *uint64:
		return assignInt(v, src)
	// floats
	case *float32:
		return assignFloat(v, src)
	case *float64:
		return assignFloat(v, src)

	// string
	case *string:
		return assignString(v, src)
	case *[]byte:
		return assignBytes(v, src)
	// 	time
	case *time.Time:
		t, ok := src.(time.Time)
		if ok {
			*v = t
			return nil
		}
		str, ok := src.(string)
		if ok {
			for _, layout := range Layouts {
				t, err := time.Parse(layout, str)
				if err == nil {
					*v = t
					return nil
				}
			}
			return fmt.Errorf("not a valid time string: %s", str)
		}
		return fmt.Errorf("invalid type for time: %T", src)

	case *time.Duration:
		t, ok := src.(time.Duration)
		if ok {
			*v = t
			return nil
		}
		str, ok := src.(string)
		if ok {
			t, err := time.ParseDuration(str)
			if err != nil {
				return fmt.Errorf("not a valid duration: %s", str)
			}
			*v = t
			return nil
		}
		return fmt.Errorf("invalid type for time duration: %T", src)
	default:
		return fmt.Errorf("unsupported target type: %T", v)
	}
}
