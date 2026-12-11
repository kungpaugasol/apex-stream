package main

import (
	"testing"

	marketdatav1 "github.com/kungpaugasol/apex-stream/internal/marketdata/v1"
	"google.golang.org/protobuf/proto"
)

func TestInvalidProtobufFailsDecode(t *testing.T) {
	for _, size := range []int{2, 16, 64, 256} {
		value := invalidProtobuf(size, 0)
		if len(value) != size {
			t.Fatalf("len = %d, want %d", len(value), size)
		}
		trade := &marketdatav1.Trade{}
		if err := proto.Unmarshal(value, trade); err == nil {
			t.Fatalf("size %d decoded without error; poison payload is valid protobuf", size)
		}
	}
}
