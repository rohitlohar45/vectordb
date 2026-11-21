package main

import (
	"testing"
	"time"
)

func TestPerOperationP99UsesTailSample(t *testing.T) {
	if got := operationP99(nil); got != 0 {
		t.Fatal(got)
	}
	if got := operationP99([][]int64{{1, 2, 3}, {4, 5, 100}}); got != 100*time.Nanosecond {
		t.Fatalf("tail latency understated: %v", got)
	}
	values := make([]int64, 100)
	for i := range values {
		values[i] = int64(i + 1)
	}
	if got := operationP99([][]int64{values}); got != 99*time.Nanosecond {
		t.Fatal(got)
	}
}
