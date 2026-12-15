package recon

import (
	"reflect"
	"testing"
)

func TestDiff(t *testing.T) {
	expected := map[string]int64{
		"ok":       500,
		"failed":   0,   // failed payment: no money may have moved
		"missing":  700, // completed, never credited
		"mismatch": 100,
		"inflight": 300,
	}
	actual := map[string]int64{
		"ok":       500,
		"failed":   0,
		"mismatch": 90,
		"orphan":   250, // ledger row nobody owns
		"inflight": 0,
	}
	got := Diff(expected, actual, map[string]bool{"inflight": true})
	want := []Mismatch{
		{ID: "mismatch", Expected: 100, Actual: 90},
		{ID: "missing", Expected: 700, Actual: 0},
		{ID: "orphan", Expected: 0, Actual: 250},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Diff = %+v\nwant  %+v", got, want)
	}
	if got := Diff(map[string]int64{"a": 1}, map[string]int64{"a": 1}, nil); got != nil {
		t.Fatalf("clean books reported %+v", got)
	}
}
