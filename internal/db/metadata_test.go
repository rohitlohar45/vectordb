package db

import (
	"reflect"
	"sort"
	"strings"
	"testing"
)

func TestMetadataQueriesAndUpdates(t *testing.T) {
	me := NewMetadataEngine()
	me.AddVector(&Vector{ID: "a", Namespace: "one", Metadata: map[string]interface{}{"n": 1, "nullable": nil, "long": strings.Repeat("x", 2000)}})
	me.AddVector(&Vector{ID: "b", Namespace: "one", Metadata: map[string]interface{}{"n": 2.0, "tag": "b"}})
	me.AddVector(&Vector{ID: "c", Namespace: "two", Metadata: map[string]interface{}{"tag": "c"}})
	tests := []struct {
		filter map[string]interface{}
		want   []string
	}{
		{nil, []string{"a", "b", "c"}},
		{map[string]interface{}{"n": 1.0}, []string{"a"}},
		{map[string]interface{}{"n": map[string]interface{}{"$ne": 1}}, []string{"b"}},
		{map[string]interface{}{"n": map[string]interface{}{"$gt": 1}}, []string{"b"}},
		{map[string]interface{}{"n": map[string]interface{}{"$gte": 1}}, []string{"a", "b"}},
		{map[string]interface{}{"n": map[string]interface{}{"$lt": 2}}, []string{"a"}},
		{map[string]interface{}{"n": map[string]interface{}{"$lte": 2}}, []string{"a", "b"}},
		{map[string]interface{}{"nullable": map[string]interface{}{"$exists": true}}, []string{"a"}},
		{map[string]interface{}{"nullable": map[string]interface{}{"$exists": false}}, []string{"b", "c"}},
		{map[string]interface{}{"nullable": map[string]interface{}{"$nexists": true}}, []string{"b", "c"}},
		{map[string]interface{}{"nullable": map[string]interface{}{"$nexists": false}}, []string{"a"}},
		{map[string]interface{}{"long": strings.Repeat("x", 2000)}, []string{"a"}},
		{map[string]interface{}{"tag": "c", "n": 2}, nil},
	}
	for _, tc := range tests {
		if err := ValidateFilter(tc.filter); err != nil {
			t.Fatal(err)
		}
		got := me.Query(tc.filter)
		sort.Strings(got)
		if len(got) != len(tc.want) || len(got) > 0 && !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("filter %v: got %v want %v", tc.filter, got, tc.want)
		}
	}
	if got := me.Filter("two", map[string]interface{}{"tag": "c"}); len(got) != 1 || got[0] != "c" {
		t.Fatal("namespace filter", got)
	}
	me.UpdateVector(&Vector{ID: "b", Namespace: "one", Metadata: map[string]interface{}{"n": 3}})
	if got := me.Query(map[string]interface{}{"n": 2}); len(got) != 0 {
		t.Fatal("stale metadata after update")
	}
	me.DeleteVector("a")
	if got := me.Query(map[string]interface{}{"nullable": map[string]interface{}{"$exists": true}}); len(got) != 0 {
		t.Fatal("stale metadata after deletion")
	}
	for _, filter := range []map[string]interface{}{{"n": map[string]interface{}{"$bad": 1}}, {"n": map[string]interface{}{"$gt": "x"}}, {"n": map[string]interface{}{"$exists": 1}}, {"n": map[string]interface{}{"gt": 1}}, {"n": map[string]interface{}{}}} {
		if err := ValidateFilter(filter); err == nil {
			t.Fatal("invalid filter accepted", filter)
		}
	}
}

func TestMetadataSetAndDelete(t *testing.T) {
	me := NewMetadataEngine()
	me.Set("x", map[string]interface{}{"tags": []interface{}{"one", "two"}, "object": map[string]interface{}{"k": "v"}})
	if m, ok := me.Get("x"); !ok || len(m) != 2 {
		t.Fatal("metadata not retained")
	}
	if ids := me.Query(map[string]interface{}{"tags": map[string]interface{}{"$eq": []interface{}{"one", "two"}}}); len(ids) != 1 {
		t.Fatal("array equality")
	}
	me.Set("x", map[string]interface{}{"tags": "updated"})
	if ids := me.Query(map[string]interface{}{"tags": "updated"}); len(ids) != 1 {
		t.Fatal("updated metadata missing")
	}
	me.Delete("x")
	if _, ok := me.Get("x"); ok {
		t.Fatal("metadata deletion failed")
	}
}
