package db

import (
	"context"
	"fmt"
	"math/rand"
	"testing"
)

func BenchmarkSearch(b *testing.B) {
	for _, count := range []int{1000, 100000} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			d, err := NewVectorDB(&Config{DataDir: b.TempDir(), DimensionSize: 128, IndexType: "hnsw", Shards: 4})
			if err != nil {
				b.Fatal(err)
			}
			defer d.Close()
			rng := rand.New(rand.NewSource(42))
			ctx := context.Background()
			query := make([]float32, 128)
			for j := range query {
				query[j] = rng.Float32()
			}
			for start := 0; start < count; start += 1000 {
				var batch []*Vector
				for i := start; i < min(start+1000, count); i++ {
					data := make([]float32, 128)
					for j := range data {
						data[j] = rng.Float32()
					}
					batch = append(batch, &Vector{ID: fmt.Sprint(i), Data: data})
				}
				if err := d.BatchInsert(ctx, batch); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					if _, err := d.Search(ctx, &SearchQuery{Vector: query, TopK: 10}); err != nil {
						b.Error(err)
					}
				}
			})
		})
	}
}
func BenchmarkBatchInsert(b *testing.B) {
	d, err := NewVectorDB(&Config{DataDir: b.TempDir(), DimensionSize: 128, IndexType: "hnsw", WALEnabled: true})
	if err != nil {
		b.Fatal(err)
	}
	defer d.Close()
	var batch []*Vector
	for i := 0; i < 100; i++ {
		data := make([]float32, 128)
		data[i%128] = 1
		batch = append(batch, &Vector{ID: fmt.Sprint(i), Data: data})
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := d.BatchInsert(context.Background(), batch); err != nil {
			b.Fatal(err)
		}
	}
}
