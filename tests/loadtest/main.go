// Command loadtest measures offered load, completed throughput, latency and errors.
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	pb "rohitlohar45/vectordb/api/gen/vectordb/v1"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func run() error {
	addr := flag.String("addr", "127.0.0.1:8080", "gRPC endpoint")
	duration := flag.Duration("duration", 30*time.Second, "Measured duration")
	rps := flag.Int("rps", 1000, "Offered requests per second")
	workers := flag.Int("concurrency", 64, "Maximum concurrent requests")
	connections := flag.Int("connections", 4, "Pooled HTTP/2 connections")
	dimension := flag.Int("dimension", 128, "Vector dimension")
	count := flag.Int("vectors", 10000, "Vectors to seed before measurement; zero skips seeding")
	writes := flag.Int("write-percent", 0, "Percentage of measured writes")
	topK := flag.Int("top-k", 10, "Search result count")
	maxP99 := flag.Duration("max-p99", 0, "Fail if measured p99 exceeds this value")
	maxError := flag.Float64("max-error-rate", .001, "Fail if errors or dropped requests exceed this fraction")
	caPath := flag.String("tls-ca", "", "Trusted server CA; enables TLS")
	cpuProfile := flag.String("cpu-profile", "", "Optional generator CPU profile path")
	flag.Parse()
	if *rps < 1 || *workers < 1 || *connections < 1 || *dimension < 1 || *duration <= 0 || *count < 0 || *writes < 0 || *writes > 100 || *topK < 1 || *topK > 1000 || *maxError < 0 || *maxError > 1 {
		return fmt.Errorf("invalid load parameters")
	}
	stopProfile, err := profile(*cpuProfile)
	if err != nil {
		return err
	}
	defer stopProfile()
	var creds credentials.TransportCredentials = insecure.NewCredentials()
	if *caPath != "" {
		data, err := os.ReadFile(*caPath)
		if err != nil {
			return err
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(data) {
			return fmt.Errorf("invalid CA")
		}
		creds = credentials.NewTLS(&tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13})
	}
	clients := make([]pb.VectorServiceClient, *connections)
	for i := range clients {
		conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(creds))
		if err != nil {
			return err
		}
		defer conn.Close()
		clients[i] = pb.NewVectorServiceClient(conn)
	}
	base := context.Background()
	if token := os.Getenv("VECTORDB_API_TOKEN"); token != "" {
		base = metadata.AppendToOutgoingContext(base, "authorization", "Bearer "+token)
	}
	rng := rand.New(rand.NewSource(42))
	query := make([]float32, *dimension)
	for i := range query {
		query[i] = rng.Float32()
	}
	runID := fmt.Sprint(time.Now().UnixNano())
	for first := 0; first < *count; first += 100 {
		batch := &pb.BatchInsertRequest{}
		for i := first; i < min(first+100, *count); i++ {
			data := make([]float32, *dimension)
			for j := range data {
				data[j] = rng.Float32()
			}
			batch.Vectors = append(batch.Vectors, &pb.Vector{Id: fmt.Sprintf("seed-%d", i), Namespace: "benchmark", Data: data})
		}
		ctx, cancel := context.WithTimeout(base, 30*time.Second)
		_, err := clients[0].BatchInsert(ctx, batch)
		cancel()
		if err != nil {
			return fmt.Errorf("seed: %w", err)
		}
	}
	type job struct {
		due time.Time
		id  int64
	}
	queue := make(chan job, *workers*2)
	samples := make([][]int64, *workers)
	var success, failures atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < *workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			client := clients[i%len(clients)]
			local := make([]int64, 0)
			for job := range queue {
				ctx, cancel := context.WithTimeout(base, 5*time.Second)
				var err error
				if job.id%100 < int64(*writes) {
					_, err = client.Insert(ctx, &pb.InsertRequest{Vector: &pb.Vector{Id: fmt.Sprintf("write-%s-%d", runID, job.id), Namespace: "benchmark", Data: query}})
				} else {
					_, err = client.Search(ctx, &pb.SearchRequest{Vector: query, Namespace: "benchmark", TopK: int32(*topK)})
				}
				cancel()
				local = append(local, time.Since(job.due).Nanoseconds())
				if err != nil {
					failures.Add(1)
				} else {
					success.Add(1)
				}
			}
			samples[i] = local
		}(i)
	}
	start := time.Now()
	deadline := start.Add(*duration)
	ticker := time.NewTicker(time.Millisecond)
	var offered, dropped int64
	for now := range ticker.C {
		end := minTime(now, deadline)
		expected := int64(end.Sub(start).Seconds() * float64(*rps))
		for offered < expected {
			due := start.Add(time.Duration(float64(offered) * float64(time.Second) / float64(*rps)))
			j := job{due: due, id: offered}
			select {
			case queue <- j:
			default:
				dropped++
			}
			offered++
		}
		if !now.Before(deadline) {
			break
		}
	}
	ticker.Stop()
	close(queue)
	wg.Wait()
	elapsed := time.Since(start)
	var all []int64
	for _, part := range samples {
		all = append(all, part...)
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	percentile := func(p float64) time.Duration {
		if len(all) == 0 {
			return 0
		}
		return time.Duration(all[min(len(all)-1, int(p*float64(len(all)-1)))])
	}
	p99 := percentile(.99)
	errorRate := float64(failures.Load()+dropped) / float64(max(1, offered))
	report := map[string]interface{}{"offered": offered, "completed": success.Load() + failures.Load(), "successful": success.Load(), "failed": failures.Load(), "dropped": dropped, "successful_rps": float64(success.Load()) / elapsed.Seconds(), "elapsed_seconds": elapsed.Seconds(), "p50_ms": float64(percentile(.5)) / float64(time.Millisecond), "p95_ms": float64(percentile(.95)) / float64(time.Millisecond), "p99_ms": float64(p99) / float64(time.Millisecond), "error_rate": errorRate, "dimension": *dimension, "seed_vectors": *count, "write_percent": *writes}
	if err := json.NewEncoder(os.Stdout).Encode(report); err != nil {
		return err
	}
	if success.Load() == 0 || errorRate > *maxError || *maxP99 > 0 && p99 > *maxP99 {
		return fmt.Errorf("load acceptance thresholds failed")
	}
	return nil
}
func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}
