package server

import (
	"context"
	"rohitlohar45/vectordb/pkg"
)

type Backend interface {
	Insert(context.Context, *vectordb.Vector) error
	Update(context.Context, *vectordb.Vector) error
	BatchInsert(context.Context, []*vectordb.Vector) error
	BatchDelete(context.Context, []string, string) error
	Search(context.Context, *vectordb.SearchQuery) ([]*vectordb.SearchResult, error)
	Delete(context.Context, string, string) error
	GetStats() *vectordb.IndexStats
	Health(context.Context) error
}
