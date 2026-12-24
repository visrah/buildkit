package leaseutil

import (
	"context"

	ctdmetadata "github.com/containerd/containerd/v2/core/metadata"
	"github.com/containerd/containerd/v2/core/metadata/boltutil"
	bolt "go.etcd.io/bbolt"
)

// MetadataTransactions returns the TransactionFunc for a lease manager that
// stores its leases in db.
func MetadataTransactions(db *ctdmetadata.DB) TransactionFunc {
	return func(ctx context.Context, fn func(context.Context) error) error {
		return db.Update(func(tx *bolt.Tx) error {
			return fn(boltutil.WithTransaction(ctx, tx))
		})
	}
}
