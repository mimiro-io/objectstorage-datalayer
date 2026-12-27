package store

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/s3/s3manager"
	"github.com/franela/goblin"
	"github.com/mimiro-io/internal-go-util/pkg/uda"
	"go.uber.org/zap"

	"github.com/mimiro-io/objectstorage-datalayer/internal/conf"
)

func TestS3ParquetFullSync(t *testing.T) {
	g := goblin.Goblin(t)
	g.Describe("A parquet fullsync to s3", func() {
		var server *httptest.Server
		var stored int32
		var status int
		var storage *S3Storage

		entity := func(id string, props map[string]interface{}) []*uda.Entity {
			return []*uda.Entity{{ID: id, Properties: props}}
		}
		valid := map[string]interface{}{"ns0:name": "Hank"}
		invalid := map[string]interface{}{"ns0:other": "Hank"}

		g.BeforeEach(func() {
			atomic.StoreInt32(&stored, 0)
			status = http.StatusOK
			server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPut && status == http.StatusOK {
					atomic.AddInt32(&stored, 1)
				}
				w.WriteHeader(status)
			}))
			sess, err := session.NewSession(&aws.Config{
				Credentials:      credentials.NewStaticCredentials("key", "secret", ""),
				S3ForcePathStyle: aws.Bool(true),
				Region:           aws.String("eu-west-1"),
				Endpoint:         aws.String(server.URL),
			})
			g.Assert(err).IsNil()
			storage = &S3Storage{
				logger:   zap.NewNop().Sugar(),
				env:      &conf.Env{},
				dataset:  "testds",
				uploader: s3manager.NewUploader(sess),
				config: conf.StorageBackend{
					Properties: conf.PropertiesMapping{Bucket: aws.String("bucket")},
					ParquetConfig: &conf.ParquetConfig{SchemaDefinition: `message test {
						required binary id (STRING);
						required binary name (STRING);
					}`},
				},
			}
		})
		g.AfterEach(func() { server.Close() })

		g.It("Should store the file when all entities are valid", func() {
			g.Assert(storage.StoreEntitiesFullSync(FullSyncState{Id: "1", Start: true}, entity("ns0:1", valid))).IsNil()
			g.Assert(storage.StoreEntitiesFullSync(FullSyncState{Id: "1", End: true}, nil)).IsNil()
			g.Assert(atomic.LoadInt32(&stored)).Equal(int32(1))
		})

		g.It("Should fail and store nothing when a required column is missing", func() {
			g.Assert(storage.StoreEntitiesFullSync(FullSyncState{Id: "1", Start: true}, entity("ns0:1", valid))).IsNil()
			g.Assert(storage.StoreEntitiesFullSync(FullSyncState{Id: "1"}, entity("ns0:2", invalid))).IsNotNil()
			g.Assert(storage.StoreEntitiesFullSync(FullSyncState{Id: "1", End: true}, nil)).IsNotNil()
			g.Assert(atomic.LoadInt32(&stored)).Equal(int32(0))

			// a new fullsync works again
			g.Assert(storage.StoreEntitiesFullSync(FullSyncState{Id: "2", Start: true}, entity("ns0:1", valid))).IsNil()
			g.Assert(storage.StoreEntitiesFullSync(FullSyncState{Id: "2", End: true}, nil)).IsNil()
			g.Assert(atomic.LoadInt32(&stored)).Equal(int32(1))
		})

		g.It("Should report a failed upload when the fullsync ends", func() {
			status = http.StatusForbidden
			g.Assert(storage.StoreEntitiesFullSync(FullSyncState{Id: "1", Start: true}, entity("ns0:1", valid))).IsNil()
			g.Assert(storage.StoreEntitiesFullSync(FullSyncState{Id: "1", End: true}, nil)).IsNotNil()
		})
	})
}
