package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	_ "net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/DataDog/datadog-go/statsd"
	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/aws/aws-sdk-go/service/s3/s3manager"
	"github.com/google/uuid"
	datahub "github.com/mimiro-io/datahub-client-sdk-go"
	egdm "github.com/mimiro-io/entity-graph-data-model"
	"github.com/mimiro-io/internal-go-util/pkg/uda"
	"go.uber.org/zap"

	"github.com/mimiro-io/objectstorage-datalayer/internal/conf"
	"github.com/mimiro-io/objectstorage-datalayer/internal/encoder"
	"github.com/mimiro-io/objectstorage-datalayer/internal/schema"
)

type S3Storage struct {
	logger            *zap.SugaredLogger
	env               *conf.Env
	config            conf.StorageBackend
	datahubAuthConfig conf.DatahubAuthConfig
	dataset           string
	statsd            statsd.ClientInterface
	uploader          *s3manager.Uploader
	downloader        *s3manager.Downloader
	writer            encoder.EncodingEntityWriter
	reader            *io.PipeReader
	fullsyncId        string
	waitGroup         sync.WaitGroup
	cancelFunc        context.CancelFunc
	fullsyncTimout    *time.Timer
	uploadErr         error // result of the fullsync upload, valid once waitGroup is done
}
type sequentialWriter struct {
	w io.Writer
}

func (sw sequentialWriter) WriteAt(p []byte, offset int64) (n int, err error) {
	// ignore 'offset' because we forced sequential downloads
	return sw.w.Write(p)
}

func (s3s *S3Storage) GetEntities() (io.Reader, error) {
	reader, writer := io.Pipe()
	properties := s3s.config.Properties
	//var key string
	var files []string
	if properties.ResourceName != nil {
		if properties.CustomResourcePath != nil && *properties.CustomResourcePath {
			//key = fmt.Sprintf("%s", *properties.ResourceName)
			since := ""
			fileObjs, err := s3s.findObjects("entities", since)
			if err != nil {
				return nil, err
			}
			for _, f := range fileObjs {
				files = append(files, f.FilePath)
			}
		} else {
			//key = s3s.fullSyncFixedKey()
			files = append(files, s3s.fullSyncFixedKey())
		}
	} else {
		keyPointer, err := s3s.findNewestKey("entities")
		if err != nil {
			return nil, err
		}
		//key = *keyPointer
		files = append(files, *keyPointer)
	}
	go func() {
		defer func() {
			_ = writer.Close()
		}()
		for _, file := range files {
			readTotal, err := s3s.downloader.Download(
				sequentialWriter{writer}, &s3.GetObjectInput{
					Bucket: aws.String(*properties.Bucket),
					Key:    aws.String(file),
				},
			)
			s3s.logger.Infof("read %v bytes total from s3 file %v", readTotal, file)
			if err != nil {
				s3s.logger.Error(err)
				_ = reader.CloseWithError(err)
				break
			}
		}
	}()
	return encoder.NewEntityDecoder(s3s.config, reader, "", s3s.logger, true)
}

func (s3s *S3Storage) GetChanges(since string) (io.Reader, error) {
	reader, writer := io.Pipe()
	properties := s3s.config.Properties

	files, err := s3s.findObjects("changes", since)
	s3s.logger.Debugf("Files found:\n%s", files)
	if err != nil {
		return nil, err
	}
	latestLastModified := ""
	for _, file := range files {
		if file.LastModified > latestLastModified {
			latestLastModified = file.LastModified
		}
	}
	go func() {
		defer func() {
			_ = writer.Close()
		}()
		w := sequentialWriter{writer}
		for _, fileObj := range files {
			s3s.logger.Debugf("Comparing since values - file lastmodified: %v , request since: %v", fileObj.LastModified, since)
			if fileObj.LastModified > since {
				latestLastModified = fileObj.LastModified
				readTotal, err := s3s.downloader.Download(
					w, &s3.GetObjectInput{
						Bucket: aws.String(*properties.Bucket),
						Key:    aws.String(fileObj.FilePath),
					},
				)
				s3s.logger.Infof("read %v bytes total from s3 file %v", readTotal, fileObj.FilePath)
				if err != nil {
					s3s.logger.Error(err)
					_ = reader.CloseWithError(err)
					break
				}
			}
		}
	}()
	return encoder.NewEntityDecoder(s3s.config, reader, latestLastModified, s3s.logger, false)
}

func (s3s *S3Storage) ExportSchema() error {
	if s3s.config.ParquetConfig != nil {
		for _, folder := range []string{"changes", "latest"} {
			targetLocation := fmt.Sprintf("s3://%v/datasets/%v/%v/",
				*s3s.config.Properties.Bucket,
				s3s.config.Dataset,
				folder)
			gen, err := schema.NewParquetAthenaSqlBuilder(s3s.config.Dataset,
				s3s.config.ParquetConfig.SchemaDefinition,
				targetLocation)
			if err != nil {
				return err
			}
			gen.WithSnappyCompression()
			if folder == "changes" {
				gen.WithPartitioning(s3s.config.ParquetConfig.Partitioning...)
			}
			ddl, err := gen.Build()
			if err != nil {
				return err
			}
			schemaLocation := fmt.Sprintf("schemas/%v-%v.sql", s3s.config.Dataset, folder)
			uploadResult, err := s3s.uploader.Upload(&s3manager.UploadInput{
				Body:   bytes.NewReader([]byte(ddl)),
				Bucket: aws.String(*s3s.config.Properties.Bucket),
				Key:    aws.String(schemaLocation),
			})
			if err != nil {
				s3s.logger.Error("Failed to upload ", err)
				return err
			}
			s3s.logger.Debug("Successfully uploaded athena schema to ", uploadResult.Location)
		}
	}
	return nil
}

func NewS3Storage(logger *zap.SugaredLogger, env *conf.Env, config conf.StorageBackend, statsd statsd.ClientInterface, dataset string, datahubAuthConfig conf.DatahubAuthConfig) (*S3Storage, error) {
	uploader, downloader, err := initS3(config, env)
	downloader.Concurrency = 1 // disable parallel download of chunks, we need sequential streaming
	if err != nil {
		return nil, err
	}

	s := &S3Storage{
		logger:            logger.Named("s3-store").With("dataset", dataset),
		env:               env,
		datahubAuthConfig: datahubAuthConfig,
		config:            config,
		dataset:           dataset,
		statsd:            statsd,
		uploader:          uploader,
		downloader:        downloader,
	}

	err = s.ExportSchema()
	if err == nil {
		logger.Debug("exported schema for dataset ", dataset)
	}

	return s, err
}

func initS3(config conf.StorageBackend, env *conf.Env) (*s3manager.Uploader, *s3manager.Downloader, error) {
	if env.Env == "local" {
		sess, err := session.NewSession(&aws.Config{
			Credentials:      credentials.NewStaticCredentials(*config.Properties.Key, *config.Properties.Secret, ""),
			S3ForcePathStyle: aws.Bool(true),
			Region:           aws.String(*config.Properties.Region),
			Endpoint:         aws.String(config.Properties.Endpoint),
		})
		if err != nil {
			return nil, nil, err
		}
		return s3manager.NewUploader(sess), s3manager.NewDownloader(sess), nil
	} else {

		//TODO:: verify if key, secret, region is set.. If so it's an external bucket....
		sess, err := session.NewSession(&aws.Config{
			Region: aws.String("eu-west-1"),
		})
		if err != nil {
			return nil, nil, err
		}
		return s3manager.NewUploader(sess), s3manager.NewDownloader(sess), nil
	}
}

func (s3s *S3Storage) GetConfig() conf.StorageBackend {
	return s3s.config
}

func (s3s *S3Storage) StoreEntities(entities []*uda.Entity) ([]*uda.Entity, error) {
	if len(entities) == 0 {
		return nil, nil
	}
	var content []byte
	var err error
	storedEntities := entities
	if s3s.config.FlatFileConfig != nil && len(s3s.config.OrderBy) > 0 {
		// encode and order entity by entity, so a single entity with unparseable
		// orderBy data is logged and dropped instead of failing the whole batch
		content, storedEntities, err = GenerateAndOrderFlatFileContent(entities, s3s.config, s3s.logger)
		if err != nil {
			s3s.logger.Error("Unable to generate ordered store content")
			return nil, err
		}
	} else {
		content, err = GenerateContent(entities, s3s.config, s3s.logger)
		if err != nil {
			s3s.logger.Error("Unable to create store content")
			return nil, err
		}
	}

	s3s.logger.Debugf("Encoded %d entities into %v bytes", len(entities), len(content))

	key := s3s.createKey(entities, false)
	properties := s3s.config.Properties

	var uploadInput *s3manager.UploadInput
	if s3s.config.FlatFileConfig != nil {
		uploadInput = &s3manager.UploadInput{
			Body:        bytes.NewReader(content),
			Bucket:      aws.String(*properties.Bucket),
			Key:         aws.String(key),
			ContentType: aws.String("text/plain; charset=utf-8"),
		}
	} else {
		uploadInput = &s3manager.UploadInput{
			Body:   bytes.NewReader(content),
			Bucket: aws.String(*properties.Bucket),
			Key:    aws.String(key),
		}
	}

	result, err := s3s.uploader.Upload(uploadInput)
	if err != nil {
		s3s.logger.Error("Failed to upload ", err)
		return nil, err
	}
	s3s.logger.Info("Successfully uploaded to ", result.Location)
	return storedEntities, nil
}

func (s3s *S3Storage) createKey(entities []*uda.Entity, fullSync bool) string {
	t := "changes"
	if fullSync {
		t = "entities"
	}

	recorded := ""
	if len(entities) > 0 {
		recorded = entities[0].Recorded
		if recorded != "" {
			recorded = recorded + "-"
		}
	}

	filename := ""

	ending := "json"
	if s3s.config.CsvConfig != nil {
		ending = "csv"
		if s3s.config.FlatFileConfig.CustomFileName != "" {
			filename = fmt.Sprintf("%s%s.%s", recorded, s3s.config.CsvConfig.CustomFileName, ending)
		}
	}
	if s3s.config.FlatFileConfig != nil {
		ending = "txt"
		if s3s.config.FlatFileConfig.CustomFileName != "" {
			filename = fmt.Sprintf("%s%s.%s", recorded, s3s.config.FlatFileConfig.CustomFileName, ending)
		}
	}
	if s3s.config.ParquetConfig != nil {
		ending = "parquet"
		if !fullSync {
			for _, p := range s3s.config.ParquetConfig.Partitioning {
				year, month, day := time.Now().Date()
				pVal := ""
				if p == "year" {
					pVal = strconv.Itoa(year)
				} else if p == "month" {
					pVal = strconv.Itoa(int(month))
				} else if p == "day" {
					pVal = strconv.Itoa(day)
				}
				if pVal != "" {
					t = fmt.Sprintf("%v/%v=%v", t, p, pVal)
				}
			}
		}
	}
	if filename == "" {
		filename = fmt.Sprintf("%s%s.%s", recorded, uuid.New().String(), ending)
	}
	return fmt.Sprintf("datasets/%s/%s/%s", s3s.dataset, t, filename)
}

var fullsyncTimeoutDuration = 30 * time.Minute

func (s3s *S3Storage) StoreEntitiesFullSync(state FullSyncState, entities []*uda.Entity) error {
	if state.Start {
		s3s.fullsyncId = state.Id
		var pipeWriter *io.PipeWriter
		//each fullsync keeps a pipe in memory which we can write to for the duration of a fullsync
		// amazons uploadmanager will read continuously from the pipe until closed.
		s3s.reader, pipeWriter = io.Pipe()
		s3s.writer = encoder.NewEntityEncoder(s3s.config, pipeWriter, s3s.logger)
		s3s.uploadErr = nil
		reader, writer := s3s.reader, s3s.writer
		ctx, cancel := context.WithCancel(aws.BackgroundContext())
		s3s.cancelFunc = cancel
		s3s.waitGroup = sync.WaitGroup{}
		s3s.waitGroup.Add(1)
		if s3s.fullsyncTimout != nil {
			s3s.fullsyncTimout.Stop()
		}
		s3s.fullsyncTimout = time.AfterFunc(fullsyncTimeoutDuration, func() {
			s3s.logger.Warnf("fullsync id %v has not received new data in %v. abandoning.", s3s.fullsyncId, fullsyncTimeoutDuration)
			cancel()
			_ = writer.CloseWithError(errors.New("abandoned fullsync"))
		})

		properties := s3s.config.Properties
		var key string
		if properties.ResourceName == nil {
			key = s3s.createKey(entities, true)
		} else {
			if properties.CustomResourcePath != nil {
				key = *properties.ResourceName
			} else {
				key = s3s.fullSyncFixedKey()
			}
		}

		if s3s.env.Env == "local" {
			_, err := s3s.CreateBucketIfNotExist()
			if err != nil {
				return err
			}
			s3s.logger.Infof("Writing -> %s", key)
		}

		go func() {
			var uploadInput *s3manager.UploadInput
			if s3s.config.FlatFileConfig != nil {
				uploadInput = &s3manager.UploadInput{
					Body:        s3s.reader,
					Bucket:      aws.String(*properties.Bucket),
					Key:         aws.String(key),
					ContentType: aws.String("text/plain; charset=utf-8"),
				}
			} else {
				uploadInput = &s3manager.UploadInput{
					Body:   s3s.reader,
					Bucket: aws.String(*properties.Bucket),
					Key:    aws.String(key),
				}
			}
			defer s3s.waitGroup.Done()
			result, err := s3s.uploader.UploadWithContext(ctx, uploadInput)
			if err != nil {
				s3s.uploadErr = err
				// nobody reads from the pipe anymore, let pending and later writes fail
				_ = reader.CloseWithError(err)
				s3s.logger.Error("Failed to upload ", err)
				return
			}
			s3s.logger.Info("Successfully uploaded to ", result.Location)
		}()
	}

	if s3s.writer != nil {
		if state.Id != s3s.fullsyncId {
			s3s.logger.Warnf("Invalid fullsync id. requester sent id %v, ongoing sync has id %v", state.Id, s3s.fullsyncId)
			return errors.New("Invalid fullsync ID")
		}
		// we wrap the writer.Write with a one minute timeout, because it will block and hang indefinitely if the
		// aws upload manager does not read in the other end for some reason.
		if len(entities) > 0 {
			writer, cancelUpload := s3s.writer, s3s.cancelFunc
			writeCtx, writecancel := context.WithTimeout(context.Background(), 1*time.Minute)
			go func() {
				<-writeCtx.Done()
				if writeCtx.Err() == context.DeadlineExceeded {
					s3s.logger.Errorf("Upload timed out, could not write into uploader withing 1 minute.")
					cancelUpload()
					_ = writer.CloseWithError(writeCtx.Err())
				}
			}()
			written, err := writer.Write(entities)
			writecancel()
			if err != nil {
				s3s.abortFullSync(err)
				return err
			}
			s3s.logger.Debugf("piped %v entities into uploader. bytes written: %v", len(entities), written)
		}
		// refresh between-request timeout
		s3s.fullsyncTimout.Reset(fullsyncTimeoutDuration)
		if state.End {
			err := s3s.writer.Close()
			if err != nil {
				s3s.abortFullSync(err)
				return err
			}
			s3s.logger.Debug("waiting for uploader")
			s3s.waitGroup.Wait()
			s3s.logger.Debug("wait done")
			s3s.fullsyncTimout.Stop()
			if s3s.uploadErr != nil {
				return fmt.Errorf("fullsync upload failed: %w", s3s.uploadErr)
			}
		}
		return nil
	}
	return errors.New("fullsync is not initialized")
}

// abortFullSync makes the running upload fail, so that no incomplete file is stored, and ends the fullsync.
func (s3s *S3Storage) abortFullSync(cause error) {
	s3s.logger.Errorf("aborting fullsync id %v: %v", s3s.fullsyncId, cause)
	s3s.fullsyncTimout.Stop()
	_ = s3s.writer.CloseWithError(cause)
	s3s.cancelFunc()
	s3s.waitGroup.Wait()
	s3s.writer = nil
}

func (s3s *S3Storage) fullSyncFixedKey() string {
	return fmt.Sprintf("/datasets/%s/latest/%s", s3s.dataset, *s3s.config.Properties.ResourceName)
}

func (s3s *S3Storage) CreateBucketIfNotExist() (bool, error) {
	config := s3s.config.Properties
	input := &s3.ListBucketsInput{}
	buckets, err := s3s.uploader.S3.ListBuckets(input)
	if err != nil {
		return false, err
	}

	var bucketExist = false
	for i := range buckets.Buckets {
		current := *buckets.Buckets[i].Name
		if current == *config.Bucket {
			bucketExist = true
			break
		}
	}

	if bucketExist {
		return true, nil
	} else {
		input := &s3.CreateBucketInput{
			Bucket: aws.String(*config.Bucket),
			CreateBucketConfiguration: &s3.CreateBucketConfiguration{
				LocationConstraint: aws.String(*config.Region),
			},
		}

		_, err := s3s.uploader.S3.CreateBucket(input)
		if err != nil {
			return false, err
		}
		return true, nil
	}

}

func (s3s *S3Storage) findNewestKey(folder string) (*string, error) {
	params := &s3.ListObjectsV2Input{
		Bucket: aws.String(*s3s.config.Properties.Bucket),
		Prefix: aws.String("datasets/" + s3s.config.Dataset + "/" + folder),
	}
	resp, err := s3s.downloader.S3.ListObjectsV2(params)
	if err != nil {
		return nil, err
	}
	for _, key := range resp.Contents {
		return key.Key, nil
	}
	return nil, errors.New(fmt.Sprintf(
		"nothing found in folder %v of dataset %v", folder, s3s.config.Dataset))
}

type FileObject struct {
	SortKey      string
	FilePath     string
	LastModified string
}

func (s3s *S3Storage) findObjects(folder string, since string) ([]FileObject, error) {
	var path string
	if s3s.config.Properties.CustomResourcePath != nil && *s3s.config.Properties.CustomResourcePath {
		path = *s3s.config.Properties.ResourceName
	} else {
		path = "datasets/" + s3s.config.Dataset + "/" + folder
	}
	params := &s3.ListObjectsV2Input{
		Bucket: aws.String(*s3s.config.Properties.Bucket),
		Prefix: aws.String(path),
	}
	if since != "" {
		params.StartAfter = aws.String(since)
	}

	resp, err := s3s.downloader.S3.ListObjectsV2(params)
	if err != nil {
		return nil, err
	}
	result := make(map[string]string)
	resultList := make(map[string]FileObject, 0)
	for {
		for _, key := range resp.Contents {
			value := *key.Key
			lastModified := fmt.Sprintf("%v", key.LastModified.UnixNano())
			sortKey := fmt.Sprintf("%v-%v", lastModified, value)
			result[sortKey] = value
			resultList[sortKey] = FileObject{
				FilePath:     value,
				SortKey:      sortKey,
				LastModified: lastModified,
			}

		}
		if *resp.IsTruncated {
			params.SetContinuationToken(*resp.NextContinuationToken)
			resp, err = s3s.downloader.S3.ListObjectsV2(params)
			if err != nil {
				return nil, err
			}
		} else {
			break
		}
	}

	if len(result) > 0 {
		//sort by key
		keys := make([]string, 0, len(result))
		for k := range resultList {
			keys = append(keys, k)
		}
		//sort.Sort(sort.Reverse(sort.StringSlice(keys)))
		sort.Strings(keys)

		var sortedByLastModified []FileObject
		for _, k := range keys {
			//fmt.Println(k, result[k])
			sortedByLastModified = append(sortedByLastModified, resultList[k])
		}
		return sortedByLastModified, nil
	}
	return nil, errors.New(fmt.Sprintf(
		"nothing found in folder %v of dataset %v", folder, s3s.config.Dataset))
}
func (s3s *S3Storage) DeliverOnce(entities []*uda.Entity, client datahub.Client) error {
	namespaceManager := egdm.NewNamespaceContext()
	ec := egdm.NewEntityCollection(namespaceManager)

	key := s3s.createKey(entities, false)
	for _, entity := range entities {
		id := fmt.Sprintf("%v%v", s3s.config.DeliverOnceConfig.IdNamespace, strings.Split(entity.ID, ":")[1])
		prefixedId, err := namespaceManager.AssertPrefixedIdentifierFromURI(id)
		if err != nil {
			s3s.logger.Error("Failed to assert prefixed identifier from URI: ", err)
			return err
		}
		newEntity := egdm.NewEntity().SetID(prefixedId)
		newEntity.Properties = map[string]any{s3s.config.DeliverOnceConfig.DefaultNamespace + "S3FileLoc": key}
		newEntity.References = map[string]any{}
		err = ec.AddEntity(newEntity)
	}

	err := client.StoreEntities(s3s.config.DeliverOnceConfig.Dataset, ec)
	if err != nil {
		s3s.logger.Error("Failed to create client: ", err)
		return err
	}

	s3s.logger.Info("Successfully sent deliver once callback to ", s3s.config.DeliverOnceConfig.Dataset)
	return nil

}
func (s3s *S3Storage) DeliverOnceClientInit() (datahub.Client, error) {
	client, err := datahub.NewClient(s3s.datahubAuthConfig.Audience)
	if err != nil {
		s3s.logger.Error("Failed to create client: ", err)
		return datahub.Client{}, err
	}
	if s3s.env.Env != "local" {
		client.WithClientKeyAndSecretAuth(s3s.datahubAuthConfig.AuthUrl, s3s.datahubAuthConfig.Audience, *s3s.datahubAuthConfig.DeliverOnceClientId, *s3s.datahubAuthConfig.DeliverOnceClientSecret)
		err = client.Authenticate()
		if err != nil {
			s3s.logger.Error("Failed to authenticate: ", err)
			return datahub.Client{}, err
		}
	}
	err = s3s.EnsureDeliverOnceDatasetExist(*client)
	if err != nil {
		s3s.logger.Error("Failed to ensure Deliver Once dataset exists: ", err)
		return datahub.Client{}, err
	}
	return *client, nil
}

func (s3s *S3Storage) DeliverOnceVariableCheck() error {
	if s3s.env.Env != "local" {
		if s3s.datahubAuthConfig.AuthUrl == "" {
			s3s.logger.Error("DeliverOnce AuthUrl is not set\n")
			return errors.New("DeliverOnce AuthUrl is not set")
		}
		if s3s.datahubAuthConfig.DeliverOnceClientId == nil || *s3s.datahubAuthConfig.DeliverOnceClientId == "" {
			s3s.logger.Error("DeliverOnce ClientId is not set\n")
			return errors.New("DeliverOnce ClientId is not set")
		}
		if s3s.datahubAuthConfig.DeliverOnceClientSecret == nil || *s3s.datahubAuthConfig.DeliverOnceClientSecret == "" {
			s3s.logger.Error("DeliverOnce ClientSecret is not set\n")
			return errors.New("DeliverOnce ClientSecret is not set")
		}
	}
	if s3s.config.DeliverOnceConfig.Dataset == "" {
		s3s.logger.Error("DeliverOnce Dataset is not set\n")
		return errors.New("DeliverOnce Dataset is not set")
	}
	if s3s.datahubAuthConfig.Audience == "" {
		s3s.logger.Error("DeliverOnce Audience is not set\n")
		return errors.New("DeliverOnce Audience is not set")
	}
	if s3s.config.DeliverOnceConfig.IdNamespace == "" {
		s3s.logger.Error("DeliverOnce IdNamespace is not set\n")
		return errors.New("DeliverOnce IdNamespace is not set")
	}
	if s3s.config.DeliverOnceConfig.DefaultNamespace == "" {
		s3s.logger.Error("DeliverOnce DefaultNamespace is not set\n")
		return errors.New("DeliverOnce DefaultNamespace is not set")
	}
	return nil
}
func (s3s *S3Storage) EnsureDeliverOnceDatasetExist(client datahub.Client) error {
	_, err := client.GetDataset(s3s.config.DeliverOnceConfig.Dataset)
	if err != nil {
		s3s.logger.Info("Deliver Once dataset does not exist. You need to create it manually.")
		return err
	}
	return nil
}
