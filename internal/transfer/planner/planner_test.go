package planner

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Eremin-Dmitry/s3flow/internal/objectstore"
	"github.com/Eremin-Dmitry/s3flow/internal/storage/sqlite"
)

type plannerBackend struct {
	head func(objectstore.HeadObjectRequest) (objectstore.ObjectInfo, error)
}

func (b *plannerBackend) HeadObject(
	_ context.Context,
	request objectstore.HeadObjectRequest,
) (objectstore.ObjectInfo, error) {
	return b.head(request)
}

func (b *plannerBackend) GetObjectRange(
	context.Context,
	objectstore.GetObjectRangeRequest,
) (io.ReadCloser, error) {
	return nil, errors.New("unexpected GetObjectRange call")
}

func (b *plannerBackend) PutObject(
	context.Context,
	objectstore.PutObjectRequest,
) (objectstore.PutObjectResult, error) {
	return objectstore.PutObjectResult{}, errors.New("unexpected PutObject call")
}

func (b *plannerBackend) CreateMultipartUpload(
	context.Context,
	objectstore.CreateMultipartUploadRequest,
) (objectstore.CreateMultipartUploadResult, error) {
	return objectstore.CreateMultipartUploadResult{}, errors.New("unexpected CreateMultipartUpload call")
}

func (b *plannerBackend) UploadPart(
	context.Context,
	objectstore.UploadPartRequest,
) (objectstore.UploadPartResult, error) {
	return objectstore.UploadPartResult{}, errors.New("unexpected UploadPart call")
}

func (b *plannerBackend) ListParts(
	context.Context,
	objectstore.ListPartsRequest,
) (objectstore.ListPartsResult, error) {
	return objectstore.ListPartsResult{}, errors.New("unexpected ListParts call")
}

func (b *plannerBackend) CompleteMultipartUpload(
	context.Context,
	objectstore.CompleteMultipartUploadRequest,
) (objectstore.CompleteMultipartUploadResult, error) {
	return objectstore.CompleteMultipartUploadResult{}, errors.New(
		"unexpected CompleteMultipartUpload call",
	)
}

func (b *plannerBackend) AbortMultipartUpload(
	context.Context,
	objectstore.AbortMultipartUploadRequest,
) error {
	return errors.New("unexpected AbortMultipartUpload call")
}

func newPlannerStore(t *testing.T) *sqlite.Store {
	t.Helper()
	store, err := sqlite.Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatalf("sqlite.Open returned error: %v", err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Fatalf("Close returned error: %v", err)
		}
	})
	if err := store.Init(context.Background()); err != nil {
		t.Fatalf("Init returned error: %v", err)
	}
	return store
}

func TestCreateUploadPersistsLocalAndMissingRemoteIdentities(t *testing.T) {
	store := newPlannerStore(t)
	sourcePath := filepath.Join(t.TempDir(), "source.bin")
	if err := os.WriteFile(sourcePath, []byte("abcdefgh"), 0o600); err != nil {
		t.Fatalf("WriteFile returned error: %v", err)
	}
	backend := &plannerBackend{
		head: func(objectstore.HeadObjectRequest) (objectstore.ObjectInfo, error) {
			return objectstore.ObjectInfo{}, &objectstore.BackendError{
				Operation: "head object",
				Kind:      objectstore.ErrorNotFound,
				Err:       errors.New("missing"),
			}
		},
	}
	options := DefaultOptions()
	options.Policy.PartSizeBytes = 2
	planner, err := New(store, backend, options)
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}

	job, err := planner.CreateUpload(
		context.Background(),
		sourcePath,
		"my-bucket",
		"path/file.bin",
	)
	if err != nil {
		t.Fatalf("CreateUpload returned error: %v", err)
	}
	plan, err := store.FindTransferPlan(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("FindTransferPlan returned error: %v", err)
	}
	parts, err := store.ListTransferParts(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("ListTransferParts returned error: %v", err)
	}
	absolute, _ := filepath.Abs(sourcePath)
	if plan.Source.Location.Path != absolute ||
		!plan.Source.Exists ||
		plan.Source.SizeBytes != 8 ||
		plan.Destination.Exists ||
		plan.PartCount != 4 ||
		len(parts) != 4 {
		t.Fatalf("unexpected upload plan: plan=%+v parts=%+v", plan, parts)
	}
}

func TestCreateDownloadFreezesVersionAndAdjacentTemporaryPath(t *testing.T) {
	store := newPlannerStore(t)
	modifiedAt := time.Now().UTC().Add(-time.Minute)
	backend := &plannerBackend{
		head: func(request objectstore.HeadObjectRequest) (objectstore.ObjectInfo, error) {
			object := request.Object
			object.VersionID = "version-7"
			return objectstore.ObjectInfo{
				Object:        object,
				ContentLength: 8,
				ETag:          `"etag-7"`,
				LastModified:  modifiedAt,
			}, nil
		},
	}
	options := DefaultOptions()
	options.Policy.PartSizeBytes = 2
	planner, err := New(store, backend, options)
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}
	destination := filepath.Join(t.TempDir(), "destination.bin")

	job, err := planner.CreateDownload(
		context.Background(),
		"my-bucket",
		"path/file.bin",
		destination,
	)
	if err != nil {
		t.Fatalf("CreateDownload returned error: %v", err)
	}
	plan, err := store.FindTransferPlan(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("FindTransferPlan returned error: %v", err)
	}
	if plan.Source.VersionID != "version-7" ||
		plan.Source.ETag != `"etag-7"` ||
		plan.Destination.Exists ||
		filepath.Dir(plan.TemporaryLocalPath) != filepath.Dir(destination) ||
		plan.TemporaryLocalPath == destination {
		t.Fatalf("unexpected download plan: %+v", plan)
	}
}

func TestPlannerRejectsSymlinkedLocalEndpoints(t *testing.T) {
	store := newPlannerStore(t)
	directory := t.TempDir()
	regular := filepath.Join(directory, "regular.bin")
	if err := os.WriteFile(regular, []byte("payload"), 0o600); err != nil {
		t.Fatalf("WriteFile returned error: %v", err)
	}
	link := filepath.Join(directory, "link.bin")
	if err := os.Symlink(regular, link); err != nil {
		t.Skipf("symlink is unavailable: %v", err)
	}
	backend := &plannerBackend{
		head: func(request objectstore.HeadObjectRequest) (objectstore.ObjectInfo, error) {
			return objectstore.ObjectInfo{
				Object:        request.Object,
				ContentLength: 7,
				ETag:          `"etag"`,
				LastModified:  time.Now().UTC(),
			}, nil
		},
	}
	planner, err := New(store, backend, DefaultOptions())
	if err != nil {
		t.Fatalf("New returned error: %v", err)
	}

	if _, err := planner.CreateUpload(
		context.Background(),
		link,
		"my-bucket",
		"path/file.bin",
	); err == nil {
		t.Fatal("expected symlinked upload source to be rejected")
	}
	if _, err := planner.CreateDownload(
		context.Background(),
		"my-bucket",
		"path/file.bin",
		link,
	); err == nil {
		t.Fatal("expected symlinked download destination to be rejected")
	}
}
