package planner

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"time"

	"github.com/Eremin-Dmitry/s3flow/internal/jobs"
	"github.com/Eremin-Dmitry/s3flow/internal/objectstore"
)

type Options struct {
	Policy jobs.TransferPolicy
	Now    func() time.Time
}

func DefaultOptions() Options {
	return Options{
		Policy: jobs.DefaultTransferPolicy(),
		Now:    time.Now,
	}
}

func (o Options) normalized() (Options, error) {
	defaults := DefaultOptions()
	if reflect.DeepEqual(o.Policy, jobs.TransferPolicy{}) {
		o.Policy = defaults.Policy
	}
	if err := o.Policy.Validate(); err != nil {
		return Options{}, err
	}
	if o.Now == nil {
		o.Now = defaults.Now
	}
	return o, nil
}

type Planner struct {
	repository jobs.Repository
	backend    objectstore.Backend
	options    Options
}

func New(
	repository jobs.Repository,
	backend objectstore.Backend,
	options Options,
) (*Planner, error) {
	if nilInterface(repository) {
		return nil, errors.New("transfer planner repository is nil")
	}
	if nilInterface(backend) {
		return nil, errors.New("transfer planner object store backend is nil")
	}
	normalized, err := options.normalized()
	if err != nil {
		return nil, err
	}
	return &Planner{
		repository: repository,
		backend:    backend,
		options:    normalized,
	}, nil
}

func (p *Planner) CreateUpload(
	ctx context.Context,
	localPath string,
	bucket string,
	key string,
) (jobs.Job, error) {
	if ctx == nil {
		return jobs.Job{}, errors.New("upload planning context is nil")
	}
	sourcePath, sourceInfo, err := inspectUploadSource(localPath)
	if err != nil {
		return jobs.Job{}, err
	}
	destination := jobs.S3Object(bucket, key)
	if err := destination.Validate(); err != nil {
		return jobs.Job{}, fmt.Errorf("upload destination: %w", err)
	}
	destinationIdentity, err := p.inspectRemote(ctx, destination, false)
	if err != nil {
		return jobs.Job{}, fmt.Errorf("inspect upload destination: %w", err)
	}
	id, err := jobs.NewID()
	if err != nil {
		return jobs.Job{}, err
	}
	now := p.now()
	job, err := jobs.NewTransferJob(
		id,
		jobs.DirectionUpload,
		jobs.LocalPath(sourcePath),
		destination,
		now,
	)
	if err != nil {
		return jobs.Job{}, err
	}
	job.Policy = p.options.Policy
	sourceIdentity := jobs.LocalFileIdentity(
		job.Source,
		sourceInfo.Size(),
		sourceInfo.ModTime(),
	)
	return p.persist(ctx, job, sourceIdentity, destinationIdentity, "")
}

func (p *Planner) CreateDownload(
	ctx context.Context,
	bucket string,
	key string,
	localPath string,
) (jobs.Job, error) {
	if ctx == nil {
		return jobs.Job{}, errors.New("download planning context is nil")
	}
	source := jobs.S3Object(bucket, key)
	if err := source.Validate(); err != nil {
		return jobs.Job{}, fmt.Errorf("download source: %w", err)
	}
	sourceIdentity, err := p.inspectRemote(ctx, source, true)
	if err != nil {
		return jobs.Job{}, fmt.Errorf("inspect download source: %w", err)
	}
	destinationPath, destinationInfo, err := inspectDownloadDestination(localPath)
	if err != nil {
		return jobs.Job{}, err
	}
	id, err := jobs.NewID()
	if err != nil {
		return jobs.Job{}, err
	}
	now := p.now()
	job, err := jobs.NewTransferJob(
		id,
		jobs.DirectionDownload,
		source,
		jobs.LocalPath(destinationPath),
		now,
	)
	if err != nil {
		return jobs.Job{}, err
	}
	job.Policy = p.options.Policy
	destinationIdentity := jobs.MissingEndpoint(job.Destination)
	if destinationInfo != nil {
		destinationIdentity = jobs.LocalFileIdentity(
			job.Destination,
			destinationInfo.Size(),
			destinationInfo.ModTime(),
		)
	}
	temporaryPath := filepath.Join(
		filepath.Dir(destinationPath),
		fmt.Sprintf(".%s.s3flow-%s.part", filepath.Base(destinationPath), id),
	)
	if _, err := os.Lstat(temporaryPath); err == nil {
		return jobs.Job{}, fmt.Errorf("download temporary path already exists: %s", temporaryPath)
	} else if !errors.Is(err, os.ErrNotExist) {
		return jobs.Job{}, fmt.Errorf("inspect download temporary path: %w", err)
	}
	return p.persist(
		ctx,
		job,
		sourceIdentity,
		destinationIdentity,
		temporaryPath,
	)
}

func (p *Planner) inspectRemote(
	ctx context.Context,
	location jobs.Location,
	required bool,
) (jobs.EndpointIdentity, error) {
	info, err := p.backend.HeadObject(ctx, objectstore.HeadObjectRequest{
		Object: objectstore.NewObject(location.Bucket, location.Key),
	})
	if objectstore.ErrorHasKind(err, objectstore.ErrorNotFound) && !required {
		return jobs.MissingEndpoint(location), nil
	}
	if err != nil {
		return jobs.EndpointIdentity{}, err
	}
	if err := info.Validate(); err != nil {
		return jobs.EndpointIdentity{}, fmt.Errorf("validate object metadata: %w", err)
	}
	if info.Object.Bucket != location.Bucket || info.Object.Key != location.Key {
		return jobs.EndpointIdentity{}, errors.New("object store returned metadata for another object")
	}
	return jobs.S3ObjectIdentity(
		location,
		info.ContentLength,
		info.LastModified,
		info.ETag,
		info.Object.VersionID,
	), nil
}

func (p *Planner) persist(
	ctx context.Context,
	job jobs.Job,
	source jobs.EndpointIdentity,
	destination jobs.EndpointIdentity,
	temporaryPath string,
) (jobs.Job, error) {
	plan, parts, err := jobs.NewTransferPlan(
		job,
		source,
		destination,
		temporaryPath,
		p.now(),
	)
	if err != nil {
		return jobs.Job{}, err
	}
	persistedJob, err := p.repository.SaveJob(ctx, job, 0)
	if err != nil {
		return jobs.Job{}, err
	}
	_, persistedJob, err = p.repository.CreateTransferPlan(
		ctx,
		plan,
		parts,
		persistedJob.Revision,
	)
	if err == nil {
		return persistedJob, nil
	}
	cleanupErr := p.repository.DeleteJob(context.WithoutCancel(ctx), persistedJob.ID)
	return jobs.Job{}, errors.Join(err, cleanupErr)
}

func (p *Planner) now() time.Time {
	return p.options.Now().UTC()
}

func inspectUploadSource(path string) (string, os.FileInfo, error) {
	absolute, err := cleanAbsolutePath(path)
	if err != nil {
		return "", nil, err
	}
	info, err := os.Lstat(absolute)
	if err != nil {
		return "", nil, fmt.Errorf("inspect upload source: %w", err)
	}
	if !info.Mode().IsRegular() {
		return "", nil, errors.New("upload source must be a regular file")
	}
	file, err := os.Open(absolute)
	if err != nil {
		return "", nil, fmt.Errorf("open upload source: %w", err)
	}
	defer file.Close()
	openedInfo, err := file.Stat()
	if err != nil {
		return "", nil, fmt.Errorf("stat upload source: %w", err)
	}
	if !os.SameFile(info, openedInfo) {
		return "", nil, errors.New("upload source changed while it was inspected")
	}
	return absolute, openedInfo, nil
}

func inspectDownloadDestination(path string) (string, os.FileInfo, error) {
	absolute, err := cleanAbsolutePath(path)
	if err != nil {
		return "", nil, err
	}
	parentInfo, err := os.Stat(filepath.Dir(absolute))
	if err != nil {
		return "", nil, fmt.Errorf("inspect download destination directory: %w", err)
	}
	if !parentInfo.IsDir() {
		return "", nil, errors.New("download destination parent must be a directory")
	}
	info, err := os.Lstat(absolute)
	if errors.Is(err, os.ErrNotExist) {
		return absolute, nil, nil
	}
	if err != nil {
		return "", nil, fmt.Errorf("inspect download destination: %w", err)
	}
	if !info.Mode().IsRegular() {
		return "", nil, errors.New("download destination must be a regular file or be absent")
	}
	file, err := os.Open(absolute)
	if err != nil {
		return "", nil, fmt.Errorf("open download destination: %w", err)
	}
	defer file.Close()
	openedInfo, err := file.Stat()
	if err != nil {
		return "", nil, fmt.Errorf("stat download destination: %w", err)
	}
	if !os.SameFile(info, openedInfo) {
		return "", nil, errors.New("download destination changed while it was inspected")
	}
	return absolute, openedInfo, nil
}

func cleanAbsolutePath(path string) (string, error) {
	if strings.TrimSpace(path) == "" {
		return "", errors.New("local path cannot be empty")
	}
	absolute, err := filepath.Abs(strings.TrimSpace(path))
	if err != nil {
		return "", fmt.Errorf("resolve local path: %w", err)
	}
	return filepath.Clean(absolute), nil
}

func nilInterface(value any) bool {
	if value == nil {
		return true
	}
	reflected := reflect.ValueOf(value)
	switch reflected.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Ptr, reflect.Slice:
		return reflected.IsNil()
	default:
		return false
	}
}
