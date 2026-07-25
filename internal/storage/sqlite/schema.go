package sqlite

const schemaVersion = 2

const createSchemaMigrationsTableSQL = `CREATE TABLE IF NOT EXISTS schema_migrations (
	version INTEGER PRIMARY KEY,
	applied_at TEXT NOT NULL
);`

type migration struct {
	Version    int
	Statements []string
}

var migrations = []migration{
	{
		Version: 1,
		Statements: []string{
			`CREATE TABLE IF NOT EXISTS jobs (
				id TEXT PRIMARY KEY,
				direction TEXT NOT NULL,

				source_kind TEXT NOT NULL,
				source_path TEXT NOT NULL DEFAULT '',
				source_bucket TEXT NOT NULL DEFAULT '',
				source_key TEXT NOT NULL DEFAULT '',

				destination_kind TEXT NOT NULL,
				destination_path TEXT NOT NULL DEFAULT '',
				destination_bucket TEXT NOT NULL DEFAULT '',
				destination_key TEXT NOT NULL DEFAULT '',

				status TEXT NOT NULL,
				total_bytes INTEGER NOT NULL DEFAULT 0,
				transferred_bytes INTEGER NOT NULL DEFAULT 0,
				completed_parts INTEGER NOT NULL DEFAULT 0,
				failed_parts INTEGER NOT NULL DEFAULT 0,

				part_size_bytes INTEGER NOT NULL,
				min_concurrency INTEGER NOT NULL,
				initial_concurrency INTEGER NOT NULL,
				max_concurrency INTEGER NOT NULL,

				failure_reason TEXT NOT NULL DEFAULT '',
				created_at TEXT NOT NULL,
				updated_at TEXT NOT NULL
			);`,
			`CREATE INDEX IF NOT EXISTS idx_jobs_status_updated_at ON jobs(status, updated_at);`,
			`CREATE INDEX IF NOT EXISTS idx_jobs_updated_at ON jobs(updated_at);`,
		},
	},
	{
		Version: 2,
		Statements: []string{
			`ALTER TABLE jobs ADD COLUMN revision INTEGER NOT NULL DEFAULT 1 CHECK (revision >= 1);`,
			`CREATE TABLE transfer_plans (
				job_id TEXT PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
				revision INTEGER NOT NULL CHECK (revision >= 1),
				direction TEXT NOT NULL,

				source_kind TEXT NOT NULL,
				source_path TEXT NOT NULL DEFAULT '',
				source_bucket TEXT NOT NULL DEFAULT '',
				source_key TEXT NOT NULL DEFAULT '',
				source_exists INTEGER NOT NULL CHECK (source_exists IN (0, 1)),
				source_size_bytes INTEGER NOT NULL CHECK (source_size_bytes >= 0),
				source_modified_at TEXT NOT NULL DEFAULT '',
				source_etag TEXT NOT NULL DEFAULT '',
				source_version_id TEXT NOT NULL DEFAULT '',

				destination_kind TEXT NOT NULL,
				destination_path TEXT NOT NULL DEFAULT '',
				destination_bucket TEXT NOT NULL DEFAULT '',
				destination_key TEXT NOT NULL DEFAULT '',
				destination_exists INTEGER NOT NULL CHECK (destination_exists IN (0, 1)),
				destination_size_bytes INTEGER NOT NULL CHECK (destination_size_bytes >= 0),
				destination_modified_at TEXT NOT NULL DEFAULT '',
				destination_etag TEXT NOT NULL DEFAULT '',
				destination_version_id TEXT NOT NULL DEFAULT '',

				total_bytes INTEGER NOT NULL CHECK (total_bytes >= 0),
				part_size_bytes INTEGER NOT NULL CHECK (part_size_bytes > 0),
				part_count INTEGER NOT NULL CHECK (part_count BETWEEN 1 AND 10000),
				multipart_upload_id TEXT NOT NULL DEFAULT '',
				temporary_local_path TEXT NOT NULL DEFAULT '',
				created_at TEXT NOT NULL,
				updated_at TEXT NOT NULL
			);`,
			`CREATE TABLE transfer_parts (
				job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
				part_number INTEGER NOT NULL CHECK (part_number BETWEEN 1 AND 10000),
				revision INTEGER NOT NULL CHECK (revision >= 1),
				offset_bytes INTEGER NOT NULL CHECK (offset_bytes >= 0),
				size_bytes INTEGER NOT NULL CHECK (size_bytes >= 0),
				status TEXT NOT NULL CHECK (status IN ('pending', 'running', 'completed', 'failed')),
				etag TEXT NOT NULL DEFAULT '',
				checksum_algorithm TEXT NOT NULL DEFAULT '',
				checksum_value TEXT NOT NULL DEFAULT '',
				attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
				last_error TEXT NOT NULL DEFAULT '',
				updated_at TEXT NOT NULL,
				PRIMARY KEY (job_id, part_number)
			);`,
			`CREATE INDEX idx_transfer_parts_job_status ON transfer_parts(job_id, status, part_number);`,
			`CREATE TABLE job_leases (
				job_id TEXT PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
				owner TEXT NOT NULL,
				token TEXT NOT NULL UNIQUE,
				acquired_at TEXT NOT NULL,
				expires_at TEXT NOT NULL
			);`,
			`CREATE INDEX idx_job_leases_expires_at ON job_leases(expires_at);`,
		},
	},
}
