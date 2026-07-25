package sqlite

const schemaVersion = 1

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
}
