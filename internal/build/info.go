package build

// These variables are intended to be overridden by -ldflags in release builds.
var (
	version = "dev"
	commit  = "unknown"
	date    = "unknown"
)

// Info describes the binary build metadata that is safe to print to users.
type Info struct {
	Version string
	Commit  string
	Date    string
}

// Current returns the build metadata embedded in the binary.
func Current() Info {
	return Info{
		Version: version,
		Commit:  commit,
		Date:    date,
	}
}
