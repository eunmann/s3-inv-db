// Package cli implements the command-line interface for s3-inv-db.
package cli

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/eunmann/s3-inv-db/internal/appconfig"
	"github.com/eunmann/s3-inv-db/internal/buildinfo"
	"github.com/eunmann/s3-inv-db/pkg/indexread"
	"github.com/eunmann/s3-inv-db/pkg/logging"
)

// Sentinel errors keep `err113` happy and let callers test for the
// specific failure mode with errors.Is.
var (
	ErrUsage = errors.New("usage: s3-inv-db <command> [options] | s3-inv-db --version\n" +
		"commands: build, query, top, browse, space, compare, changes, verify, stats, config-check")
	ErrUnknownCommand    = errors.New("unknown command")
	ErrOutRequired       = errors.New("--out is required")
	ErrManifestRequired  = errors.New("--s3-manifest is required")
	ErrIndexRequired     = errors.New("--index is required")
	ErrPrefixRequired    = errors.New("--prefix is required")
	ErrPrefixNotFound    = errors.New("prefix not found")
	ErrFromIndexRequired = errors.New("--from is required")
	ErrToIndexRequired   = errors.New("--to is required")
	ErrBadOutputFormat   = errors.New("invalid --output: must be 'text' or 'json'")
)

// Run executes the CLI with the given arguments.
func Run(args []string) error {
	if len(args) == 0 {
		return ErrUsage
	}

	cmd := args[0]
	cmdArgs := args[1:]

	switch cmd {
	case "--version", "-version":
		fmt.Fprintln(os.Stdout, buildinfo.Get().Line("s3-inv-db"))

		return nil
	case "build":
		return runBuild(cmdArgs)
	case "query":
		return runQuery(cmdArgs)
	case "top":
		return runTop(cmdArgs)
	case "browse":
		return runBrowse(cmdArgs)
	case "space":
		return runSpace(cmdArgs)
	case "compare":
		return runCompare(cmdArgs)
	case "changes":
		return runChanges(cmdArgs)
	case "verify":
		return runVerify(cmdArgs)
	case "stats":
		return runStats(cmdArgs)
	case "config-check":
		return runConfigCheck(cmdArgs)
	default:
		return fmt.Errorf("%w: %s", ErrUnknownCommand, cmd)
	}
}

// OutputFormat selects between human-readable text and machine-readable JSON.
type OutputFormat string

const (
	OutputText OutputFormat = "text"
	OutputJSON OutputFormat = "json"
)

// addOutputFlag registers --output on the given FlagSet, defaulting to text.
func addOutputFlag(fs *flag.FlagSet) *string {
	return fs.String("output", string(OutputText), "output format: text or json")
}

// parseOutputFormat validates the --output value.
func parseOutputFormat(s string) (OutputFormat, error) {
	switch OutputFormat(s) {
	case OutputText:
		return OutputText, nil
	case OutputJSON:
		return OutputJSON, nil
	default:
		return "", fmt.Errorf("%w: %q", ErrBadOutputFormat, s)
	}
}

func explicitFlags(fs *flag.FlagSet) map[string]bool {
	out := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { out[f.Name] = true })

	return out
}

// loggingFlags bundles the --verbose and --pretty-logs flags of the
// subcommands that log (not verify, stats or config-check). Registered via addLoggingFlags and resolved
// against the JSON config via initLogging.
type loggingFlags struct {
	verbose    *bool
	prettyLogs *bool
}

// addLoggingFlags registers --verbose and --pretty-logs on fs and
// returns the bound destinations.
func addLoggingFlags(fs *flag.FlagSet) *loggingFlags {
	return &loggingFlags{
		verbose:    fs.Bool("verbose", false, "enable debug level logging"),
		prettyLogs: fs.Bool("pretty-logs", false, "use human-friendly console output"),
	}
}

// initLogging resolves the logging flags against fileCfg (precedence:
// explicit flag > file > default) and initializes the global logger.
func initLogging(lf *loggingFlags, fs *flag.FlagSet, fileCfg *appconfig.Config) {
	explicit := explicitFlags(fs)
	debug := appconfig.PickFile(*lf.verbose, explicit["verbose"], fileCfg, func(c *appconfig.Config) *bool { return c.Verbose })
	human := appconfig.PickFile(*lf.prettyLogs, explicit["pretty-logs"], fileCfg, func(c *appconfig.Config) *bool { return c.PrettyLogs })
	logging.Init(logging.Options{Debug: debug, Human: human})
}

// matchesNamed is the most prefixes an error names for a missing one.
const matchesNamed = 10

// prefixNotFound says prefix is missing and what it may be the start of
// in the first of indexes that has any such prefix.
func prefixNotFound(prefix string, indexes ...*indexread.Index) error {
	for _, idx := range indexes {
		m, err := idx.MatchPrefix(prefix, matchesNamed)
		if err != nil {
			return fmt.Errorf("match prefix: %w", err)
		}
		if m.Total == 0 {
			continue
		}
		names := strings.Join(m.Prefixes, ", ")
		if more := m.Total - uint64(len(m.Prefixes)); more > 0 {
			names += fmt.Sprintf(" or one of %d more", more)
		}

		return fmt.Errorf("%w: %s; it may be %s", ErrPrefixNotFound, prefix, names)
	}

	return fmt.Errorf("%w: %s", ErrPrefixNotFound, prefix)
}
