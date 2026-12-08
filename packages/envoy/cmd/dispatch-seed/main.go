// Command dispatch-seed fills an empty, migrated Dispatch database with a deterministic data set.
// By default it writes ten times production's row counts at --scale 1, and that shape times
// --scale at any other. The expert-press profile uses a recent production census for six route
// traces. Each profile scales independently. Every key, uuid and timestamp comes from one fixed
// base time and one fixed random seed. The block ids come from a counter each version's render
// holds (renderVersion), so two runs of one profile at one scale write the same rows.
//
// It writes the rows and then indexes them with the server's own indexers (refs.PlanBlocks for a
// document's blocks, refs.IndexItem for a comment's or a message's), runs in its own
// transaction the plans that PlanBlocks and PlanAskParts return, and settles the state those
// writes leave owed: the block index, the item blocks, the task counts, the reference excerpts,
// the search table's queue (drained with the server's own batch, store.DrainSearchItemsQueue),
// the document_search fill's record (store.FillDocumentSearch, the server's own pass) and the
// keyword fill's cursor (settleKeywordFill, which runs the batches of the server's own fill with
// no rest between them, textversions.FillToHorizonUnpaced, to the newest seeded event). A Dispatch
// server started on the seeded database rewrites none of those; a server that rewrote them would
// make the two sides of a before-and-after measurement two different data sets. Each asks and
// ask_followers row names its ask's node, and no issue holds an ask api.RepairIssueAsks would
// withdraw or restore, so a server's boot runs neither the decisions step's first phase
// (graphcensus.BackfillAsks) nor that repair over a seeded row. No block ask names its issue's
// spec (planAsks), so the step's ticks find no work for its restore (graphcensus.ReadRestoreWork)
// and /healthz answers decisions_step_owed 0. A server's first boot still runs, from their start,
// the boot passes the seed does not settle - among them the session_titles fill, the embeddings
// project_key fill, the text tree fill, the refs forms index and the coverage counts fill - and
// none of them writes a document_search or search table row.
//
// Usage:
//
//	go run ./cmd/dispatch-seed --database-url <url> [--profile expert-press] [--scale <f>] [--no-migrate]
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"regexp"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/pgdsn"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

// run parses the command's arguments, seeds the database they name and reports what it wrote on
// stdout. Every refusal is written to stderr and answers a non-zero status, so a caller script
// reads the status and a person reads the reason.
func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	// Go's flag package quotes the argument it refuses (`invalid value "--database-url=<dsn>" for
	// flag -scale`, `bad flag syntax: ---database-url=<dsn>`), so its own output is discarded and
	// the refusal names the flag alone (flagRefusal).
	flags := flag.NewFlagSet("dispatch-seed", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	databaseURL := flags.String("database-url", "", "the Postgres URL of the database to fill (required)")
	profile := flags.String("profile", "", "use expert-press instead of the default measurement corpus")
	scale := flags.Float64("scale", 1, "multiplier on the selected corpus; 0.01 seeds about 200 issues in the default corpus")
	noMigrate := flags.Bool("no-migrate", false, "do not migrate the database; use it as somebody else migrated it")
	if err := flags.Parse(args); err != nil {
		if !errors.Is(err, flag.ErrHelp) {
			fmt.Fprintf(stderr, "dispatch-seed: %s; the argument is not printed, since it can be a database URL and its password\n", flagRefusal(err))
		}
		flags.SetOutput(stderr)
		flags.PrintDefaults()
		return 2
	}
	if flags.NArg() > 0 {
		// Never quoted: a DSN given without its flag is the likeliest argument, password and all.
		fmt.Fprintf(stderr, "dispatch-seed: %d unexpected argument(s), not printed, since one can be a database URL and its password; the command takes flags alone: give the database as --database-url\n", flags.NArg())
		return 2
	}
	if strings.TrimSpace(*databaseURL) == "" {
		fmt.Fprintln(stderr, "dispatch-seed: --database-url is required")
		return 2
	}
	// Before the store reads it: the store's refusal and its parse error name DATABASE_URL, the
	// server's setting, so a value given here is refused, or named as one the pool cannot parse
	// (pgx's own settings and the pool_* ones the store's pool reads), by the flag that holds it.
	if err := pgdsn.Refusal("--database-url", *databaseURL); err != nil {
		fmt.Fprintf(stderr, "dispatch-seed: %v\n", err)
		return 2
	}
	if _, err := pgxpool.ParseConfig(*databaseURL); err != nil {
		fmt.Fprintf(stderr, "dispatch-seed: %v\n", pgdsn.ConnectError("--database-url", *databaseURL, err))
		return 2
	}
	if !(*scale > 0) || *scale > 1000 {
		fmt.Fprintf(stderr, "dispatch-seed: --scale must be above 0 and at most 1000, not %v\n", *scale)
		return 2
	}
	if !validProfile(*profile) {
		fmt.Fprintln(stderr, "dispatch-seed: --profile must be omitted or set to expert-press")
		return 2
	}
	if err := Seed(ctx, Options{DatabaseURL: *databaseURL, Profile: *profile, Scale: *scale, Migrate: !*noMigrate, Out: stdout}); err != nil {
		fmt.Fprintf(stderr, "dispatch-seed: %v\n", err)
		return 1
	}
	return 0
}

// flagRefusal is err, a parse error of Go's flag package, in words that name the flag and never
// the argument it refused, which can be a database URL given to the wrong flag
// (`--scale --database-url=<dsn>` gives -scale that URL as its value) or misspelt
// (`---database-url=<dsn>`). A name is printed only in a flag name's shape (flagNameShape): a
// misspelt flag can be the URL itself (`-postgres://<user>:<password>@…`).
func flagRefusal(err error) string {
	text := err.Error()
	if strings.HasPrefix(text, "invalid value ") || strings.HasPrefix(text, "invalid boolean value ") {
		// `invalid value "<value>" for flag -<name>: <why>`, `invalid boolean value "<value>" for -<name>: <why>`
		at := strings.LastIndex(text, " for flag -")
		skip := len(" for flag -")
		if at < 0 {
			at, skip = strings.LastIndex(text, " for -"), len(" for -")
		}
		if at >= 0 {
			name, _, _ := strings.Cut(text[at+skip:], ":")
			if flagNameShape.MatchString(name) {
				return "-" + name + " was given a value it cannot read"
			}
		}
		return "a flag was given a value it cannot read"
	}
	for prefix, why := range map[string]string{
		"flag needs an argument: ":        "needs a value, and none follows it",
		"flag provided but not defined: ": "is no flag dispatch-seed takes",
		"bad flag syntax: ":               "has no flag's syntax",
	} {
		if word, ok := strings.CutPrefix(text, prefix); ok {
			dashes := word[:len(word)-len(strings.TrimLeft(word, "-"))]
			name, _, _ := strings.Cut(strings.TrimLeft(word, "-"), "=")
			if flagNameShape.MatchString(name) {
				return fmt.Sprintf("%q %s", dashes+name, why)
			}
			return "an argument beginning with \"-\" " + why
		}
	}
	return "an argument cannot be read as a flag"
}

// flagNameShape is the shape of a flag's name: a letter, then letters, digits and "-".
var flagNameShape = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9-]*$`)

// Options are one run of the seed: the database it fills, how much of the full data set it writes
// (Scale), whether it brings the database to the current schema itself, and where it reports.
type Options struct {
	DatabaseURL string
	Profile     string
	Scale       float64
	Migrate     bool
	Out         io.Writer
}

// Seed fills the database Options names and reports every row count, distribution and measurement
// subject it wrote. It migrates the database with store.Migrate, the way cmd/dispatch's own
// subcommands do (openMigrated), rather than by booting a server, whose loops would write to the
// data set it is building. --no-migrate leaves that to the caller, which is what the two-commit
// measurement needs: the "before" side migrates from the release before this one and seeds with
// this tool.
//
// The refusal comes before the migration, so a --database-url that names a database in use by
// mistake is refused with that database as it was found. Migrating it first would apply this
// release's own schema change - this change's ten migrations, 20261101182419 to 20261101182522,
// which no release has run yet - to somebody else's database, and a refusal afterwards does not
// take that back.
func Seed(ctx context.Context, options Options) error {
	if !validProfile(options.Profile) {
		return errors.New("profile must be empty or expert-press")
	}
	var s sizes
	if options.Profile == expertPressProfile {
		s = newExpertPressSizes(options.Scale)
	} else {
		s = newSizes(options.Scale)
	}
	out := options.Out
	if out == nil {
		out = io.Discard
	}
	database, err := store.Open(ctx, options.DatabaseURL)
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Pool.Close()
	if err := refuseFilledDatabase(ctx, database); err != nil {
		return err
	}
	if options.Migrate {
		if err := database.Migrate(ctx); err != nil {
			return fmt.Errorf("migrate database: %w", err)
		}
	}
	_, err = seed(ctx, database, s, out)
	return err
}

// seed fills an open, migrated, empty database and answers the run, which holds the subjects the
// report printed. The tests seed the database storetest gave them through it, which is the same
// path Seed takes once it has opened and migrated one.
func seed(ctx context.Context, database *store.Store, sizes sizes, out io.Writer) (*seedRun, error) {
	if sizes.expertPress {
		fmt.Fprintln(out, "dispatch-seed: profile", expertPressProfile)
	}
	fmt.Fprintf(out, "dispatch-seed: scale %g, random seed %d, base time %s, server URL %s\n",
		sizes.Scale, randomSeed, baseTime.Format(time.RFC3339), serverURL)
	run := &seedRun{database: database, sizes: sizes, out: out, started: time.Now()}
	if err := run.do(ctx); err != nil {
		return nil, err
	}
	return run, nil
}

// seedTables are the tables the refusal reads: the two every other row of the data set hangs off,
// and the two the seed writes first, so both a database somebody else is using and a half-written
// run of this command hold rows in one of them.
var seedTables = []string{"projects", "issues"}

// refuseFilledDatabase refuses a database that already holds Dispatch data. The seed writes fixed
// keys, so a second run would fail halfway through on a duplicate key and leave a half-written
// data set; and a database somebody else filled is not the data set a measurement compares
// against. It names what it found, so the caller knows which database it pointed at.
//
// It runs before this command writes anything, the migration included, so the database it reads
// may carry no Dispatch schema at all: a table that is not there holds no row, and an empty
// database and one carrying an empty schema both pass it. Each table's presence is asked of the
// catalogue first (schemaCarriesTable).
func refuseFilledDatabase(ctx context.Context, database *store.Store) error {
	found := make([]string, 0, len(seedTables))
	for _, table := range seedTables {
		present, err := schemaCarriesTable(ctx, database, table)
		if err != nil {
			return err
		}
		if !present {
			continue
		}
		var rows int
		if err := database.Pool.QueryRow(ctx,
			`select count(*) from `+pgx.Identifier{table}.Sanitize()).Scan(&rows); err != nil {
			return fmt.Errorf("count the rows already in %s: %w", table, err)
		}
		if rows > 0 {
			found = append(found, fmt.Sprintf("%d %s rows", rows, table))
		}
	}
	if len(found) == 0 {
		return nil
	}
	return errors.New("the database already holds data (" + strings.Join(found, " and ") +
		"); dispatch-seed fills an empty database, so drop it and create it again")
}

// schemaCarriesTable answers whether the database's schema carries table, read from the catalogue
// (to_regclass). Every statement of the seed that names a table a schema may not carry asks here
// first, since a statement naming a table that does not exist fails whole when Postgres parses it,
// before any case or coalesce around it decides anything.
func schemaCarriesTable(ctx context.Context, database *store.Store, table string) (bool, error) {
	var present bool
	if err := database.Pool.QueryRow(ctx, `select to_regclass($1) is not null`, table).Scan(&present); err != nil {
		return false, fmt.Errorf("look for the %s table: %w", table, err)
	}
	return present, nil
}
