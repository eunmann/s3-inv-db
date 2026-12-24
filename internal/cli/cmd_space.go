package cli

import (
	"flag"
	"fmt"
	"os"

	"github.com/eunmann/s3-inv-db/internal/appconfig"
	"github.com/eunmann/s3-inv-db/pkg/format"
	"github.com/eunmann/s3-inv-db/pkg/indexread"
	"github.com/eunmann/s3-inv-db/pkg/pricing"
)

const defaultSplitCLILimit = 20

// amount is some objects, their bytes and, when their storage classes are
// known, what storing them costs a month.
type amount struct {
	ObjectCount      uint64 `json:"object_count"`
	TotalBytes       uint64 `json:"total_bytes"`
	CostMicrodollars uint64 `json:"monthly_cost_microdollars,omitempty"`
}

func amountOf(s indexread.Stats, classes []format.TierBreakdown, pt pricing.PriceTable) amount {
	return amount{ObjectCount: s.ObjectCount, TotalBytes: s.TotalBytes, CostMicrodollars: pricing.MonthlyTotalMicrodollars(classes, pt)}
}

type spacePart struct {
	Prefix string `json:"prefix"`
	// Own is what the prefix holds outside the parts below it, TotalBytes
	// all it holds.
	Own        amount `json:"own"`
	TotalBytes uint64 `json:"total_bytes"`
}

type spaceOutput struct {
	Prefix   string      `json:"prefix"`
	Parts    []spacePart `json:"parts"`
	Rest     amount      `json:"rest"`
	Total    amount      `json:"total"`
	MinBytes uint64      `json:"min_bytes"`
	// NoStorageClass is as in queryOutput.
	NoStorageClass bool `json:"no_storage_class,omitempty"`
}

// splitFlags are the flags space and changes share.
type splitFlags struct {
	config, prefix, prices, output *string
	limit                          *int
	logging                        *loggingFlags
}

func addSplitFlags(fs *flag.FlagSet) *splitFlags {
	return &splitFlags{
		config:  fs.String("config", "", "path to JSON config file"),
		prefix:  fs.String("prefix", "", "prefix to split (empty = root)"),
		limit:   fs.Int("limit", defaultSplitCLILimit, "most prefixes to list (0 = no limit)"),
		prices:  fs.String("price-table", "", "path to price table JSON (default: US East 1 prices)"),
		logging: addLoggingFlags(fs),
		output:  addOutputFlag(fs),
	}
}

// parse parses args and resolves the output format and price table.
func (f *splitFlags) parse(fs *flag.FlagSet, args []string) (OutputFormat, pricing.PriceTable, error) {
	var pt pricing.PriceTable
	if err := fs.Parse(args); err != nil {
		return "", pt, fmt.Errorf("parse flags: %w", err)
	}
	out, err := parseOutputFormat(*f.output)
	if err != nil {
		return "", pt, err
	}
	fileCfg, err := appconfig.Load(*f.config)
	if err != nil {
		return "", pt, fmt.Errorf("load config: %w", err)
	}
	initLogging(f.logging, fs, fileCfg)
	pt, err = LoadPriceTable(appconfig.PickFile(*f.prices, explicitFlags(fs)["price-table"], fileCfg, func(c *appconfig.Config) *string { return c.PriceTable }))

	return out, pt, err
}

func runSpace(args []string) error {
	fs := flag.NewFlagSet("space", flag.ContinueOnError)
	indexDir := fs.String("index", "", "index directory to query")
	flags := addSplitFlags(fs)
	out, pt, err := flags.parse(fs, args)
	if err != nil {
		return err
	}
	if *indexDir == "" {
		return ErrIndexRequired
	}
	idx, err := indexread.Open(*indexDir)
	if err != nil {
		return fmt.Errorf("open index: %w", err)
	}
	defer idx.Close()
	pos, ok := idx.Lookup(*flags.prefix)
	if !ok {
		return fmt.Errorf("%w: %s", ErrPrefixNotFound, *flags.prefix)
	}
	split, err := idx.SplitSpace(pos, *flags.limit)
	if err != nil {
		return fmt.Errorf("split space: %w", err)
	}
	resp := spaceOutput{
		Prefix:         *flags.prefix,
		Parts:          make([]spacePart, 0, len(split.Parts)),
		Rest:           amountOf(split.Rest, split.RestTiers, pt),
		Total:          amountOf(split.Total, idx.TierBreakdown(pos), pt),
		MinBytes:       split.MinBytes,
		NoStorageClass: idx.NoStorageClass(),
	}
	for i := range split.Parts {
		p := &split.Parts[i]
		name, err := idx.PrefixString(p.Pos)
		if err != nil {
			return fmt.Errorf("prefix string: %w", err)
		}
		resp.Parts = append(resp.Parts, spacePart{Prefix: name, Own: amountOf(p.Own, p.OwnTiers, pt), TotalBytes: p.Total.TotalBytes})
	}
	if out == OutputJSON {
		return writeJSON(os.Stdout, resp)
	}
	fmt.Fprintf(os.Stdout, "Where the space is under %q:\n", resp.Prefix)
	line := func(name string, a amount) {
		cost := ""
		if !resp.NoStorageClass {
			cost = ", " + pricing.FormatCost(a.CostMicrodollars) + "/month"
		}
		fmt.Fprintf(os.Stdout, "  %5.1f%%  %s: %d bytes, %d objects%s\n", percent(a.TotalBytes, resp.Total.TotalBytes), name, a.TotalBytes, a.ObjectCount, cost)
	}
	for _, p := range resp.Parts {
		line(p.Prefix, p.Own)
	}
	line("everything else", resp.Rest)
	line("total", resp.Total)

	return nil
}

func percent(part, whole uint64) float64 {
	const all = 100
	if whole == 0 {
		return 0
	}

	return float64(part) / float64(whole) * all
}

type changesPart struct {
	Prefix string `json:"prefix"`
	Status string `json:"status"`
	// OwnFrom and OwnTo are what the prefix holds outside the parts below
	// it.
	OwnFrom amount `json:"own_from"`
	OwnTo   amount `json:"own_to"`
}

type changesOutput struct {
	From     string        `json:"from"`
	To       string        `json:"to"`
	Prefix   string        `json:"prefix"`
	Parts    []changesPart `json:"parts"`
	RestFrom amount        `json:"rest_from"`
	RestTo   amount        `json:"rest_to"`
	// TotalFrom and TotalTo are the prefix itself.
	TotalFrom amount `json:"total_from"`
	TotalTo   amount `json:"total_to"`
	MinBytes  uint64 `json:"min_bytes"`
	// HasCost is set when both indexes know storage classes.
	HasCost bool `json:"has_cost"`
}

func runChanges(args []string) error {
	fs := flag.NewFlagSet("changes", flag.ContinueOnError)
	fromDir := fs.String("from", "", "baseline index directory")
	toDir := fs.String("to", "", "comparison index directory")
	flags := addSplitFlags(fs)
	out, pt, err := flags.parse(fs, args)
	if err != nil {
		return err
	}
	if *fromDir == "" {
		return ErrFromIndexRequired
	}
	if *toDir == "" {
		return ErrToIndexRequired
	}
	from, err := indexread.Open(*fromDir)
	if err != nil {
		return fmt.Errorf("open from index: %w", err)
	}
	defer from.Close()
	to, err := indexread.Open(*toDir)
	if err != nil {
		return fmt.Errorf("open to index: %w", err)
	}
	defer to.Close()

	split, err := indexread.SplitChanges(from, to, *flags.prefix, *flags.limit)
	if err != nil {
		return fmt.Errorf("split changes: %w", err)
	}
	if !split.InBefore && !split.InAfter {
		return fmt.Errorf("%w: %s", ErrPrefixNotFound, *flags.prefix)
	}
	own := func(s indexread.SideOwn) amount { return amountOf(s.Stats, s.Tiers, pt) }
	resp := changesOutput{
		From: *fromDir, To: *toDir, Prefix: *flags.prefix,
		Parts:    make([]changesPart, 0, len(split.Parts)),
		RestFrom: own(split.RestBefore), RestTo: own(split.RestAfter),
		TotalFrom: totalAt(from, *flags.prefix, pt), TotalTo: totalAt(to, *flags.prefix, pt),
		MinBytes: split.MinBytes, HasCost: !from.NoStorageClass() && !to.NoStorageClass(),
	}
	for i := range split.Parts {
		p := &split.Parts[i]
		status := statusChanged
		switch {
		case !p.InBefore:
			status = statusAdded
		case !p.InAfter:
			status = statusRemoved
		}
		resp.Parts = append(resp.Parts, changesPart{Prefix: p.Prefix, Status: status, OwnFrom: own(p.OwnBefore), OwnTo: own(p.OwnAfter)})
	}
	if out == OutputJSON {
		return writeJSON(os.Stdout, resp)
	}
	printChangesText(resp)

	return nil
}

func totalAt(idx *indexread.Index, prefix string, pt pricing.PriceTable) amount {
	pos, ok := idx.Lookup(prefix)
	if !ok {
		return amount{}
	}

	return amountOf(idx.Stats(pos), idx.TierBreakdown(pos), pt)
}

func printChangesText(r changesOutput) {
	fmt.Fprintf(os.Stdout, "What changed under %q, %s to %s:\n", r.Prefix, r.From, r.To)
	line := func(name string, a, b amount) {
		cost := ""
		if r.HasCost {
			cost = fmt.Sprintf(", %s to %s/month", pricing.FormatCost(a.CostMicrodollars), pricing.FormatCost(b.CostMicrodollars))
		}
		fmt.Fprintf(os.Stdout, "  %s: %+d bytes, %+d objects%s\n", name, safeDelta(b.TotalBytes, a.TotalBytes), safeDelta(b.ObjectCount, a.ObjectCount), cost)
	}
	for _, p := range r.Parts {
		line("["+p.Status+"] "+p.Prefix, p.OwnFrom, p.OwnTo)
	}
	line("everything else", r.RestFrom, r.RestTo)
	line("total", r.TotalFrom, r.TotalTo)
}
