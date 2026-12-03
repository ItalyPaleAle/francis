package main

import (
	"context"
	"flag"
	"fmt"
	"os"

	"github.com/italypaleale/francis/internal/runtime"
)

func init() {
	// The print-ca subcommand derives and prints the cluster CA, so operators can pin it out-of-band
	registerSubcommand("print-ca", runPrintCA)
}

// runPrintCA derives the cluster roots from the configured runtime PSKs and writes the PEM-encoded certificates to stdout
// The ML-DSA-87 roots come first, each preceded by a comment line naming its algorithm, so operators can pin them before the cluster switches to them
// PEM parsers skip text outside of PEM blocks, so the output can be pinned as-is
func runPrintCA(_ context.Context, args []string) int {
	fs := flag.NewFlagSet("print-ca", flag.ExitOnError)

	var configFile string
	fs.StringVar(&configFile, "c", "", "Config file to load")
	_ = fs.Parse(args)

	// Resolve the config file from the -c flag, the FRANCIS_CONFIG env var, or the well-known paths
	configPath, err := resolveConfigPath(configFile)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error loading configuration: %v\n", err)
		return 1
	}

	cfg, err := loadConfig(configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error loading configuration: %v\n", err)
		return 1
	}

	psks, err := cfg.parsePSKs()
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		return 1
	}

	bundle, err := runtime.CABundlePEM(psks...)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error deriving CA: %v\n", err)
		return 1
	}

	for _, root := range bundle {
		fmt.Fprintf(os.Stdout, "# %s\n", root.Algorithm)
		_, _ = os.Stdout.Write(root.PEM)
	}

	return 0
}
