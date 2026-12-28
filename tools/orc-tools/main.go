package main

import (
	"fmt"
	"io"
	"os"
)

// version is overridden at build time via -ldflags "-X main.version=vX.Y.Z".
var version = "dev"

type command struct {
	name    string
	summary string
	run     func(args []string, stdout, stderr io.Writer) error
}

var commands = []command{
	{name: "meta", summary: "print metadata of ORC file(s)", run: runMeta},
	{name: "data", summary: "print data of ORC file(s) as JSON or CSV", run: runData},
	{name: "count", summary: "recursively find *.orc and print the number of rows", run: runCount},
	{name: "scan", summary: "scan ORC file(s) for verification and benchmarking", run: runScan},
	{name: "sizes", summary: "list size on disk of each column", run: runSizes},
	{name: "json-schema", summary: "determine the ORC schema of JSON documents", run: runJSONSchema},
	{name: "convert", summary: "convert CSV, JSON, or ORC files into an ORC file", run: runConvert},
	{name: "merge", summary: "merge multiple ORC files into a single ORC file", run: runMerge},
	{name: "version", summary: "print the version of orc-tools", run: runVersion},
}

func main() {
	if err := run(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintf(os.Stderr, "orc-tools: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		printUsage(stderr)
		return nil
	}
	sub := args[0]
	if sub == "-h" || sub == "--help" || sub == "help" {
		printUsage(stdout)
		return nil
	}
	if sub == "-v" || sub == "--version" {
		return runVersion(nil, stdout, stderr)
	}
	for _, cmd := range commands {
		if cmd.name == sub {
			return cmd.run(args[1:], stdout, stderr)
		}
	}
	printUsage(stderr)
	return fmt.Errorf("unknown subcommand %q", sub)
}

func printUsage(w io.Writer) {
	fmt.Fprintln(w, "Usage: orc-tools <command> [options] [args...]")
	fmt.Fprintln(w, "")
	fmt.Fprintln(w, "Commands:")
	for _, cmd := range commands {
		fmt.Fprintf(w, "  %-13s %s\n", cmd.name, cmd.summary)
	}
	fmt.Fprintln(w, "")
	fmt.Fprintln(w, "Run 'orc-tools <command> -h' for command-specific help.")
}

func runVersion(_ []string, stdout, _ io.Writer) error {
	fmt.Fprintf(stdout, "orc-tools %s\n", version)
	return nil
}
