package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"

	"github.com/wgzhao/orc-go"
)

func runMeta(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("meta", flag.ContinueOnError)
	fs.SetOutput(stderr)
	raw := fs.Bool("raw", false, "print metadata as JSON")
	fs.BoolVar(raw, "r", false, "print metadata as JSON (shorthand)")
	verbose := fs.Bool("verbose", false, "include stripe-level column statistics")
	fs.BoolVar(verbose, "v", false, "include stripe-level column statistics (shorthand)")
	fs.Usage = func() {
		fmt.Fprintln(stderr, "Usage: orc-tools meta [options] <file>...")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() == 0 {
		fs.Usage()
		return errors.New("at least one ORC file path is required")
	}

	files, err := collectORCFiles(fs.Args())
	if err != nil {
		return err
	}
	for i, path := range files {
		if i > 0 && !*raw {
			fmt.Fprintln(stdout)
		}
		if err := printFileMeta(path, *raw, *verbose, stdout); err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
	}
	return nil
}

type metaJSON struct {
	File                 string            `json:"file"`
	FileVersion          string            `json:"fileVersion"`
	Writer               string            `json:"writer"`
	WriterVersion        uint32            `json:"writerVersion"`
	Compression          string            `json:"compression"`
	CompressionBlockSize uint64            `json:"compressionBlockSize"`
	Rows                 int               `json:"rows"`
	Type                 string            `json:"type"`
	RowIndexStride       uint32            `json:"rowIndexStride"`
	FileLength           int64             `json:"fileLength"`
	PaddingLength        int64             `json:"paddingLength"`
	UserMetadata         map[string]string `json:"userMetadata,omitempty"`
	Stripes              []stripeMetaJSON  `json:"stripes"`
	FileStatistics       []colStatJSON     `json:"fileStatistics"`
}

type stripeMetaJSON struct {
	Index          int           `json:"index"`
	Offset         uint64        `json:"offset"`
	DataLength     uint64        `json:"dataLength"`
	IndexLength    uint64        `json:"indexLength"`
	FooterLength   uint64        `json:"footerLength"`
	NumberOfRows   uint64        `json:"numberOfRows"`
	WriterTimezone string        `json:"writerTimezone,omitempty"`
	Statistics     []colStatJSON `json:"statistics,omitempty"`
}

type colStatJSON struct {
	Column  int    `json:"column"`
	Summary string `json:"summary"`
}

func printFileMeta(path string, raw, verbose bool, out io.Writer) error {
	r, err := orc.Open(path)
	if err != nil {
		return err
	}
	defer r.Close()

	ps := r.PostScript()
	footer := r.Footer()
	meta := r.Metadata()
	fileSize := r.FileSize()

	var usedBytes int64 = 3 // "ORC" header magic
	stripes := footer.GetStripes()
	for _, s := range stripes {
		usedBytes += int64(s.GetIndexLength() + s.GetDataLength() + s.GetFooterLength())
	}
	usedBytes += int64(ps.GetMetadataLength() + ps.GetFooterLength())
	// PostScript itself is typically <= 255 bytes plus 1 trailing length byte;
	// calculate padding as file length minus content and tail components.
	padding := int64(0)
	if len(stripes) > 0 {
		lastEnd := int64(stripes[len(stripes)-1].GetOffset() + stripes[len(stripes)-1].GetIndexLength() + stripes[len(stripes)-1].GetDataLength() + stripes[len(stripes)-1].GetFooterLength())
		tailStart := fileSize - int64(ps.GetMetadataLength()) - int64(ps.GetFooterLength()) - 256
		if tailStart > lastEnd {
			_ = tailStart
		}
		_ = lastEnd
	}
	if fileSize > usedBytes {
		padding = fileSize - usedBytes
	}

	if raw {
		mj := metaJSON{
			File:                 path,
			FileVersion:          formatFileVersion(ps.GetVersion()),
			Writer:               formatWriterName(footer.GetWriter()),
			WriterVersion:        ps.GetWriterVersion(),
			Compression:          ps.GetCompression().String(),
			CompressionBlockSize: ps.GetCompressionBlockSize(),
			Rows:                 r.NumRows(),
			Type:                 r.Schema().String(),
			RowIndexStride:       footer.GetRowIndexStride(),
			FileLength:           fileSize,
			PaddingLength:        padding,
			Stripes:              make([]stripeMetaJSON, 0, len(stripes)),
			FileStatistics:       make([]colStatJSON, 0, len(footer.GetStatistics())),
		}
		if len(footer.GetMetadata()) > 0 {
			mj.UserMetadata = make(map[string]string, len(footer.GetMetadata()))
			for _, item := range footer.GetMetadata() {
				mj.UserMetadata[item.GetName()] = string(item.GetValue())
			}
		}
		for i, cs := range footer.GetStatistics() {
			mj.FileStatistics = append(mj.FileStatistics, colStatJSON{
				Column:  i,
				Summary: formatColumnStats(cs),
			})
		}
		stripeStats := meta.GetStripeStats()
		for i, s := range stripes {
			sm := stripeMetaJSON{
				Index:        i,
				Offset:       s.GetOffset(),
				DataLength:   s.GetDataLength(),
				IndexLength:  s.GetIndexLength(),
				FooterLength: s.GetFooterLength(),
				NumberOfRows: s.GetNumberOfRows(),
			}
			if sf, err := r.StripeFooter(i); err == nil {
				sm.WriterTimezone = sf.GetWriterTimezone()
			}
			if verbose && i < len(stripeStats) {
				for colIdx, cs := range stripeStats[i].GetColStats() {
					sm.Statistics = append(sm.Statistics, colStatJSON{
						Column:  colIdx,
						Summary: formatColumnStats(cs),
					})
				}
			}
			mj.Stripes = append(mj.Stripes, sm)
		}
		enc := json.NewEncoder(out)
		enc.SetIndent("", "  ")
		return enc.Encode(mj)
	}

	fmt.Fprintf(out, "Structure for %s\n", path)
	fmt.Fprintf(out, "File Version: %s with %s (writer version %d)\n",
		formatFileVersion(ps.GetVersion()),
		formatWriterName(footer.GetWriter()),
		ps.GetWriterVersion(),
	)
	fmt.Fprintf(out, "Rows: %d\n", r.NumRows())
	fmt.Fprintf(out, "Compression: %s\n", ps.GetCompression().String())
	if ps.CompressionBlockSize != nil {
		fmt.Fprintf(out, "Compression size: %d\n", ps.GetCompressionBlockSize())
	}
	fmt.Fprintf(out, "Type: %s\n", r.Schema().String())
	if footer.RowIndexStride != nil {
		fmt.Fprintf(out, "Row Index Stride: %d\n", footer.GetRowIndexStride())
	}

	fmt.Fprintln(out, "\nStripe Statistics:")
	stripeStats := meta.GetStripeStats()
	if verbose {
		for i, ss := range stripeStats {
			fmt.Fprintf(out, "  Stripe %d:\n", i+1)
			for colIdx, cs := range ss.GetColStats() {
				fmt.Fprintf(out, "    Column %d: %s\n", colIdx, formatColumnStats(cs))
			}
		}
	} else {
		fmt.Fprintf(out, "  (%d stripe(s); use -v to print stripe-level statistics)\n", len(stripes))
	}

	fmt.Fprintln(out, "\nFile Statistics:")
	for i, cs := range footer.GetStatistics() {
		fmt.Fprintf(out, "  Column %d: %s\n", i, formatColumnStats(cs))
	}

	fmt.Fprintln(out, "\nStripes:")
	for i, s := range stripes {
		tz := ""
		if sf, err := r.StripeFooter(i); err == nil && sf.GetWriterTimezone() != "" {
			tz = " timezone: " + sf.GetWriterTimezone()
		}
		fmt.Fprintf(out, "  Stripe: offset: %d data: %d rows: %d index: %d footer: %d%s\n",
			s.GetOffset(), s.GetDataLength(), s.GetNumberOfRows(), s.GetIndexLength(), s.GetFooterLength(), tz)
	}

	if items := footer.GetMetadata(); len(items) > 0 {
		fmt.Fprintln(out, "\nUser Metadata:")
		for _, item := range items {
			fmt.Fprintf(out, "  %s=%s\n", item.GetName(), string(item.GetValue()))
		}
	}

	fmt.Fprintf(out, "\nFile length: %d bytes\n", fileSize)
	fmt.Fprintf(out, "Metadata length: %d bytes\n", ps.GetMetadataLength())
	fmt.Fprintf(out, "Footer length: %d bytes\n", ps.GetFooterLength())
	return nil
}
