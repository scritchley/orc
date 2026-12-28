package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func examplePath(name string) string {
	return filepath.Join("..", "..", "examples", name)
}

func TestVersionAndHelp(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if err := run([]string{"version"}, &stdout, &stderr); err != nil {
		t.Fatalf("version failed: %v", err)
	}
	if !strings.HasPrefix(stdout.String(), "orc-tools ") {
		t.Fatalf("unexpected version output: %q", stdout.String())
	}

	stdout.Reset()
	stderr.Reset()
	if err := run([]string{"--help"}, &stdout, &stderr); err != nil {
		t.Fatalf("help failed: %v", err)
	}
	for _, cmd := range []string{"meta", "data", "count", "scan", "sizes", "json-schema", "convert", "merge", "version"} {
		if !strings.Contains(stdout.String(), cmd) {
			t.Errorf("help output missing command %q", cmd)
		}
	}
}

func TestMeta(t *testing.T) {
	file := examplePath("demo-12-zlib.orc")
	var stdout, stderr bytes.Buffer
	if err := run([]string{"meta", "-v", file}, &stdout, &stderr); err != nil {
		t.Fatalf("meta failed: %v", err)
	}
	out := stdout.String()
	for _, want := range []string{"Structure for ", "File Version:", "Rows:", "Compression: ZLIB", "Type:", "File Statistics:", "Stripes:"} {
		if !strings.Contains(out, want) {
			t.Errorf("meta output missing %q:\n%s", want, out)
		}
	}

	stdout.Reset()
	stderr.Reset()
	if err := run([]string{"meta", "-r", file}, &stdout, &stderr); err != nil {
		t.Fatalf("meta -r failed: %v", err)
	}
	var parsed map[string]any
	if err := json.Unmarshal(stdout.Bytes(), &parsed); err != nil {
		t.Fatalf("meta -r output is not valid JSON: %v\n%s", err, stdout.String())
	}
	if parsed["compression"] != "ZLIB" {
		t.Errorf("expected compression ZLIB, got %v", parsed["compression"])
	}
}

func TestDataJSONAndCSV(t *testing.T) {
	file := examplePath("TestOrcFile.test1.orc")
	var stdout, stderr bytes.Buffer
	if err := run([]string{"data", "-n", "1", "-c", "boolean1,int1,string1", file}, &stdout, &stderr); err != nil {
		t.Fatalf("data json failed: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
	if len(lines) != 1 {
		t.Fatalf("expected 1 JSON line, got %d: %q", len(lines), stdout.String())
	}
	var row map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &row); err != nil {
		t.Fatalf("invalid JSON line: %v (%s)", err, lines[0])
	}
	if row["string1"] != "hi" {
		t.Errorf("expected string1=hi, got %v", row["string1"])
	}

	stdout.Reset()
	stderr.Reset()
	if err := run([]string{"data", "-f", "csv", "--header", "-c", "boolean1,int1,string1", file}, &stdout, &stderr); err != nil {
		t.Fatalf("data csv failed: %v", err)
	}
	csvLines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
	if len(csvLines) != 3 {
		t.Fatalf("expected header + 2 rows, got %d:\n%s", len(csvLines), stdout.String())
	}
	if csvLines[0] != "boolean1,int1,string1" {
		t.Errorf("unexpected header: %q", csvLines[0])
	}
}

func TestCountAndScan(t *testing.T) {
	file := examplePath("demo-12-zlib.orc")
	var stdout, stderr bytes.Buffer
	if err := run([]string{"count", "-v", file}, &stdout, &stderr); err != nil {
		t.Fatalf("count failed: %v", err)
	}
	if !strings.Contains(stdout.String(), "1920800") {
		t.Errorf("expected row count 1920800 for demo-12-zlib.orc, got %q", stdout.String())
	}

	stdout.Reset()
	stderr.Reset()
	if err := run([]string{"scan", "-s", examplePath("TestOrcFile.test1.orc")}, &stdout, &stderr); err != nil {
		t.Fatalf("scan failed: %v", err)
	}
	if !strings.Contains(stdout.String(), "Rows: 2") || !strings.Contains(stdout.String(), "Schema:") {
		t.Errorf("unexpected scan output: %q", stdout.String())
	}
}

func TestSizes(t *testing.T) {
	file := examplePath("TestOrcFile.test1.orc")
	var stdout, stderr bytes.Buffer
	if err := run([]string{"sizes", file}, &stdout, &stderr); err != nil {
		t.Fatalf("sizes failed: %v", err)
	}
	if !strings.Contains(stdout.String(), "Total rows: 2") {
		t.Errorf("unexpected sizes output: %q", stdout.String())
	}

	stdout.Reset()
	stderr.Reset()
	if err := run([]string{"sizes", "--json", file}, &stdout, &stderr); err != nil {
		t.Fatalf("sizes --json failed: %v", err)
	}
	var parsed struct {
		TotalRows int64        `json:"totalRows"`
		Columns   []columnSize `json:"columns"`
	}
	if err := json.Unmarshal(stdout.Bytes(), &parsed); err != nil {
		t.Fatalf("sizes --json invalid JSON: %v", err)
	}
	if parsed.TotalRows != 2 || len(parsed.Columns) == 0 {
		t.Errorf("unexpected sizes JSON: %+v", parsed)
	}
}

func TestJSONSchemaAndConvertAndMerge(t *testing.T) {
	tmp := t.TempDir()
	jsonPath := filepath.Join(tmp, "sample.json")
	data := strings.Join([]string{
		`{"id": 1, "name": "alice", "score": 95, "active": true}`,
		`{"id": 2, "name": "bob", "score": 88.5, "active": false, "note": "hi"}`,
	}, "\n") + "\n"
	if err := os.WriteFile(jsonPath, []byte(data), 0644); err != nil {
		t.Fatal(err)
	}

	// json-schema
	var stdout, stderr bytes.Buffer
	if err := run([]string{"json-schema", jsonPath}, &stdout, &stderr); err != nil {
		t.Fatalf("json-schema failed: %v", err)
	}
	wantSchema := "struct<active:boolean,id:bigint,name:string,note:string,score:double>"
	if strings.TrimSpace(stdout.String()) != wantSchema {
		t.Fatalf("expected schema %s, got %s", wantSchema, stdout.String())
	}

	stdout.Reset()
	if err := run([]string{"json-schema", "-t", "--table-name", "users", jsonPath}, &stdout, &stderr); err != nil {
		t.Fatalf("json-schema -t failed: %v", err)
	}
	if !strings.Contains(stdout.String(), "CREATE TABLE users") || !strings.Contains(stdout.String(), "STORED AS ORC;") {
		t.Fatalf("unexpected DDL: %s", stdout.String())
	}

	// convert JSON -> ORC
	orcA := filepath.Join(tmp, "a.orc")
	stdout.Reset()
	if err := run([]string{"convert", "-o", orcA, "--compress", "zstd", jsonPath}, &stdout, &stderr); err != nil {
		t.Fatalf("convert json failed: %v", err)
	}

	// convert CSV -> ORC with explicit schema
	csvPath := filepath.Join(tmp, "sample.csv")
	csvData := "id,name,score\n3,charlie,91.25\n4,dana,79.5\n"
	if err := os.WriteFile(csvPath, []byte(csvData), 0644); err != nil {
		t.Fatal(err)
	}
	orcCSV := filepath.Join(tmp, "csv.orc")
	stdout.Reset()
	if err := run([]string{"convert", "-o", orcCSV, "--header", "--schema", "struct<id:bigint,name:string,score:double>", csvPath}, &stdout, &stderr); err != nil {
		t.Fatalf("convert csv failed: %v", err)
	}

	// merge two identical-schema ORC files
	orcB := filepath.Join(tmp, "b.orc")
	stdout.Reset()
	if err := run([]string{"convert", "-o", orcB, "--compress", "snappy", jsonPath}, &stdout, &stderr); err != nil {
		t.Fatalf("convert second json failed: %v", err)
	}
	merged := filepath.Join(tmp, "merged.orc")
	stdout.Reset()
	if err := run([]string{"merge", "-o", merged, orcA, orcB}, &stdout, &stderr); err != nil {
		t.Fatalf("merge failed: %v", err)
	}

	stdout.Reset()
	if err := run([]string{"count", merged}, &stdout, &stderr); err != nil {
		t.Fatalf("count merged failed: %v", err)
	}
	if strings.TrimSpace(stdout.String()) != "4" {
		t.Fatalf("expected 4 rows in merged ORC, got %q", stdout.String())
	}

	stdout.Reset()
	if err := run([]string{"data", merged}, &stdout, &stderr); err != nil {
		t.Fatalf("data merged failed: %v", err)
	}
	if len(strings.Split(strings.TrimSpace(stdout.String()), "\n")) != 4 {
		t.Fatalf("expected 4 JSON rows from merged ORC, got:\n%s", stdout.String())
	}
}
