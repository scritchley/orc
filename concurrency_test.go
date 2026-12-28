package orc

import (
	"bytes"
	"fmt"
	"io"
	"sync"
	"testing"
)

func TestWriterConcurrentWrites(t *testing.T) {
	codecs := []struct {
		name  string
		codec CompressionCodec
	}{
		{"None", CompressionNone{}},
		{"Snappy", CompressionSnappy{}},
		{"Zstd", CompressionZstd{Concurrency: 4}},
	}
	for _, tc := range codecs {
		t.Run(tc.name, func(t *testing.T) {
			schema, err := ParseSchema("struct<i:int>")
			if err != nil {
				t.Fatal(err)
			}
			var buf bytes.Buffer
			w, err := NewWriter(&buf, SetSchema(schema), SetCompression(tc.codec))
			if err != nil {
				t.Fatal(err)
			}

			const goroutines = 8
			const perGoroutine = 250
			errCh := make(chan error, goroutines)
			var wg sync.WaitGroup
			for g := 0; g < goroutines; g++ {
				wg.Add(1)
				go func(g int) {
					defer wg.Done()
					for i := 0; i < perGoroutine; i++ {
						if err := w.Write(int64(g*1000 + i)); err != nil {
							errCh <- err
							return
						}
					}
				}(g)
			}
			wg.Wait()
			close(errCh)
			for err := range errCh {
				t.Fatalf("concurrent Write: %v", err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}

			r, err := NewReader(&bytesSizedReaderAt{bytes.NewBuffer(buf.Bytes())})
			if err != nil {
				t.Fatal(err)
			}
			c := r.Select("i")
			seen := make(map[int64]int)
			for c.Stripes() {
				for c.Next() {
					v, ok := c.Row()[0].(int64)
					if !ok {
						t.Fatalf("unexpected value %#v", c.Row()[0])
					}
					seen[v]++
				}
			}
			if err := c.Err(); err != nil {
				t.Fatal(err)
			}
			if len(seen) != goroutines*perGoroutine {
				t.Fatalf("got %d distinct rows, want %d", len(seen), goroutines*perGoroutine)
			}
			for g := 0; g < goroutines; g++ {
				for i := 0; i < perGoroutine; i++ {
					if seen[int64(g*1000+i)] != 1 {
						t.Fatalf("value %d appeared %d times", g*1000+i, seen[int64(g*1000+i)])
					}
				}
			}
		})
	}
}

func TestSharedSchemaConcurrentWriters(t *testing.T) {
	schema, err := ParseSchema("struct<i:int,s:string>")
	if err != nil {
		t.Fatal(err)
	}
	const goroutines = 4
	const rows = 300
	bufs := make([]bytes.Buffer, goroutines)
	errCh := make(chan error, goroutines)
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			w, err := NewWriter(&bufs[g], SetSchema(schema), SetCompression(CompressionZstd{Concurrency: 2}))
			if err != nil {
				errCh <- err
				return
			}
			for i := 0; i < rows; i++ {
				if err := w.Write(int64(g*rows+i), fmt.Sprintf("g%d-row-%d", g, i)); err != nil {
					errCh <- err
					return
				}
			}
			if err := w.Close(); err != nil {
				errCh <- err
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("writer error: %v", err)
	}
	for g := 0; g < goroutines; g++ {
		r, err := NewReader(&bytesSizedReaderAt{bytes.NewBuffer(bufs[g].Bytes())})
		if err != nil {
			t.Fatalf("writer %d reader: %v", g, err)
		}
		c := r.Select("i", "s")
		idx := 0
		for c.Stripes() {
			for c.Next() {
				wantI := int64(g*rows + idx)
				wantS := fmt.Sprintf("g%d-row-%d", g, idx)
				if c.Row()[0] != wantI || c.Row()[1] != wantS {
					t.Fatalf("writer %d row %d = %v, want [%d %s]", g, idx, c.Row(), wantI, wantS)
				}
				idx++
			}
		}
		if err := c.Err(); err != nil {
			t.Fatalf("writer %d cursor: %v", g, err)
		}
		if idx != rows {
			t.Fatalf("writer %d got %d rows, want %d", g, idx, rows)
		}
	}
}

func TestSharedSchemaConcurrentSelect(t *testing.T) {
	r, err := Open("examples/demo-11-none.orc")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	const goroutines = 4
	errCh := make(chan error, goroutines)
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c := r.Select(r.Schema().Columns()...)
			count := 0
			for i := 0; i < 2 && c.Stripes(); i++ {
				for j := 0; j < 100 && c.Next(); j++ {
					count++
				}
			}
			if err := c.Err(); err != nil {
				errCh <- err
				return
			}
			if count == 0 {
				errCh <- fmt.Errorf("no rows read")
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestZstdConcurrentCodecUse(t *testing.T) {
	codec := CompressionZstd{Level: 3, Concurrency: 4}
	const goroutines = 8
	errCh := make(chan error, goroutines)
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			var buf bytes.Buffer
			enc := codec.Encoder(&buf)
			var payload bytes.Buffer
			for i := 0; i < 1000; i++ {
				fmt.Fprintf(&payload, "goroutine-%d-row-%d", g, i)
			}
			if _, err := enc.Write(payload.Bytes()); err != nil {
				errCh <- err
				return
			}
			if err := enc.Close(); err != nil {
				errCh <- err
				return
			}
			got, err := io.ReadAll(codec.Decoder(&buf))
			if err != nil {
				errCh <- err
				return
			}
			if !bytes.Equal(got, payload.Bytes()) {
				errCh <- fmt.Errorf("decoded %d bytes, want %d", len(got), payload.Len())
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}
