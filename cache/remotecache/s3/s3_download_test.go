package s3

import (
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	digest "github.com/opencontainers/go-digest"
	ocispecs "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/require"
)

type fakeS3 struct {
	*httptest.Server
	gets    atomic.Int64
	failAt  atomic.Int64 // 1-based GET number that fails with 500, 0 = never
	missing atomic.Bool
}

func newFakeS3(t *testing.T, data []byte) *fakeS3 {
	t.Helper()
	f := &fakeS3{}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if f.missing.Load() {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusNotFound)
			fmt.Fprint(w, `<Error><Code>NoSuchKey</Code><Message>nope</Message></Error>`)
			return
		}
		w.Header().Set("ETag", `"fake"`)
		w.Header().Set("Accept-Ranges", "bytes")
		if r.Method == http.MethodHead {
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			return
		}
		n := f.gets.Add(1)
		if fa := f.failAt.Load(); fa != 0 && n == fa {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusForbidden)
			fmt.Fprint(w, `<Error><Code>AccessDenied</Code><Message>denied</Message></Error>`)
			return
		}
		if m := r.Header.Get("If-Match"); m != "" && m != `"fake"` {
			w.WriteHeader(http.StatusPreconditionFailed)
			return
		}
		rng := r.Header.Get("Range")
		if rng == "" {
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.Write(data)
			return
		}
		parts := strings.SplitN(strings.TrimPrefix(rng, "bytes="), "-", 2)
		start, _ := strconv.Atoi(parts[0])
		end := len(data) - 1
		if parts[1] != "" {
			end, _ = strconv.Atoi(parts[1])
		}
		if start >= len(data) {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
			fmt.Fprint(w, `<Error><Code>InvalidRange</Code><Message>bad range</Message></Error>`)
			return
		}
		end = min(end, len(data)-1)
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
		w.Header().Set("Content-Length", strconv.Itoa(end-start+1))
		w.WriteHeader(http.StatusPartialContent)
		w.Write(data[start : end+1])
	}))
	t.Cleanup(f.Close)
	return f
}

var testModes = []struct {
	name string
	dl   downloadConfig
}{
	{name: "stream"},
	{name: "downloader", dl: downloadConfig{concurrency: 4, partSize: 1000, bufferSize: 4000}},
	{name: "downloader-c1", dl: downloadConfig{concurrency: 1, partSize: 1000, bufferSize: 1000}},
	{name: "downloader-bigpart", dl: downloadConfig{concurrency: 3, partSize: 1 << 20, bufferSize: 3 << 20}},
}

func newTestClient(t *testing.T, srv *fakeS3, dl downloadConfig) *s3Client {
	t.Helper()
	c, err := newS3Client(context.Background(), Config{
		Bucket: "b", Region: "us-east-1", EndpointURL: srv.URL, UsePathStyle: true,
		AccessKeyID: "a", SecretAccessKey: "s", RetryMaxAttempts: 1,
		DownloadConcurrency: dl.concurrency, DownloadPartSize: dl.partSize, DownloadBufferSize: dl.bufferSize,
	})
	require.NoError(t, err)
	return c
}

func randBytes(t *testing.T, n int) []byte {
	b := make([]byte, n)
	_, err := rand.Read(b)
	require.NoError(t, err)
	return b
}

func desc(data []byte) ocispecs.Descriptor {
	return ocispecs.Descriptor{Digest: digest.FromBytes(data), Size: int64(len(data))}
}

// readAll mimics content.Copy: sequential ReadAt with a fixed buffer until EOF.
func readAll(ra io.ReaderAt, start int64, bufSize int) ([]byte, error) {
	var out []byte
	buf := make([]byte, bufSize)
	off := start
	for {
		n, err := ra.ReadAt(buf, off)
		out = append(out, buf[:n]...)
		off += int64(n)
		if err == io.EOF {
			return out, nil
		}
		if err != nil {
			return out, err
		}
		if n == 0 {
			return out, io.ErrNoProgress
		}
	}
}

func TestReaderAtSizes(t *testing.T) {
	// part size is 1000 for the small-part modes
	for _, size := range []int{1, 2, 999, 1000, 1001, 1999, 2000, 2001, 4000, 4001, 12345} {
		for _, m := range testModes {
			t.Run(fmt.Sprintf("%s/size=%d", m.name, size), func(t *testing.T) {
				data := randBytes(t, size)
				srv := newFakeS3(t, data)
				ra, err := newTestClient(t, srv, m.dl).ReaderAt(context.Background(), desc(data))
				require.NoError(t, err)
				defer ra.Close()
				for _, buf := range []int{1, 7, 999, 1000, 4096, size, size + 10, 1 << 20} {
					if buf == 1 && size > 2001 {
						continue // too slow, covered by other sizes
					}
					got, err := readAll(ra, 0, buf)
					require.NoError(t, err, "buf=%d", buf)
					require.Equal(t, digest.FromBytes(data), digest.FromBytes(got), "buf=%d", buf)
				}
			})
		}
	}
}

func TestReaderAtEmptyBlob(t *testing.T) {
	for _, m := range testModes {
		t.Run(m.name, func(t *testing.T) {
			srv := newFakeS3(t, nil)
			ra, err := newTestClient(t, srv, m.dl).ReaderAt(context.Background(), ocispecs.Descriptor{Digest: digest.FromBytes(nil), Size: 0})
			require.NoError(t, err)
			defer ra.Close()
			n, err := ra.ReadAt(make([]byte, 10), 0)
			require.Equal(t, 0, n)
			require.ErrorIs(t, err, io.EOF)
		})
	}
}

func TestReaderAtOffsets(t *testing.T) {
	const size = 5500
	data := randBytes(t, size)
	for _, m := range testModes {
		t.Run(m.name, func(t *testing.T) {
			srv := newFakeS3(t, data)
			c := newTestClient(t, srv, m.dl)
			for _, start := range []int64{0, 1, 999, 1000, 1001, 2500, 4999, 5499} {
				ra, err := c.ReaderAt(context.Background(), desc(data))
				require.NoError(t, err)
				got, err := readAll(ra, start, 333)
				require.NoError(t, err, "start=%d", start)
				require.Equal(t, data[start:], got, "start=%d", start)
				require.NoError(t, ra.Close())
			}
			// at and beyond the end: EOF, never an InvalidRange error.
			// v0.31.1's plain stream reader predates the fix for this (080366b31).
			if m.dl.concurrency == 0 {
				return
			}
			for _, off := range []int64{size, size + 1, size + 100000} {
				ra, err := c.ReaderAt(context.Background(), desc(data))
				require.NoError(t, err)
				n, err := ra.ReadAt(make([]byte, 16), off)
				require.Equal(t, 0, n)
				require.ErrorIs(t, err, io.EOF, "off=%d", off)
				require.NoError(t, ra.Close())
			}
		})
	}
}

func TestReaderAtRandomAccess(t *testing.T) {
	data := randBytes(t, 20000)
	for _, m := range testModes {
		t.Run(m.name, func(t *testing.T) {
			srv := newFakeS3(t, data)
			ra, err := newTestClient(t, srv, m.dl).ReaderAt(context.Background(), desc(data))
			require.NoError(t, err)
			defer ra.Close()
			// forward, backward, repeated, short buffers, spanning part boundaries
			for _, c := range []struct{ off, n int64 }{
				{0, 10}, {10, 990}, {1000, 2500}, {500, 1000}, {19990, 10}, {19990, 100},
				{0, 20000}, {7, 3}, {5000, 1}, {4999, 2}, {15000, 5000},
			} {
				buf := make([]byte, c.n)
				n, err := ra.ReadAt(buf, c.off)
				want := data[c.off:min(c.off+c.n, int64(len(data)))]
				if int64(n) < c.n {
					require.ErrorIs(t, err, io.EOF, "off=%d n=%d", c.off, c.n)
				} else if err != nil {
					require.ErrorIs(t, err, io.EOF, "off=%d n=%d", c.off, c.n)
				}
				require.Equal(t, want, buf[:n], "off=%d n=%d", c.off, c.n)
			}
		})
	}
}

func TestReaderAtConcurrentReaders(t *testing.T) {
	data := randBytes(t, 30000)
	for _, m := range testModes {
		t.Run(m.name, func(t *testing.T) {
			srv := newFakeS3(t, data)
			c := newTestClient(t, srv, m.dl)
			var wg sync.WaitGroup
			errs := make(chan error, 8)
			for i := range 8 {
				wg.Go(func() {
					ra, err := c.ReaderAt(context.Background(), desc(data))
					if err != nil {
						errs <- err
						return
					}
					defer ra.Close()
					got, err := readAll(ra, int64(i*1000), 777)
					if err == nil && digest.FromBytes(got) != digest.FromBytes(data[i*1000:]) {
						err = fmt.Errorf("reader %d: content mismatch", i)
					}
					if err != nil {
						errs <- err
					}
				})
			}
			wg.Wait()
			close(errs)
			for err := range errs {
				require.NoError(t, err)
			}
		})
	}
}

func TestReaderAtServerErrors(t *testing.T) {
	data := randBytes(t, 8000)
	for _, m := range testModes {
		t.Run(m.name+"/missing", func(t *testing.T) {
			srv := newFakeS3(t, data)
			srv.missing.Store(true)
			ra, err := newTestClient(t, srv, m.dl).ReaderAt(context.Background(), desc(data))
			require.NoError(t, err)
			defer ra.Close()
			_, err = ra.ReadAt(make([]byte, 100), 0)
			require.Error(t, err)
			require.NotErrorIs(t, err, io.EOF)
		})
		t.Run(m.name+"/error-mid-blob", func(t *testing.T) {
			if m.dl.concurrency == 0 || m.dl.partSize >= int64(len(data)) {
				t.Skip("blob is fetched with a single request")
			}
			srv := newFakeS3(t, data)
			srv.failAt.Store(3)
			ra, err := newTestClient(t, srv, m.dl).ReaderAt(context.Background(), desc(data))
			require.NoError(t, err)
			defer ra.Close()
			_, err = readAll(ra, 0, 512)
			require.Error(t, err, "a failed range must surface as an error, never as a short blob with EOF")
			require.NotErrorIs(t, err, io.EOF)
		})
	}
}

func TestReaderAtContextCancel(t *testing.T) {
	data := randBytes(t, 50000)
	for _, m := range testModes {
		t.Run(m.name, func(t *testing.T) {
			srv := newFakeS3(t, data)
			ctx, cancel := context.WithCancel(context.Background())
			ra, err := newTestClient(t, srv, m.dl).ReaderAt(ctx, desc(data))
			require.NoError(t, err)
			defer ra.Close()
			_, err = ra.ReadAt(make([]byte, 10), 0)
			require.NoError(t, err)
			cancel()
			done := make(chan error, 1)
			go func() { _, err := readAll(ra, 10, 100); done <- err }()
			select {
			case err := <-done:
				if m.dl.concurrency > 0 && m.dl.partSize < int64(len(data)) {
					require.Error(t, err)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("read did not return after context cancel")
			}
		})
	}
}

func TestReaderAtCloseIdempotentAndStopsReads(t *testing.T) {
	data := randBytes(t, 10000)
	for _, m := range testModes {
		t.Run(m.name, func(t *testing.T) {
			srv := newFakeS3(t, data)
			ra, err := newTestClient(t, srv, m.dl).ReaderAt(context.Background(), desc(data))
			require.NoError(t, err)
			_, err = ra.ReadAt(make([]byte, 10), 0)
			require.NoError(t, err)
			require.NoError(t, ra.Close())
			require.NoError(t, ra.Close())
			_, err = ra.ReadAt(make([]byte, 10), 10)
			require.ErrorIs(t, err, io.EOF)
		})
	}
}

func TestReaderAtCloseMidBlobStopsDownloading(t *testing.T) {
	data := randBytes(t, 200000)
	srv := newFakeS3(t, data)
	ra, err := newTestClient(t, srv, downloadConfig{concurrency: 2, partSize: 1000, bufferSize: 2000}).ReaderAt(context.Background(), desc(data))
	require.NoError(t, err)
	_, err = ra.ReadAt(make([]byte, 10), 0)
	require.NoError(t, err)
	require.NoError(t, ra.Close())
	time.Sleep(200 * time.Millisecond)
	before := srv.gets.Load()
	time.Sleep(300 * time.Millisecond)
	require.Equal(t, before, srv.gets.Load(), "downloads must stop after Close")
	require.Less(t, before, int64(200), "buffer limit must bound read-ahead")
}

func TestGetConfigDownload(t *testing.T) {
	base := map[string]string{"bucket": "b", "region": "r"}
	with := func(kv ...string) map[string]string {
		m := map[string]string{}
		for k, v := range base {
			m[k] = v
		}
		for i := 0; i < len(kv); i += 2 {
			m[kv[i]] = kv[i+1]
		}
		return m
	}
	c, err := getConfig(with())
	require.NoError(t, err)
	require.Zero(t, c.DownloadConcurrency)

	c, err = getConfig(with("download_concurrency", "8"))
	require.NoError(t, err)
	require.Equal(t, 8, c.DownloadConcurrency)
	require.Equal(t, int64(8<<20), c.DownloadPartSize)
	require.Equal(t, int64(64<<20), c.DownloadBufferSize)

	c, err = getConfig(with("download_concurrency", "2", "download_part_size", "1000", "download_buffer_size", "5000"))
	require.NoError(t, err)
	require.Equal(t, int64(1000), c.DownloadPartSize)
	require.Equal(t, int64(5000), c.DownloadBufferSize)

	for _, kv := range [][]string{
		{"download_concurrency", "-1"}, {"download_concurrency", "x"},
		{"download_part_size", "0"}, {"download_part_size", "x"},
		{"download_buffer_size", "0"}, {"download_buffer_size", "-5"},
	} {
		_, err = getConfig(with(kv...))
		require.Error(t, err, kv)
	}
}
