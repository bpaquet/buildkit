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
	{name: "downloader-onepart", dl: downloadConfig{concurrency: 3, partSize: 1 << 20, bufferSize: 3 << 20}},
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

// Sizes and offsets are chosen around the 1000 byte part size: empty blob,
// single byte, part-1/part/part+1, multiple parts with and without a short
// tail, and offsets at, just before and beyond the end.
func TestReaderAt(t *testing.T) {
	for _, m := range testModes {
		t.Run(m.name, func(t *testing.T) {
			for _, size := range []int{0, 1, 999, 1000, 1001, 2000, 4001} {
				data := randBytes(t, size)
				srv := newFakeS3(t, data)
				c := newTestClient(t, srv, m.dl)
				offsets := []int64{0, 1, 999, 1000, 1001, int64(size) - 1, int64(size), int64(size) + 1, int64(size) + 100000}
				for _, off := range offsets {
					if off < 0 || (off >= int64(size) && off > 0 && m.dl.concurrency == 0) {
						// the plain stream reader of v0.31.1 returns InvalidRange here;
						// fixed upstream in 080366b31, unrelated to the downloader.
						continue
					}
					for _, buf := range []int{7, 1000, size + 10} {
						ra, err := c.ReaderAt(context.Background(), desc(data))
						require.NoError(t, err)
						got, err := readAll(ra, off, buf)
						require.NoError(t, err, "size=%d off=%d buf=%d", size, off, buf)
						var want []byte
						if off < int64(size) {
							want = data[off:]
						}
						require.Equal(t, len(want), len(got), "size=%d off=%d buf=%d", size, off, buf)
						require.Equal(t, digest.FromBytes(want), digest.FromBytes(got), "size=%d off=%d buf=%d", size, off, buf)
						require.NoError(t, ra.Close())
						require.NoError(t, ra.Close(), "Close must be idempotent")
						_, err = ra.ReadAt(make([]byte, 1), 0)
						require.ErrorIs(t, err, io.EOF, "ReadAt after Close")
					}
				}
			}

			// random access on one reader: backward, repeated, spanning parts, short tail
			data := randBytes(t, 20000)
			srv := newFakeS3(t, data)
			ra, err := newTestClient(t, srv, m.dl).ReaderAt(context.Background(), desc(data))
			require.NoError(t, err)
			defer ra.Close()
			for _, c := range []struct{ off, n int64 }{
				{0, 10}, {10, 990}, {1000, 2500}, {500, 1000}, {19990, 10}, {19990, 100}, {0, 20000}, {7, 3}, {4999, 2}, {15000, 5000},
			} {
				buf := make([]byte, c.n)
				n, err := ra.ReadAt(buf, c.off)
				if err != nil {
					require.ErrorIs(t, err, io.EOF)
				}
				require.Equal(t, data[c.off:min(c.off+c.n, int64(len(data)))], buf[:n], "off=%d n=%d", c.off, c.n)
			}
		})
	}
}

func TestReaderAtFailures(t *testing.T) {
	data := randBytes(t, 50000)
	for _, m := range testModes {
		t.Run(m.name, func(t *testing.T) {
			multipart := m.dl.concurrency > 0 && m.dl.partSize < int64(len(data))

			// object missing: an error, never EOF
			srv := newFakeS3(t, data)
			srv.missing.Store(true)
			ra, err := newTestClient(t, srv, m.dl).ReaderAt(context.Background(), desc(data))
			require.NoError(t, err)
			_, err = ra.ReadAt(make([]byte, 100), 0)
			require.Error(t, err)
			require.NotErrorIs(t, err, io.EOF)
			ra.Close()

			// one range fails mid-blob: must not look like a short blob
			if multipart {
				srv = newFakeS3(t, data)
				srv.failAt.Store(3)
				ra, err = newTestClient(t, srv, m.dl).ReaderAt(context.Background(), desc(data))
				require.NoError(t, err)
				_, err = readAll(ra, 0, 512)
				require.Error(t, err)
				require.NotErrorIs(t, err, io.EOF)
				ra.Close()
			}

			// context canceled mid-blob: read returns promptly
			srv = newFakeS3(t, data)
			ctx, cancel := context.WithCancel(context.Background())
			ra, err = newTestClient(t, srv, m.dl).ReaderAt(ctx, desc(data))
			require.NoError(t, err)
			_, err = ra.ReadAt(make([]byte, 10), 0)
			require.NoError(t, err)
			cancel()
			done := make(chan error, 1)
			go func() { _, err := readAll(ra, 10, 100); done <- err }()
			select {
			case err := <-done:
				if multipart {
					require.Error(t, err)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("read did not return after context cancel")
			}
			ra.Close()

			// Close mid-blob stops the read-ahead, which stays bounded by the buffer size
			if multipart {
				srv = newFakeS3(t, data)
				ra, err = newTestClient(t, srv, m.dl).ReaderAt(context.Background(), desc(data))
				require.NoError(t, err)
				_, err = ra.ReadAt(make([]byte, 10), 0)
				require.NoError(t, err)
				require.NoError(t, ra.Close())
				time.Sleep(200 * time.Millisecond)
				before := srv.gets.Load()
				time.Sleep(300 * time.Millisecond)
				require.Equal(t, before, srv.gets.Load(), "downloads must stop after Close")
				require.Less(t, before, int64(50), "read-ahead must be bounded")
			}

			// many readers of the same blob at different offsets
			srv = newFakeS3(t, data)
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
