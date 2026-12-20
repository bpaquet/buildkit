package s3

import (
	"context"
	"crypto/rand"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	digest "github.com/opencontainers/go-digest"
	ocispecs "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/require"
)

func newFakeS3(t *testing.T, data []byte) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.Header().Set("ETag", `"fake"`)
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		start, end := 0, len(data)-1
		if rng := r.Header.Get("Range"); rng != "" {
			spec := strings.TrimPrefix(rng, "bytes=")
			parts := strings.SplitN(spec, "-", 2)
			start, _ = strconv.Atoi(parts[0])
			if parts[1] != "" {
				end, _ = strconv.Atoi(parts[1])
			}
			if end >= len(data) {
				end = len(data) - 1
			}
			w.Header().Set("Content-Range", "bytes "+strconv.Itoa(start)+"-"+strconv.Itoa(end)+"/"+strconv.Itoa(len(data)))
			w.Header().Set("Content-Length", strconv.Itoa(end-start+1))
			w.WriteHeader(http.StatusPartialContent)
			w.Write(data[start : end+1])
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.WriteHeader(http.StatusOK)
		w.Write(data)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestReaderAtModes(t *testing.T) {
	data := make([]byte, 12*1024*1024+123)
	_, err := rand.Read(data)
	require.NoError(t, err)
	dgst := digest.FromBytes(data)
	srv := newFakeS3(t, data)

	for _, tc := range []struct {
		name   string
		config downloadConfig
	}{
		{name: "stream"},
		{name: "downloader", config: downloadConfig{concurrency: 4, partSize: 1024 * 1024, bufferSize: 4 * 1024 * 1024}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, err := newS3Client(context.Background(), Config{
				Bucket:              "testbucket",
				Region:              "us-east-1",
				EndpointURL:         srv.URL,
				UsePathStyle:        true,
				AccessKeyID:         "test",
				SecretAccessKey:     "test",
				DownloadConcurrency: tc.config.concurrency,
				DownloadPartSize:    tc.config.partSize,
				DownloadBufferSize:  tc.config.bufferSize,
			})
			require.NoError(t, err)
			ra, err := client.ReaderAt(context.Background(), ocispecs.Descriptor{Digest: dgst, Size: int64(len(data))})
			require.NoError(t, err)
			got, err := io.ReadAll(io.NewSectionReader(ra, 0, int64(len(data))))
			require.NoError(t, err)
			require.NoError(t, ra.Close())
			require.Equal(t, dgst, digest.FromBytes(got))
		})
	}
}
