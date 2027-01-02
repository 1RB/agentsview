package daemonctl

import (
	"bufio"
	"encoding/json/v2"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/cli/runtimestate"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/server"
)

func startupGet(t *testing.T, url, accept string) (int, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	require.NoError(t, err)
	req.Header.Set("Accept", accept)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, string(body)
}

func TestServeStartupPageNamesTheStep(t *testing.T) {
	t.Parallel()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	url := "http://" + listener.Addr().String()

	began := time.Date(2026, 1, 2, 3, 0, 0, 0, time.UTC)
	progress := runtimestate.NewStartupStateWriter(t.TempDir(), func() time.Time { return began })
	progress.SetPhaseDetail("opening database", "updating database indexes")
	page := ServeStartupPage(t.Context(), listener, progress,
		func() time.Time { return began.Add(72 * time.Second) })
	t.Cleanup(func() { _ = page.Close() })

	status, body := startupGet(t, url+"/api/v1/sync/status", "application/json")
	assert.Equal(t, http.StatusServiceUnavailable, status)
	var got map[string]any
	require.NoError(t, json.Unmarshal([]byte(body), &got))
	assert.Equal(t, map[string]any{
		"code":            "daemon_starting",
		"error":           "AgentsView is starting: Updating database indexes",
		"step":            "Updating database indexes",
		"elapsed_seconds": float64(72),
	}, got)

	status, body = startupGet(t, url+"/sessions/abc", "text/html,application/xhtml+xml")
	assert.Equal(t, http.StatusServiceUnavailable, status)
	assert.Contains(t, body, `<span id="step" role="status">Updating database indexes</span>`)
}

// A browser's spare connection and a request on its way both reach the app.
func TestAppReplacesStartupPageOnOpenConnections(t *testing.T) {
	t.Parallel()
	listener, err := server.ListenAvailablePort(t.Context(), "127.0.0.1", 0)
	require.NoError(t, err)
	address := listener.Addr().String()
	progress := runtimestate.NewStartupStateWriter(t.TempDir(), time.Now)
	page := ServeStartupPage(t.Context(), listener, progress, time.Now)
	t.Cleanup(func() { _ = page.Close() })

	dial := func() net.Conn {
		conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", address)
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		return conn
	}
	request := "GET /api/ping HTTP/1.1\r\nHost: " + address + "\r\n\r\n"
	unused, arriving := dial(), dial()
	_, err = io.WriteString(arriving, request[:20])
	require.NoError(t, err)
	// The server accepts connections in order, so it holds both by now.
	status, _ := startupGet(t, "http://"+address, "application/json")
	require.Equal(t, http.StatusServiceUnavailable, status)

	cfg := config.Config{Host: "127.0.0.1", Port: listener.Addr().(*net.TCPAddr).Port}
	srv := server.New(cfg, nil, nil)
	runtime, err := StartServerWithOptionalCaddy(t.Context(), cfg, srv, ServeRuntimeOptions{Mode: "test", Started: page})
	require.NoError(t, err)

	_, err = io.WriteString(arriving, request[20:])
	require.NoError(t, err)
	_, err = io.WriteString(unused, request)
	require.NoError(t, err)
	for _, conn := range []net.Conn{arriving, unused} {
		resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
		require.NoError(t, err)
		assert.Equal(t, http.StatusOK, resp.StatusCode)
		require.NoError(t, resp.Body.Close())
	}

	require.NoError(t, srv.Shutdown(t.Context()))
	require.ErrorIs(t, <-runtime.ServeErrCh, http.ErrServerClosed)
}
