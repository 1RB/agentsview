package daemonctl

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json/v2"
	"html/template"
	"log"
	"net"
	"net/http"
	"strings"
	"time"

	"go.kenn.io/agentsview/internal/cli/runtimestate"
	"go.kenn.io/agentsview/internal/server"
)

// StartupCode marks every API response sent while the daemon is starting.
// The web app reads it to name the wait instead of reporting a failure.
const StartupCode = "daemon_starting"

//go:embed startup_page.html
var startupPageHTML string

var startupPageTemplate = template.Must(template.New("startup").Parse(startupPageHTML))

type startupResponse struct {
	Code           string `json:"code"`
	Error          string `json:"error"`
	Step           string `json:"step"`
	ElapsedSeconds int    `json:"elapsed_seconds"`
}

// ServeStartupPage answers on the serve port while the daemon opens its
// archive, which can take minutes after an update. Browsers get a page naming
// the current step, and API clients get the same as a 503. It carries no
// archive data, so it needs no sign-in.
//
// Pass the result in ServeRuntimeOptions.Started to put the web app in its
// place.
func ServeStartupPage(
	ctx context.Context, listener net.Listener, progress *runtimestate.StartupStateWriter, now func() time.Time,
) *server.StartupServer {
	return server.StartServing(ctx, listener, startupHandler(progress, now))
}

func startupHandler(progress *runtimestate.StartupStateWriter, now func() time.Time) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		step, since := progress.Step()
		body := startupResponse{
			Code: StartupCode, Error: "AgentsView is starting: " + step, Step: step,
			ElapsedSeconds: int(max(now().Sub(since), 0).Seconds()),
		}
		var out bytes.Buffer
		header := w.Header()
		header.Set("Cache-Control", "no-store")
		if strings.Contains(r.Header.Get("Accept"), "text/html") {
			header.Set("Content-Type", "text/html; charset=utf-8")
			header.Set("X-Frame-Options", "DENY")
			header.Set("Content-Security-Policy",
				"default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'self'; frame-ancestors 'none'")
			if err := startupPageTemplate.Execute(&out, body); err != nil {
				log.Printf("startup page: %v", err)
			}
		} else {
			header.Set("Content-Type", "application/json")
			if err := json.MarshalWrite(&out, body); err != nil {
				log.Printf("startup page: %v", err)
			}
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write(out.Bytes())
	})
}
