package process

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestDockerPreflightFailureIsKnownNotSent(t *testing.T) {
	stopRequests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/_ping"):
			w.Header().Set("API-Version", "1.56")
			fmt.Fprint(w, "OK")
		case strings.HasSuffix(r.URL.Path, "/containers/json"):
			fmt.Fprint(w, `[{"Id":"target","Names":["/server"]}]`)
		case strings.HasSuffix(r.URL.Path, "/containers/target/json"):
			w.WriteHeader(http.StatusServiceUnavailable)
			fmt.Fprint(w, `{"message":"inspect unavailable"}`)
		case strings.HasSuffix(r.URL.Path, "/containers/target/stop"):
			stopRequests++
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer server.Close()
	t.Setenv("DOCKER_HOST", server.URL)
	t.Setenv("DOCKER_API_VERSION", "1.56")
	proc, err := NewDocker("server")
	if err != nil {
		t.Fatal(err)
	}
	err = proc.Stop()
	var known interface{ StopWasNotSent() bool }
	if !errors.As(err, &known) || !known.StopWasNotSent() {
		t.Fatalf("preflight failure did not distinguish an unsent stop: %v", err)
	}
	if stopRequests != 0 {
		t.Fatalf("unexpected %d stop requests after failed preflight", stopRequests)
	}
}

func TestDockerStopWaitsBeyondTenSecondsForConfiguredSaveGrace(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/_ping"):
			w.Header().Set("API-Version", "1.56")
			fmt.Fprint(w, "OK")
		case strings.HasSuffix(r.URL.Path, "/containers/json"):
			fmt.Fprint(w, `[{"Id":"target","Names":["/server"]}]`)
		case strings.HasSuffix(r.URL.Path, "/containers/target/json"):
			fmt.Fprint(w, `{"Id":"target","Config":{"StopTimeout":150},"State":{"Running":true}}`)
		case strings.HasSuffix(r.URL.Path, "/containers/target/stop"):
			time.Sleep(11 * time.Second)
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	t.Setenv("DOCKER_HOST", server.URL)
	t.Setenv("DOCKER_API_VERSION", "1.56")
	proc, err := NewDocker("server")
	if err != nil {
		t.Fatal(err)
	}
	if err = proc.Stop(); err != nil {
		t.Fatalf("configured save grace was cut short: %v", err)
	}
}
