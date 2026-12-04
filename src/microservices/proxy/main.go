package main

import (
	"log"
	"math/rand/v2"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strconv"
	"strings"
)

type route struct {
	name    string
	prefix  string
	percent int
	proxy   *httputil.ReverseProxy
}

var gradual bool

func main() {
	port := getenv("PORT", "8000")
	monolithURL := getenv("MONOLITH_URL", "http://localhost:8080")
	moviesURL := getenv("MOVIES_SERVICE_URL", "http://localhost:8081")
	eventsURL := getenv("EVENTS_SERVICE_URL", "http://localhost:8082")

	gradual = getenv("GRADUAL_MIGRATION", "true") == "true"
	percent := getPercent("MOVIES_MIGRATION_PERCENT", 50)

	// При выключенном фиче-флаге весь трафик уже переключён на микросервис.
	if !gradual {
		percent = 100
	}

	routes := []route{
		{name: "movies-service", prefix: "/api/movies", percent: percent, proxy: newProxy(moviesURL)},
		{name: "events-service", prefix: "/api/events", percent: 100, proxy: newProxy(eventsURL)},
		{name: "monolith", prefix: "/", percent: 100, proxy: newProxy(monolithURL)},
	}

	http.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		w.Write([]byte("Strangler Fig Proxy is healthy"))
	})

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		for _, rt := range routes {
			if strings.HasPrefix(r.URL.Path, rt.prefix) && migrate(rt) {
				log.Printf("route %s %s -> %s", r.Method, r.URL.Path, rt.name)
				rt.proxy.ServeHTTP(w, r)
				return
			}
		}
	})

	log.Printf("Starting Strangler Fig proxy on port %s (gradual=%t, movies=%d%%)", port, gradual, percent)
	log.Fatal(http.ListenAndServe(":"+port, nil))
}

// migrate решает, направлять ли запрос в целевой сервис, по фиче-флагу и проценту.
func migrate(rt route) bool {
	if rt.percent >= 100 {
		return true
	}
	if rt.percent <= 0 {
		return false
	}
	return rand.IntN(100) < rt.percent
}

func newProxy(target string) *httputil.ReverseProxy {
	u, err := url.Parse(target)
	if err != nil {
		log.Fatalf("invalid target URL %q: %v", target, err)
	}
	return httputil.NewSingleHostReverseProxy(u)
}

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func getPercent(key string, fallback int) int {
	v, err := strconv.Atoi(os.Getenv(key))
	if err != nil {
		return fallback
	}
	if v < 0 {
		return 0
	}
	if v > 100 {
		return 100
	}
	return v
}
