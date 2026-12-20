// Command ratewall runs the rate-limiting reverse proxy.
//
//	ratewall -config ratewall.json
package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/b17w1z4rd/ratewall/proxy"
)

func main() {
	path := flag.String("config", "ratewall.json", "path to JSON config")
	flag.Parse()
	cfg, err := proxy.LoadConfig(*path)
	if err != nil {
		log.Fatal(err)
	}
	p, err := proxy.New(cfg)
	if err != nil {
		log.Fatal(err)
	}
	p.Start()
	srv := &http.Server{Addr: cfg.Listen, Handler: p, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		ch := make(chan os.Signal, 1)
		signal.Notify(ch, syscall.SIGINT, syscall.SIGTERM)
		<-ch
		log.Print("ratewall: draining connections")
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		srv.Shutdown(ctx)
		p.Close()
	}()
	log.Printf("ratewall listening on %s → %v (%s)", cfg.Listen, cfg.Backends, cfg.Strategy)
	if err := srv.ListenAndServe(); err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
