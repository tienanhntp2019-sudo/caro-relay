package main

import (
	"crypto/tls"
	"flag"
	"log"
	"net"
	"net/http"
	"net/netip"
	"time"
)

func main() {
	listen := flag.String("listen", "127.0.0.1:8080", "TCP address to listen on")
	certFile := flag.String("cert", "", "PEM certificate, including its chain, for WSS")
	keyFile := flag.String("key", "", "PEM private key for WSS")
	flag.Parse()
	if flag.NArg() != 0 || (*certFile == "") != (*keyFile == "") {
		flag.Usage()
		log.Fatal("Use -cert and -key together.")
	}

	var tlsConfig *tls.Config
	if *certFile != "" {
		cert, err := tls.LoadX509KeyPair(*certFile, *keyFile)
		if err != nil {
			log.Fatal(err)
		}
		tlsConfig = &tls.Config{
			Certificates: []tls.Certificate{cert},
			MinVersion:   tls.VersionTLS12,
			NextProtos:   []string{"http/1.1"},
		}
	}

	network := "tcp"
	if host, _, err := net.SplitHostPort(*listen); err == nil {
		ip, _ := netip.ParseAddr(host)
		switch {
		case ip.Is4():
			network = "tcp4"
		case ip.Is6():
			network = "tcp6"
		}
	}
	listener, err := net.Listen(network, *listen)
	if err != nil {
		log.Fatal(err)
	}
	scheme := "ws"
	if tlsConfig != nil {
		listener = tls.NewListener(listener, tlsConfig)
		scheme = "wss"
	}
	relay := &relayServer{
		rooms:       make(map[string]*room),
		connections: make(chan struct{}, 128),
	}
	httpServer := &http.Server{
		Handler:           relay,
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      5 * time.Second,
		IdleTimeout:       5 * time.Second,
		MaxHeaderBytes:    8192,
	}
	log.Printf("CaroServer Relay v1 listening on %s://%s/relay", scheme, listener.Addr())
	log.Print("Press Ctrl+C to stop.")
	log.Fatal(httpServer.Serve(listener))
}
