package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"replicated-kv/internal/server"
	"replicated-kv/internal/transport"
	"replicated-kv/internal/storage"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "server:", err)
		os.Exit(1)
	}
}

// run holds all the logic so cleanup finishes before main exits.
func run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("server", flag.ContinueOnError)
	fs.SetOutput(stderr)
	addr := fs.String("addr", "127.0.0.1:7000", "listen address (host:0 picks a free port)")//returns a pointer to a string: *addr
	timeout := fs.Duration("timeout", 30*time.Second, "per-connection read and write timeout")//returns a pointer a time.Duration: *timeout
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() > 0 {   //rejects unexpected positional arguments
		return fmt.Errorf("unexpected arguments: %v", fs.Args())
	}

	dispatch,err:= server.NewDispatch(storage.New())
	if err != nil {
		return err
	}
	h,err:=server.NewHandler(*timeout,dispatch)
	if err!= nil{
	 return err
	}
	ln, err := transport.NewListener(*addr, h.Handle)
	if err != nil {
		return err
	}
	// stdout, so scripts using port 0 can read the real address
	fmt.Fprintf(stdout, "listening on %s\n", ln.Addr())

	serveErr := make(chan error, 1)
	go func() { serveErr <- ln.Serve() }()

	select {
	case <-ctx.Done():   //ctrl+c case
		fmt.Fprintln(stderr, "shutting down")
		closeErr := ln.Close()
		return errors.Join(closeErr, <-serveErr)
	case err := <-serveErr:    //server error case
		return errors.Join(err, ln.Close())
	}
}