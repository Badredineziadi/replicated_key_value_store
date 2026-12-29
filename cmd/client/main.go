package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"replicated-kv/internal/client"
	"replicated-kv/internal/protocol"
)

var errUsage = errors.New("usage")

func main() {
	err := run(os.Args[1:], os.Stdout, os.Stderr)
	if err == nil {
		return
	}
	fmt.Fprintln(os.Stderr, "client:", err)
	if errors.Is(err, errUsage) {
		os.Exit(2)
	}
	os.Exit(1)
}

func run(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("client", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {  //custom usage instructions
		fmt.Fprintln(stderr, "usage: client [-addr host:port] [-timeout duration] get KEY | set KEY VALUE | delete KEY")
		fs.PrintDefaults()
	}
	addr := fs.String("addr", "127.0.0.1:7000", "server address")
	timeout := fs.Duration("timeout", 5*time.Second, "connect, read and write timeout")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return fmt.Errorf("%w: %v", errUsage, err)
	}

	req, err := buildRequest(fs.Args())
	if err != nil {
		fs.Usage()
		return err
	}
//connect to the server
	c, err := client.Dial(*addr, *timeout)
	if err != nil {
		return err
	}
	defer c.Close()
//execute the request
	resp, err := c.Do(req)
	if err != nil {
		return err
	}
	if resp.Status != protocol.StatusOK {
		return fmt.Errorf("server replied %s: %s", resp.Status, resp.Value)
	}
	if resp.Value==""{
	 fmt.Fprintln(stdout, "OK")
	}else{
	 fmt.Fprintln(stdout,resp.Value)
	}
	return nil
}


func buildRequest(args []string) (protocol.Request, error) {
	if len(args) == 0 {
		return protocol.Request{}, fmt.Errorf("%w: missing command", errUsage)
	}
	cmd, rest := strings.ToLower(args[0]), args[1:]
	switch cmd {
	case "get":
		if len(rest) != 1 {
			return protocol.Request{}, fmt.Errorf("%w: get takes KEY", errUsage)
		}
		return protocol.Request{Op: protocol.OpGet, Key: rest[0]}, nil
	case "set":
		if len(rest) != 2 {
			return protocol.Request{}, fmt.Errorf("%w: set takes KEY VALUE", errUsage)
		}
		return protocol.Request{Op: protocol.OpSet, Key: rest[0], Value: rest[1]}, nil
	case "delete":
		if len(rest) != 1 {
			return protocol.Request{}, fmt.Errorf("%w: delete takes KEY", errUsage)
		}
		return protocol.Request{Op: protocol.OpDelete, Key: rest[0]}, nil
	default:
		return protocol.Request{}, fmt.Errorf("%w: unknown command %q", errUsage, cmd)
	}
}