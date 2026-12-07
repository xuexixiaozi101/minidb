package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"mini-db/client"
)

func usage() {
	fmt.Fprintf(os.Stderr, `minidbctl - gRPC CLI client for mini-db (modeled after etcdctl)

Usage:
  minidbctl [--endpoints 127.0.0.1:2379] <command> [args]

Commands:
  put [--lease ID] <key> <value>                       Store a key-value pair
  get [--prefix] [--rev N] [--serializable] <key>      Get a key or keys matching prefix
  del [--prefix] <key>                                 Delete a key or keys matching prefix
  compact <revision>                                   Compact MVCC history up to revision
  watch [--prefix] [--rev N] [--prev-kv] <key>         Watch live/historical events on a key or prefix
  lease grant <ttl-seconds>                            Grant a new lease
  lease revoke <id>                                    Revoke a lease and delete attached keys
  lease ttl [--keys] <id>                              Query remaining lease TTL and attached keys
  lease keep-alive <id>                                Continuously renew a lease until Ctrl+C
  health                                               Check server health via gRPC Health service
`)
}

func main() {
	endpoints := flag.String("endpoints", "127.0.0.1:2379", "gRPC server address")
	flag.Usage = usage
	flag.Parse()

	args := flag.Args()
	if len(args) == 0 {
		usage()
		os.Exit(1)
	}

	cli, err := client.New(*endpoints)
	if err != nil {
		fmt.Fprintf(os.Stderr, "connect error: %v\n", err)
		os.Exit(1)
	}
	defer cli.Close()

	if args[0] == "watch" {
		runWatch(cli, args[1:])
		return
	}
	if args[0] == "lease" {
		runLease(cli, args[1:])
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	switch args[0] {
	case "put":
		fs := flag.NewFlagSet("put", flag.ExitOnError)
		leaseID := fs.Int64("lease", 0, "lease ID to attach to the key")
		_ = fs.Parse(args[1:])
		if fs.NArg() != 2 {
			fmt.Fprintln(os.Stderr, "usage: minidbctl put [--lease ID] <key> <value>")
			os.Exit(1)
		}
		var opts []client.OpOption
		if *leaseID != 0 {
			opts = append(opts, client.WithLease(*leaseID))
		}
		if _, err := cli.Put(ctx, fs.Arg(0), fs.Arg(1), opts...); err != nil {
			fmt.Fprintf(os.Stderr, "put error: %v\n", err)
			os.Exit(1)
		}
		fmt.Println("OK")

	case "get":
		fs := flag.NewFlagSet("get", flag.ExitOnError)
		prefix := fs.Bool("prefix", false, "get keys matching prefix")
		rev := fs.Int64("rev", 0, "point-in-time MVCC revision")
		serializable := fs.Bool("serializable", false, "use local serializable read instead of linearizable ReadIndex")
		_ = fs.Parse(args[1:])
		if fs.NArg() > 1 || (!*prefix && fs.NArg() == 0) {
			fmt.Fprintln(os.Stderr, "usage: minidbctl get [--prefix] [--rev N] [--serializable] <key>")
			os.Exit(1)
		}
		key := ""
		if fs.NArg() == 1 {
			key = fs.Arg(0)
		}
		var opts []client.OpOption
		if *prefix {
			opts = append(opts, client.WithPrefix())
		}
		if *rev > 0 {
			opts = append(opts, client.WithRev(*rev))
		}
		if *serializable {
			opts = append(opts, client.WithSerializable())
		}
		resp, err := cli.Get(ctx, key, opts...)
		if err != nil {
			fmt.Fprintf(os.Stderr, "get error: %v\n", err)
			os.Exit(1)
		}
		for _, kv := range resp.Kvs {
			fmt.Printf("%s\n%s\n", string(kv.Key), string(kv.Value))
		}

	case "del":
		fs := flag.NewFlagSet("del", flag.ExitOnError)
		prefix := fs.Bool("prefix", false, "delete keys matching prefix")
		_ = fs.Parse(args[1:])
		if fs.NArg() != 1 {
			fmt.Fprintln(os.Stderr, "usage: minidbctl del [--prefix] <key>")
			os.Exit(1)
		}
		var opts []client.OpOption
		if *prefix {
			opts = append(opts, client.WithPrefix())
		}
		resp, err := cli.Delete(ctx, fs.Arg(0), opts...)
		if err != nil {
			fmt.Fprintf(os.Stderr, "del error: %v\n", err)
			os.Exit(1)
		}
		fmt.Println(resp.Deleted)

	case "compact":
		if len(args) != 2 {
			fmt.Fprintln(os.Stderr, "usage: minidbctl compact <revision>")
			os.Exit(1)
		}
		rev, err := strconv.ParseInt(args[1], 10, 64)
		if err != nil {
			fmt.Fprintf(os.Stderr, "invalid revision %q: %v\n", args[1], err)
			os.Exit(1)
		}
		if _, err := cli.Compact(ctx, rev); err != nil {
			fmt.Fprintf(os.Stderr, "compact error: %v\n", err)
			os.Exit(1)
		}
		fmt.Printf("compacted revision %d\n", rev)

	case "health":
		st, err := cli.Health(ctx)
		if err != nil {
			fmt.Fprintf(os.Stderr, "health error: %v\n", err)
			os.Exit(1)
		}
		fmt.Println(st.String())

	default:
		fmt.Fprintf(os.Stderr, "unknown command: %s\n", args[0])
		usage()
		os.Exit(1)
	}
}

func runWatch(cli *client.Client, args []string) {
	fs := flag.NewFlagSet("watch", flag.ExitOnError)
	prefix := fs.Bool("prefix", false, "watch keys matching prefix")
	rev := fs.Int64("rev", 0, "start revision (inclusive)")
	prevKV := fs.Bool("prev-kv", false, "include previous key-value in events")
	_ = fs.Parse(args)

	if fs.NArg() > 1 || (!*prefix && fs.NArg() == 0) {
		fmt.Fprintln(os.Stderr, "usage: minidbctl watch [--prefix] [--rev N] [--prev-kv] <key>")
		os.Exit(1)
	}

	key := ""
	if fs.NArg() == 1 {
		key = fs.Arg(0)
	}

	var opts []client.OpOption
	if *prefix {
		opts = append(opts, client.WithPrefix())
	}
	if *rev > 0 {
		opts = append(opts, client.WithRev(*rev))
	}
	if *prevKV {
		opts = append(opts, client.WithPrevKV())
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	ch := cli.Watch(ctx, key, opts...)
	for resp := range ch {
		if resp.Canceled {
			fmt.Fprintf(os.Stderr, "watch canceled: %s (compact_revision=%d)\n", resp.CancelReason, resp.CompactRevision)
			os.Exit(1)
		}
		for _, ev := range resp.Events {
			fmt.Printf("%s (rev=%d)\n%s\n%s\n", ev.Type.String(), ev.Kv.ModRevision, string(ev.Kv.Key), string(ev.Kv.Value))
		}
	}
}

func runLease(cli *client.Client, args []string) {
	if len(args) == 0 {
		fmt.Fprintln(os.Stderr, "usage: minidbctl lease <grant|revoke|ttl|keep-alive> ...")
		os.Exit(1)
	}

	switch args[0] {
	case "grant":
		if len(args) != 2 {
			fmt.Fprintln(os.Stderr, "usage: minidbctl lease grant <ttl-seconds>")
			os.Exit(1)
		}
		ttl, err := strconv.ParseInt(args[1], 10, 64)
		if err != nil {
			fmt.Fprintf(os.Stderr, "invalid ttl %q: %v\n", args[1], err)
			os.Exit(1)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		resp, err := cli.Grant(ctx, ttl)
		if err != nil {
			fmt.Fprintf(os.Stderr, "lease grant error: %v\n", err)
			os.Exit(1)
		}
		fmt.Printf("lease %d granted with TTL(%ds)\n", resp.ID, resp.TTL)

	case "revoke":
		if len(args) != 2 {
			fmt.Fprintln(os.Stderr, "usage: minidbctl lease revoke <id>")
			os.Exit(1)
		}
		id, err := strconv.ParseInt(args[1], 10, 64)
		if err != nil {
			fmt.Fprintf(os.Stderr, "invalid lease id %q: %v\n", args[1], err)
			os.Exit(1)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := cli.Revoke(ctx, id); err != nil {
			fmt.Fprintf(os.Stderr, "lease revoke error: %v\n", err)
			os.Exit(1)
		}
		fmt.Printf("lease %d revoked\n", id)

	case "ttl":
		fs := flag.NewFlagSet("lease ttl", flag.ExitOnError)
		keys := fs.Bool("keys", false, "include attached keys")
		_ = fs.Parse(args[1:])
		if fs.NArg() != 1 {
			fmt.Fprintln(os.Stderr, "usage: minidbctl lease ttl [--keys] <id>")
			os.Exit(1)
		}
		id, err := strconv.ParseInt(fs.Arg(0), 10, 64)
		if err != nil {
			fmt.Fprintf(os.Stderr, "invalid lease id %q: %v\n", fs.Arg(0), err)
			os.Exit(1)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		resp, err := cli.TimeToLive(ctx, id, *keys)
		if err != nil {
			fmt.Fprintf(os.Stderr, "lease ttl error: %v\n", err)
			os.Exit(1)
		}
		if resp.TTL == -1 {
			fmt.Printf("lease %d already expired\n", id)
			return
		}
		fmt.Printf("lease %d granted with TTL(%ds), remaining(%ds)\n", resp.ID, resp.GrantedTTL, resp.TTL)
		for _, k := range resp.Keys {
			fmt.Printf("  attached key: %s\n", string(k))
		}

	case "keep-alive":
		if len(args) != 2 {
			fmt.Fprintln(os.Stderr, "usage: minidbctl lease keep-alive <id>")
			os.Exit(1)
		}
		id, err := strconv.ParseInt(args[1], 10, 64)
		if err != nil {
			fmt.Fprintf(os.Stderr, "invalid lease id %q: %v\n", args[1], err)
			os.Exit(1)
		}
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer stop()
		ch, err := cli.KeepAlive(ctx, id)
		if err != nil {
			fmt.Fprintf(os.Stderr, "lease keep-alive error: %v\n", err)
			os.Exit(1)
		}
		for resp := range ch {
			if resp.TTL <= 0 {
				fmt.Printf("lease %d expired or revoked\n", resp.ID)
				return
			}
			fmt.Printf("lease %d keepalived with TTL(%ds)\n", resp.ID, resp.TTL)
		}

	default:
		fmt.Fprintf(os.Stderr, "unknown lease command: %s\n", args[0])
		os.Exit(1)
	}
}
