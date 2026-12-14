// Command croc-p2p is the CLI entrypoint for the peer-to-peer file sharing
// tool built on the croc relay control plane and a direct N-N data plane.
package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"

	"github.com/huykhanh1602/croc-p2p/internal/logging"
	"github.com/huykhanh1602/croc-p2p/internal/p2p"
	"github.com/huykhanh1602/croc-p2p/pkg/protocol"
)

const usageText = `croc-p2p - P2P N-N file sharing over the croc relay

Usage:
  croc-p2p create --room <id> --secret <secret> [--relay <addr>]
  croc-p2p join   --room <id> --secret <secret> [--relay <addr>]
  croc-p2p version

Commands:
  create   Create a room, become its first coordinator and open a session.
  join     Join an existing room via PAKE and open a session.
  version  Print the protocol version.

Inside a create/join session:
  peers              List room members and the current coordinator.
  files              List files announced in the room.
  share <path>       Chunk (512 KiB) and announce a local file.
  get <name> [out]   Download an announced file (multi-source swarm).
  exit               Leave the room and quit.
`

func main() {
	if err := logging.Init("log.txt"); err != nil {
		fmt.Fprintf(os.Stderr, "croc-p2p: open log.txt: %v\n", err)
	}
	logging.Infof("cli: croc-p2p %s starting args=%v", protocol.ProtocolVersion, os.Args)
	code := run(os.Args[1:])
	logging.Infof("cli: exiting code=%d", code)
	_ = logging.Close()
	os.Exit(code)
}

func run(args []string) int {
	if len(args) < 1 {
		fmt.Fprint(os.Stderr, usageText)
		return 1
	}

	var err error
	switch args[0] {
	case "create":
		err = runCreate(args[1:])
	case "join":
		err = runJoin(args[1:])
	case "version":
		fmt.Printf("croc-p2p %s\n", protocol.ProtocolVersion)
	case "help", "-h", "--help":
		fmt.Print(usageText)
	case "share", "get":
		err = fmt.Errorf("%s is only available inside a create/join session", args[0])
	default:
		err = fmt.Errorf("unknown command %q", args[0])
	}

	if err != nil {
		logging.Errorf("cli: %v", err)
		fmt.Fprintf(os.Stderr, "croc-p2p: %v\n", err)
		return 1
	}
	return 0
}

func runCreate(args []string) error {
	flags := flag.NewFlagSet("create", flag.ContinueOnError)
	roomID := flags.String("room", "", "room identifier")
	secret := flags.String("secret", "", "shared room secret used for PAKE")
	relay := flags.String("relay", protocol.DefaultRelay, "croc relay address")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *roomID == "" {
		return fmt.Errorf("create: --room is required")
	}
	if *secret == "" {
		return fmt.Errorf("create: --secret is required")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	node := p2p.NewNode(p2p.Config{RelayAddr: *relay})
	defer func() { _ = node.Close() }()

	peer, err := node.Create(ctx, *roomID, *secret)
	if err != nil {
		return err
	}
	defer func() { _ = node.Leave(context.Background()) }()

	fmt.Printf("room %q created\n", *roomID)
	fmt.Printf("coordinator: %s (%s)\n", peer.Name, peer.ID)
	fmt.Printf("room key fingerprint: %s\n", node.SecurityFingerprint())
	return runSession(ctx, node, os.Stdin, os.Stdout)
}

func runJoin(args []string) error {
	flags := flag.NewFlagSet("join", flag.ContinueOnError)
	roomID := flags.String("room", "", "room identifier")
	secret := flags.String("secret", "", "shared room secret used for PAKE")
	relay := flags.String("relay", protocol.DefaultRelay, "croc relay address")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *roomID == "" {
		return fmt.Errorf("join: --room is required")
	}
	if *secret == "" {
		return fmt.Errorf("join: --secret is required")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	node := p2p.NewNode(p2p.Config{RelayAddr: *relay})
	defer func() { _ = node.Close() }()

	peer, peers, err := node.Join(ctx, *roomID, *secret)
	if err != nil {
		return err
	}
	defer func() { _ = node.Leave(context.Background()) }()

	fmt.Printf("joined room %q as %s (%s)\n", *roomID, peer.Name, peer.ID)
	fmt.Printf("room key fingerprint: %s\n", node.SecurityFingerprint())
	fmt.Printf("peers (%d):\n", len(peers))
	for _, member := range peers {
		role := "member"
		if member.Coordinator {
			role = "coordinator"
		}
		fmt.Printf("  - %s (%s) [%s]\n", member.Name, member.ID, role)
	}
	return runSession(ctx, node, os.Stdin, os.Stdout)
}

// runSession drives the interactive REPL shared by create and join.
func runSession(ctx context.Context, node *p2p.Node, in io.Reader, out io.Writer) error {
	fmt.Fprintln(out, "session ready. commands: peers | files | share <path> | get <name> [out] | exit")

	lines := make(chan string)
	go func() {
		defer close(lines)
		scanner := bufio.NewScanner(in)
		scanner.Buffer(make([]byte, 0, 64*1024), 1<<20)
		for scanner.Scan() {
			select {
			case lines <- scanner.Text():
			case <-ctx.Done():
				return
			}
		}
	}()

	for {
		select {
		case <-ctx.Done():
			fmt.Fprintln(out, "\nleaving room")
			return nil
		case line, ok := <-lines:
			if !ok {
				return nil
			}
			if handleCommand(ctx, node, line, out) == errExit {
				return nil
			}
		}
	}
}

var errExit = fmt.Errorf("exit")

// handleCommand executes one REPL command. It returns errExit to stop the
// session and nil for both success and recoverable command errors.
func handleCommand(ctx context.Context, node *p2p.Node, line string, out io.Writer) error {
	fields := strings.Fields(strings.TrimSpace(line))
	if len(fields) == 0 {
		return nil
	}

	switch fields[0] {
	case "exit", "quit":
		fmt.Fprintln(out, "leaving room")
		return errExit

	case "help":
		fmt.Fprintln(out, "commands: peers | files | share <path> | get <name> [out] | exit")

	case "peers":
		peers := node.Peers()
		fmt.Fprintf(out, "peers (%d):\n", len(peers))
		for _, peer := range peers {
			role := "member"
			if peer.Coordinator {
				role = "coordinator"
			}
			status := string(peer.Status)
			fmt.Fprintf(out, "  - %s (%s) [%s, %s]\n", peer.Name, peer.ID, role, status)
		}

	case "files":
		files := node.Files()
		fmt.Fprintf(out, "files (%d):\n", len(files))
		for _, meta := range files {
			fmt.Fprintf(out, "  - %s  id=%s  size=%d  chunks=%d\n", meta.Name, meta.ID, meta.Size, meta.NumChunks)
		}

	case "share":
		if len(fields) < 2 {
			fmt.Fprintln(out, "usage: share <path>")
			return nil
		}
		meta, err := node.Share(ctx, fields[1])
		if err != nil {
			fmt.Fprintf(out, "share failed: %v\n", err)
			return nil
		}
		fmt.Fprintf(out, "announced %s (%d bytes, %d chunks, sha256=%s)\n",
			meta.Name, meta.Size, meta.NumChunks, meta.SHA256)

	case "get":
		if len(fields) < 2 {
			fmt.Fprintln(out, "usage: get <name> [output]")
			return nil
		}
		output := filepath.Base(fields[1])
		if len(fields) >= 3 {
			output = fields[2]
		}
		meta, err := node.Download(ctx, fields[1], output)
		if err != nil {
			fmt.Fprintf(out, "get failed: %v\n", err)
			return nil
		}
		fmt.Fprintf(out, "downloaded %s -> %s (sha256=%s)\n", meta.Name, output, meta.SHA256)

	default:
		fmt.Fprintf(out, "unknown command %q (try: peers, files, share, get, exit)\n", fields[0])
	}
	return nil
}
