// Command hydra is the single Hydra Stream binary (docs/CONTRACTS.md §3).
// Every subcommand takes -topology (default topology.json); run one without flags for its usage.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/hashicorp/go-hclog"

	"hydra/internal/broker"
	"hydra/internal/observer"
	"hydra/internal/sdk"
	"hydra/internal/topo"
)

const usageText = `usage: hydra <command> [flags]
  topo     [-names]                                     validate and print the topology
  broker   -site s [-data dir] [-fsync]                 run the broker for one site
  produce  -site s -label L [-key k] -value v [-n count] [-broker b]
  fetch    -site s -label L [-partition p] [-offset o] [-max m] [-broker b]
  faults   [-link a,b,delay_ms[,loss_pct]]... [-down s1,s2] [-clear]
  status                                                sites, routes, residency matrix, partitions
  hop      -site s -dst d -label L [-via v] [-bypass]   try one mesh hop; prints which check refuses it
  observer                                              live dashboard at the topology's observer address
  check    [-scenario demo] [-duration d] [-max-pause p] tagged run through a fault scenario, then verify
  load     [-sites s1,s2] [-rate r] [-duration d]       producers per site; throughput, p99, pauses
every command also takes -topology f (default topology.json)`

var commands = map[string]func(args []string){
	"topo": runTopo, "broker": runBroker, "produce": runClient, "fetch": runClient,
	"faults": runFaults, "status": runStatus, "load": runLoad, "hop": runHop,
	"observer": runObserver, "check": runCheck,
}

func main() {
	if len(os.Args) < 2 || commands[os.Args[1]] == nil {
		fmt.Fprintln(os.Stderr, usageText)
		os.Exit(2)
	}
	commands[os.Args[1]](os.Args[2:])
}

// flags returns a flag set for the current subcommand with the shared -topology flag.
func flags() (*flag.FlagSet, *string) {
	fs := flag.NewFlagSet(os.Args[1], flag.ExitOnError)
	return fs, fs.String("topology", "topology.json", "topology file")
}

func runTopo(args []string) {
	fs, path := flags()
	names := fs.Bool("names", false, "print only site names, one per line")
	fs.Parse(args)
	t := load(*path)
	if *names {
		for _, s := range t.AllSites() {
			fmt.Println(s.Name)
		}
		return
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "JURISDICTION\tSITE\tCITY\tAPI\tMESH\tPARTITIONS HOMED")
	for _, j := range t.Jurisdictions {
		for _, s := range j.Sites {
			fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%d\n", j.Name, s.Name, s.City, s.API, s.Mesh, len(t.Partitions(j.Name)))
		}
	}
	w.Flush()
	fmt.Println("\nSimulated RTT (ms)")
	sites := t.AllSites()
	fmt.Fprint(w, "\t")
	for _, s := range sites {
		fmt.Fprintf(w, "%s\t", s.Name)
	}
	fmt.Fprintln(w)
	for _, a := range sites {
		fmt.Fprintf(w, "%s\t", a.Name)
		for _, b := range sites {
			fmt.Fprintf(w, "%g\t", t.RTT(a.Name, b.Name))
		}
		fmt.Fprintln(w)
	}
	w.Flush()
}

func runBroker(args []string) {
	fs, path := flags()
	site := fs.String("site", "", "site to run")
	data := fs.String("data", "data", "data directory")
	fsync := fs.Bool("fsync", false, "fsync every Raft log append (durable against power loss, slower)")
	fs.Parse(args)
	t := load(*path)
	log := hclog.New(&hclog.LoggerOptions{Name: *site, Level: hclog.Warn})
	b, err := broker.New(t, *site, *data, log)
	if err != nil {
		fatal(err)
	}
	b.Fsync = *fsync
	if err := b.Start(); err != nil {
		fatal(err)
	}
	s := t.Site(*site)
	log.Warn("broker up", "jurisdiction", s.Jurisdiction, "api", s.API, "mesh", s.Mesh)
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	closed := make(chan struct{})
	go func() { b.Close(); close(closed) }()
	select { // never linger holding the site's ports: a restart would fail to bind
	case <-closed:
	case <-time.After(5 * time.Second):
		log.Warn("shutdown did not finish in 5 s; exiting anyway")
	}
}

// runClient is produce and fetch: an SDK client located at -site.
func runClient(args []string) {
	fs, path := flags()
	site := fs.String("site", "", "site the client runs at")
	topic := fs.String("topic", "payments", "topic")
	label := fs.String("label", "", "residency label (jurisdiction)")
	key := fs.String("key", "", "record key (produce)")
	value := fs.String("value", "", "record value (produce)")
	n := fs.Int("n", 1, "records to produce; values get a -i suffix when n > 1")
	partition := fs.Int("partition", 0, "partition index (fetch)")
	offset := fs.Int64("offset", 0, "first offset (fetch)")
	max := fs.Int("max", 20, "records to fetch")
	pin := fs.String("broker", "", "send to this broker only, skipping the SDK's residency checks (demo)")
	fs.Parse(args)
	t := load(*path)
	c, err := sdk.New(t, *site)
	if err != nil {
		fatal(err)
	}
	if *pin != "" && t.Site(*pin) == nil {
		fatal(fmt.Errorf("unknown broker %q", *pin))
	}
	c.Pin = *pin
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if os.Args[1] == "produce" {
		for i := range *n {
			v := *value
			if *n > 1 {
				v = fmt.Sprintf("%s-%d", v, i)
			}
			r, err := c.Produce(ctx, *topic, *label, []byte(*key), []byte(v))
			if err != nil {
				fatal(err)
			}
			fmt.Printf("%s offset %d (leader %s, duplicate %v)\n", r.PartitionID, r.BaseOffset, r.Leader, r.Duplicate)
		}
		return
	}
	r, err := c.Fetch(ctx, *topic, *label, *partition, *offset, *max)
	if err != nil {
		fatal(err)
	}
	fmt.Printf("%s served by %s, log %d..%d\n", r.PartitionID, r.ServedBy, r.LogStartOffset, r.HighWatermark)
	for _, rec := range r.Records {
		fmt.Printf("%d\t%s\t%s\n", rec.Offset, rec.Key, rec.Value)
	}
}

func runObserver(args []string) {
	fs, path := flags()
	fs.Parse(args)
	t := load(*path)
	if t.Observer == "" {
		fatal(fmt.Errorf("topology has no observer address"))
	}
	fmt.Printf("observer: http://%s/\n", t.Observer)
	fatal(observer.New(t).Run(t.Observer))
}

func load(path string) *topo.Topology {
	t, err := topo.Load(path)
	if err != nil {
		fatal(err)
	}
	return t
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "hydra:", err)
	os.Exit(1)
}
