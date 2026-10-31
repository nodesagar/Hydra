package main

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"hydra/internal/api"
	"hydra/internal/sdk"
)

// list is a repeatable string flag.
type list []string

func (l *list) String() string     { return strings.Join(*l, " ") }
func (l *list) Set(v string) error { *l = append(*l, v); return nil }

// runFaults replaces the fault state on every broker (CONTRACTS §8), or prints it.
func runFaults(args []string) {
	fs, path := flags()
	var links list
	fs.Var(&links, "link", "degrade a link: a,b,delay_ms[,loss_pct] (repeatable)")
	down := fs.String("down", "", "comma-separated sites to take down")
	clear := fs.Bool("clear", false, "remove every fault")
	noDetours := fs.Bool("no-detours", false, "demo A/B switch: keep every mesh path direct")
	fs.Parse(args)
	t := load(*path)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	if len(links) == 0 && *down == "" && !*clear && !*noDetours {
		f, err := sdk.Faults(ctx, t)
		if err != nil {
			fatal(err)
		}
		printFaults(f)
		return
	}
	var f api.Faults
	for _, l := range links {
		p := strings.Split(l, ",")
		if len(p) < 3 || len(p) > 4 {
			fatal(fmt.Errorf("-link %q: want a,b,delay_ms[,loss_pct]", l))
		}
		lf := api.LinkFault{A: p[0], B: p[1]}
		var err error
		if lf.DelayMS, err = strconv.ParseFloat(p[2], 64); err != nil {
			fatal(fmt.Errorf("-link %q: %v", l, err))
		}
		if len(p) == 4 {
			if lf.LossPct, err = strconv.ParseFloat(p[3], 64); err != nil {
				fatal(fmt.Errorf("-link %q: %v", l, err))
			}
		}
		f.Links = append(f.Links, lf)
	}
	if *down != "" {
		f.Down = strings.Split(*down, ",")
	}
	f.NoDetours = *noDetours
	failed := sdk.SetFaults(ctx, t, f)
	for site, err := range failed {
		fmt.Fprintf(os.Stderr, "%s: %v\n", site, err)
	}
	fmt.Printf("fault state set on %d of %d brokers: %d degraded links, down %v, detours %s\n",
		len(t.AllSites())-len(failed), len(t.AllSites()), len(f.Links), f.Down, map[bool]string{false: "on", true: "OFF"}[f.NoDetours])
}

func printFaults(f api.Faults) {
	if len(f.Links) == 0 && len(f.Down) == 0 && !f.NoDetours {
		fmt.Println("no faults")
		return
	}
	for _, l := range f.Links {
		fmt.Printf("link %s <-> %s: +%g ms each way, %g%% loss\n", l.A, l.B, l.DelayMS, l.LossPct)
	}
	if len(f.Down) > 0 {
		fmt.Printf("down: %s\n", strings.Join(f.Down, ", "))
	}
	if f.NoDetours {
		fmt.Println("detours: OFF")
	}
}

// runStatus prints what the observer shows, as text: sites, residency matrix, partitions.
func runStatus(args []string) {
	fs, path := flags()
	fs.Parse(args)
	t := load(*path)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	states := sdk.States(ctx, t)

	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "SITE\tJUR\tSTATE\tLEADS\tPRODUCED\tDENIED\tBLOCKED\tRELAYED\tROUTES\tSUSPECT")
	for _, s := range states {
		st := s.State
		if s.Err != nil {
			fmt.Fprintf(w, "%s\t%s\tUNREACHABLE\t\t\t\t\t\t\t\n", s.Site, t.Site(s.Site).Jurisdiction)
			continue
		}
		state, leads := "up", 0
		if st.Down {
			state = "DOWN"
		}
		for _, g := range st.Groups {
			if g.Role == "leader" {
				leads++
			}
		}
		var routes, suspect []string
		for peer, l := range st.Links {
			if l.Via != "" {
				routes = append(routes, peer+" via "+l.Via)
			}
			if l.Suspect {
				suspect = append(suspect, peer)
			}
		}
		slices.Sort(routes)
		slices.Sort(suspect)
		c := st.Counters
		fmt.Fprintf(w, "%s\t%s\t%s\t%d\t%d\t%d\t%d\t%d\t%s\t%s\n", st.Site, st.Jurisdiction, state, leads,
			c.ProducedRecords, c.ResidencyDenied, c.FirewallBlocked, c.RelayedStreams, dash(routes), dash(suspect))
	}
	w.Flush()

	// Residency matrix: bytes of each label stored at each site. Off-diagonal = violation (R1-R3).
	fmt.Println()
	labels := make([]string, 0, len(t.Jurisdictions))
	for _, j := range t.Jurisdictions {
		labels = append(labels, j.Name)
	}
	fmt.Fprintf(w, "STORED BYTES\t%s\n", strings.Join(labels, "\t"))
	var violations int64
	for _, s := range states {
		fmt.Fprintf(w, "%s", s.Site)
		for _, l := range labels {
			n := s.State.Counters.StoredBytesByLabel[l]
			if l != t.Site(s.Site).Jurisdiction {
				violations += n
			}
			fmt.Fprintf(w, "\t%d", n)
		}
		fmt.Fprintln(w)
	}
	w.Flush()
	fmt.Printf("bytes stored outside their jurisdiction: %d\n\n", violations)

	// Partitions: leader view, log end, and how far each other replica trails the leader's commit index.
	type replica struct {
		site string
		g    api.GroupState
	}
	byID := map[string][]replica{}
	var ids []string
	for _, s := range states {
		for _, g := range s.State.Groups {
			if byID[g.ID] == nil {
				ids = append(ids, g.ID)
			}
			byID[g.ID] = append(byID[g.ID], replica{s.Site, g})
		}
	}
	fmt.Fprintln(w, "PARTITION\tLEADER\tTERM\tLOG END\tREPLICA LAG (entries)")
	for _, id := range ids {
		var lead *replica
		for i, r := range byID[id] {
			if r.g.Role == "leader" {
				lead = &byID[id][i]
			}
		}
		if lead == nil {
			fmt.Fprintf(w, "%s\t(none)\t\t\t\n", id)
			continue
		}
		var lags []string
		for _, r := range byID[id] {
			if r.site != lead.site {
				lags = append(lags, fmt.Sprintf("%s %d", r.site, max(0, int64(lead.g.CommitIndex)-int64(r.g.AppliedIndex))))
			}
		}
		fmt.Fprintf(w, "%s\t%s\t%d\t%d\t%s\n", id, lead.site, lead.g.Term, lead.g.LogEndOffset, strings.Join(lags, ", "))
	}
	w.Flush()
}

// runHop asks broker -site to open a header-only stream and reports which check refused it.
func runHop(args []string) {
	fs, path := flags()
	site := fs.String("site", "", "broker that opens the stream")
	dst := fs.String("dst", "", "destination site")
	via := fs.String("via", "", "relay site")
	label := fs.String("label", "", "residency label the stream claims to carry")
	bypass := fs.Bool("bypass", false, "skip the sender's own check (M1), as a buggy broker would")
	fs.Parse(args)
	t := load(*path)
	s := t.Site(*site)
	if s == nil {
		fatal(fmt.Errorf("unknown site %q", *site))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var resp api.HopResponse
	if err := sdk.Hop(ctx, s.API, api.HopRequest{Dst: *dst, Via: *via, Label: *label, Bypass: *bypass}, &resp); err != nil {
		fatal(err)
	}
	route := *site + " -> " + *dst
	if *via != "" {
		route = *site + " -> " + *via + " -> " + *dst
	}
	switch resp.RefusedBy {
	case "":
		fmt.Printf("%s with %s data: accepted\n", route, *label)
	case "sender":
		fmt.Printf("%s with %s data: refused by the sender %s (M1)\n", route, *label, *site)
	case "relay":
		fmt.Printf("%s with %s data: refused by the relay %s (M2)\n", route, *label, *via)
	case "receiver":
		fmt.Printf("%s with %s data: refused by the receiver %s (M3)\n", route, *label, *dst)
	}
}

func dash(xs []string) string {
	if len(xs) == 0 {
		return "-"
	}
	return strings.Join(xs, ", ")
}
