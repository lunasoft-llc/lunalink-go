// Command lunalink-gateway reads values from stdin and publishes them to a LunaLink master.
//
// Usage:
//
//	lunalink-gateway -config gateway.json
//	lunalink-gateway -master host:7788 -node-id gw-1 [-token secret] [-data gw.db] [-window 16]
//
// Input, one value per line on stdin:
//
//	<tag> <value>        tag is a name from the config "tags" list or a GUID
//	<tag>=<value>
//
// Blank lines and lines starting with # are ignored. Values that arrive within 20 ms are sent as
// one batch. Without a declared type the type is inferred: true/false Bool, integer Int32
// (Float64 if it does not fit), decimal Float64, anything else String.
package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	lunalink "github.com/lunasoft-llc/lunalink-go"
)

type tagCfg struct {
	Name string `json:"name"`
	ID   string `json:"id"`
	Type string `json:"type"` // bool int16 uint16 int32 uint32 float32 float64 string enum json
}

type tlsCfg struct {
	Enabled            bool   `json:"enabled"`
	CAFile             string `json:"caFile"`
	CertFile           string `json:"certFile"`
	KeyFile            string `json:"keyFile"`
	ServerName         string `json:"serverName"`
	InsecureSkipVerify bool   `json:"insecureSkipVerify"`
}

type fileCfg struct {
	Master     string   `json:"master"`
	NodeID     string   `json:"nodeId"`
	NodeName   string   `json:"nodeName"`
	AuthToken  string   `json:"authToken"`
	DataFile   string   `json:"dataFile"`
	Window     int      `json:"window"`
	MaxPayload int      `json:"maxPayload"`
	TLS        tlsCfg   `json:"tls"`
	Tags       []tagCfg `json:"tags"`
}

var typeNames = map[string]int{
	"bool": lunalink.TypeBool, "int16": lunalink.TypeInt16, "uint16": lunalink.TypeUInt16,
	"int32": lunalink.TypeInt32, "uint32": lunalink.TypeUInt32, "float32": lunalink.TypeFloat32,
	"float64": lunalink.TypeFloat64, "string": lunalink.TypeString, "enum": lunalink.TypeEnum,
	"json": lunalink.TypeJSON,
}

func main() {
	cfgPath := flag.String("config", "", "JSON config file")
	master := flag.String("master", "", "master host:port")
	nodeID := flag.String("node-id", "", "NodeId")
	token := flag.String("token", "", "auth token")
	data := flag.String("data", "", "state file (default <node-id>.lunalink.db)")
	window := flag.Int("window", 0, "delivery window to offer")
	flag.Parse()

	var fc fileCfg
	if *cfgPath != "" {
		b, err := os.ReadFile(*cfgPath)
		if err == nil {
			err = json.Unmarshal(b, &fc)
		}
		if err != nil {
			fatal(err)
		}
	}
	if *master != "" {
		fc.Master = *master
	}
	if *nodeID != "" {
		fc.NodeID = *nodeID
	}
	if *token != "" {
		fc.AuthToken = *token
	}
	if *data != "" {
		fc.DataFile = *data
	}
	if *window > 0 {
		fc.Window = *window
	}
	if fc.Master == "" || fc.NodeID == "" {
		fatal(fmt.Errorf("master and node id are required (see -h)"))
	}
	if fc.DataFile == "" {
		fc.DataFile = fc.NodeID + ".lunalink.db"
	}
	if fc.NodeName == "" {
		fc.NodeName = fc.NodeID
	}

	tags := map[string]tagCfg{}
	for _, t := range fc.Tags {
		if _, err := lunalink.ParseGUID(t.ID); err != nil {
			fatal(fmt.Errorf("tag %q: %v", t.Name, err))
		}
		if _, ok := typeNames[strings.ToLower(t.Type)]; t.Type != "" && !ok {
			fatal(fmt.Errorf("tag %q: unknown type %q", t.Name, t.Type))
		}
		tags[t.Name] = t
	}

	var tc *tls.Config
	if fc.TLS.Enabled {
		tc = &tls.Config{MinVersion: tls.VersionTLS13, ServerName: fc.TLS.ServerName, InsecureSkipVerify: fc.TLS.InsecureSkipVerify}
		if fc.TLS.CAFile != "" {
			pem, err := os.ReadFile(fc.TLS.CAFile)
			if err != nil {
				fatal(err)
			}
			pool := x509.NewCertPool()
			pool.AppendCertsFromPEM(pem)
			tc.RootCAs = pool
		}
		if fc.TLS.CertFile != "" {
			cert, err := tls.LoadX509KeyPair(fc.TLS.CertFile, fc.TLS.KeyFile)
			if err != nil {
				fatal(err)
			}
			tc.Certificates = []tls.Certificate{cert}
		}
	}

	node, err := lunalink.NewNode(lunalink.Config{
		Addr: fc.Master, NodeID: fc.NodeID, NodeName: fc.NodeName, Version: "lunalink-go/0.1.0",
		AuthToken: fc.AuthToken, StorePath: fc.DataFile, TLS: tc, Window: fc.Window, MaxPayload: fc.MaxPayload,
		Logf: func(f string, a ...any) { fmt.Fprintf(os.Stderr, time.Now().Format("15:04:05 ")+f+"\n", a...) },
		OnWrite: func(tag lunalink.GUID, name string, dt int, v any) error {
			fmt.Printf("WRITE %s %v\n", tag, v)
			return nil
		},
	})
	if err != nil {
		fatal(err)
	}
	defer node.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	done := make(chan struct{})
	go func() { node.Run(ctx); close(done) }()

	lines := make(chan string)
	go func() {
		sc := bufio.NewScanner(os.Stdin)
		sc.Buffer(make([]byte, 64*1024), 1024*1024)
		for sc.Scan() {
			lines <- sc.Text()
		}
		close(lines)
	}()

	var batch []lunalink.Item
	flush := func() {
		if len(batch) > 0 {
			if err := node.Publish(batch); err != nil {
				fmt.Fprintln(os.Stderr, "publish:", err)
			}
			batch = nil
		}
	}
	timer := time.NewTimer(time.Hour)
	timer.Stop()
loop:
	for {
		select {
		case <-ctx.Done():
			break loop
		case <-timer.C:
			flush()
		case l, ok := <-lines:
			if !ok {
				flush()
				// stdin closed: give the outbox a chance to drain, then stop.
				drain(node, ctx)
				break loop
			}
			it, err := parseLine(l, tags)
			if err != nil {
				if err != errSkip {
					fmt.Fprintln(os.Stderr, "input:", err)
				}
				continue
			}
			batch = append(batch, it)
			if len(batch) >= 100 {
				flush()
			} else {
				timer.Reset(20 * time.Millisecond)
			}
		}
	}
	flush()
	stop()
	<-done
}

func drain(n *lunalink.Node, ctx context.Context) {
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) && ctx.Err() == nil {
		if b, _, _ := n.Store().Stats(); b == 0 {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
}

var errSkip = fmt.Errorf("skip")

func parseLine(l string, tags map[string]tagCfg) (lunalink.Item, error) {
	l = strings.TrimSpace(strings.TrimPrefix(l, string(rune(0xFEFF))))
	if l == "" || strings.HasPrefix(l, "#") {
		return lunalink.Item{}, errSkip
	}
	var name, val string
	if i := strings.IndexAny(l, "= \t"); i > 0 {
		name, val = l[:i], strings.TrimSpace(strings.TrimLeft(l[i:], "= \t"))
	} else {
		return lunalink.Item{}, fmt.Errorf("expected '<tag> <value>': %q", l)
	}
	var it lunalink.Item
	typ := ""
	if t, ok := tags[name]; ok {
		it.TagID, _ = lunalink.ParseGUID(t.ID)
		it.Name = t.Name
		typ = strings.ToLower(t.Type)
	} else if g, err := lunalink.ParseGUID(name); err == nil {
		it.TagID = g
	} else {
		return it, fmt.Errorf("unknown tag %q", name)
	}
	if typ == "" {
		typ = infer(val)
	}
	it.DataType = typeNames[typ]
	v, err := convert(typ, val)
	if err != nil {
		return it, fmt.Errorf("tag %s: %v", name, err)
	}
	it.Value = v
	return it, nil
}

func infer(v string) string {
	switch v {
	case "true", "false":
		return "bool"
	}
	if i, err := strconv.ParseInt(v, 10, 64); err == nil {
		if i >= -1<<31 && i < 1<<31 {
			return "int32"
		}
		return "float64"
	}
	if _, err := strconv.ParseFloat(v, 64); err == nil {
		return "float64"
	}
	return "string"
}

func convert(typ, v string) (any, error) {
	switch typ {
	case "bool":
		return strconv.ParseBool(v)
	case "int16", "int32":
		return strconv.ParseInt(v, 10, 32)
	case "uint16", "uint32":
		return strconv.ParseUint(v, 10, 32)
	case "float32", "float64":
		return strconv.ParseFloat(v, 64)
	}
	return v, nil
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "lunalink-gateway:", err)
	os.Exit(1)
}
