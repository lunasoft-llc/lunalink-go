package lunalink

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// Integration test against the real .NET master (LunaLink 1.2.0 NuGet package) through the
// harness in ../lunalink-python/interop/Harness. Skipped when dotnet or the built harness is missing.
// Build it with: dotnet build -c Release -o bin   (inside that directory)
func TestInteropDotNetMaster(t *testing.T) {
	dotnet, err := exec.LookPath("dotnet")
	if err != nil {
		t.Skip("dotnet not found")
	}
	dll, _ := filepath.Abs(filepath.Join("..", "lunalink-python", "interop", "Harness", "bin", "LunaLinkHarness.dll"))
	if _, err := os.Stat(dll); err != nil {
		t.Skip("harness not built: " + dll)
	}
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()

	dir := t.TempDir()
	cmd := exec.Command(dotnet, dll, "--port", strconv.Itoa(port), "--data-dir", filepath.Join(dir, "master"))
	out, _ := cmd.StdoutPipe()
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cmd.Process.Kill(); cmd.Wait() })

	var mu sync.Mutex
	var values []int64
	hellos := 0
	go func() {
		sc := bufio.NewScanner(out)
		for sc.Scan() {
			f := strings.Fields(sc.Text())
			mu.Lock()
			switch {
			case len(f) == 6 && f[0] == "DP" && f[1] == tagA.String():
				v, _ := strconv.ParseFloat(f[5], 64)
				values = append(values, int64(v))
			case len(f) >= 2 && f[0] == "HELLO":
				hellos++
			}
			mu.Unlock()
		}
	}()
	count := func() int { mu.Lock(); defer mu.Unlock(); return len(values) }
	waitFor(t, "harness ready", 30*time.Second, func() bool {
		c, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), 200*time.Millisecond)
		if err == nil {
			c.Close()
			return true
		}
		return false
	})

	n, err := NewNode(Config{Addr: fmt.Sprintf("127.0.0.1:%d", port), NodeID: "go-interop", NodeName: "Go interop",
		StorePath: filepath.Join(dir, "node.db"), Window: 16, ReconnectDelay: 200 * time.Millisecond, Logf: t.Logf})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { n.Run(ctx); close(done) }()

	const total = 300
	for i := 1; i <= total; i++ {
		err := n.Publish([]Item{{TagID: tagA, DataType: TypeFloat64, Value: float64(i)}})
		if err != nil {
			t.Fatal(err)
		}
		if i == 100 || i == 200 {
			waitFor(t, "some delivery", 20*time.Second, func() bool { return count() >= 20 })
			n.DropConnection() // forced reconnect while batches are in flight
		}
	}
	waitFor(t, "all values", 60*time.Second, func() bool { return count() >= total })
	time.Sleep(500 * time.Millisecond) // catch late duplicates
	cancel()
	<-done

	mu.Lock()
	defer mu.Unlock()
	if len(values) != total {
		t.Fatalf("received %d values, want %d (duplicates or loss)", len(values), total)
	}
	for i, v := range values {
		if v != int64(i+1) {
			t.Fatalf("out of order at index %d: got %d", i, v)
		}
	}
	if hellos < 2 {
		t.Fatalf("no reconnect happened (hellos=%d)", hellos)
	}
	t.Logf("delivered %d values in order over %d sessions", total, hellos)
}
