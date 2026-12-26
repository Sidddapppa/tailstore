// Standalone local Tailscale control plane + DERP + STUN helper for E2E tests
// and netem benchmarks. Compiled against libtailscale's go.mod (zero extra deps).
package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/signal"
	"syscall"

	"tailscale.com/derp/derpserver"
	"tailscale.com/net/netaddr"
	"tailscale.com/net/netns"
	"tailscale.com/net/stun"
	"tailscale.com/tailcfg"
	"tailscale.com/tstest/integration/testcontrol"
	"tailscale.com/types/key"
	"tailscale.com/types/logger"
	"tailscale.com/types/nettype"
)

func main() {
	listenIP := flag.String("listen", "127.0.0.1", "IPv4 address to bind control, DERP, and STUN")
	verbose := flag.Bool("verbose", false, "emit control/DERP/STUN logs to stderr")
	flag.Parse()

	ip := net.ParseIP(*listenIP)
	if ip == nil || ip.To4() == nil {
		fmt.Fprintf(os.Stderr, "testcontrol: invalid IPv4 listen address %q\n", *listenIP)
		os.Exit(2)
	}
	bindIP := ip.To4().String()

	// Disable Tailscale netns routing overrides so local loopback/bridge
	// sockets work cleanly even when a host system tailscaled is active.
	netns.SetEnabled(false)

	logf := logger.Discard
	if *verbose {
		logf = func(format string, args ...any) {
			fmt.Fprintf(os.Stderr, "testcontrol: "+format+"\n", args...)
		}
	}

	derpMap, stopDERP, err := startDERPAndSTUN(logf, bindIP)
	if err != nil {
		fmt.Fprintf(os.Stderr, "testcontrol: start DERP/STUN: %v\n", err)
		os.Exit(1)
	}
	defer stopDERP()

	ctrlLn, err := net.Listen("tcp4", net.JoinHostPort(bindIP, "0"))
	if err != nil {
		fmt.Fprintf(os.Stderr, "testcontrol: listen control: %v\n", err)
		os.Exit(1)
	}

	control := &testcontrol.Server{
		DERPMap:   derpMap,
		AllOnline: true,
	}
	control.HTTPTestServer = httptest.NewUnstartedServer(control)
	control.HTTPTestServer.Listener.Close()
	control.HTTPTestServer.Listener = ctrlLn
	control.HTTPTestServer.Start()
	defer func() {
		control.HTTPTestServer.CloseClientConnections()
		control.HTTPTestServer.Close()
	}()

	logf("listening control=%s", control.HTTPTestServer.URL)
	// First stdout line is the control URL consumed by test harnesses.
	fmt.Println(control.HTTPTestServer.URL)

	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
}

func startDERPAndSTUN(logf logger.Logf, ipAddress string) (*tailcfg.DERPMap, func(), error) {
	d := derpserver.New(key.NewNode(), logf)

	ln, err := net.Listen("tcp4", net.JoinHostPort(ipAddress, "0"))
	if err != nil {
		d.Close()
		return nil, nil, err
	}

	httpsrv := httptest.NewUnstartedServer(derpserver.Handler(d))
	httpsrv.Listener.Close()
	httpsrv.Listener = ln
	httpsrv.Config.ErrorLog = logger.StdLogger(logf)
	httpsrv.Config.TLSNextProto = make(map[string]func(*http.Server, *tls.Conn, http.Handler))
	httpsrv.StartTLS()

	stunAddr, stopSTUN, err := startSTUN(ipAddress)
	if err != nil {
		httpsrv.Close()
		d.Close()
		return nil, nil, err
	}

	m := &tailcfg.DERPMap{
		Regions: map[tailcfg.DERPRegionID]*tailcfg.DERPRegion{
			1: {
				RegionID:   1,
				RegionCode: "test",
				Nodes: []*tailcfg.DERPNode{
					{
						Name:             "t1",
						RegionID:         1,
						HostName:         ipAddress,
						IPv4:             ipAddress,
						IPv6:             "none",
						STUNPort:         stunAddr.Port,
						DERPPort:         httpsrv.Listener.Addr().(*net.TCPAddr).Port,
						InsecureForTests: true,
						STUNTestIP:       ipAddress,
					},
				},
			},
		},
	}

	logf("DERP=%v STUN=%v", httpsrv.Listener.Addr(), stunAddr)

	cleanup := func() {
		httpsrv.CloseClientConnections()
		httpsrv.Close()
		d.Close()
		stopSTUN()
	}
	return m, cleanup, nil
}

func startSTUN(ipAddress string) (*net.UDPAddr, func(), error) {
	pc, err := nettype.Std{}.ListenPacket(context.Background(), "udp4", net.JoinHostPort(ipAddress, "0"))
	if err != nil {
		return nil, nil, err
	}
	addr := pc.LocalAddr().(*net.UDPAddr)
	done := make(chan struct{})
	go runSTUN(pc.(nettype.PacketConn), done)
	return addr, func() {
		pc.Close()
		<-done
	}, nil
}

func runSTUN(pc nettype.PacketConn, done chan<- struct{}) {
	defer close(done)
	var buf [64 << 10]byte
	for {
		n, src, err := pc.ReadFromUDPAddrPort(buf[:])
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		src = netaddr.Unmap(src)
		pkt := buf[:n]
		if !stun.Is(pkt) {
			continue
		}
		txid, err := stun.ParseBindingRequest(pkt)
		if err != nil {
			continue
		}
		res := stun.Response(txid, src)
		_, _ = pc.WriteToUDPAddrPort(res, src)
	}
}
