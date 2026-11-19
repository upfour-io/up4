package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"time"
)

// sharedAddressSpace (RFC 6598) is where overlay networks such as Tailscale
// place their machines; a NAS reached that way is still the customer's own.
var sharedAddressSpace = netip.MustParsePrefix("100.64.0.0/10")

func localIP(addr netip.Addr) bool {
	addr = addr.Unmap()
	return addr.IsLoopback() || addr.IsPrivate() || sharedAddressSpace.Contains(addr)
}

func localForwardURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
		return errors.New("forward URL must use http or https with a local host and no user information or fragment")
	}
	if ip, err := netip.ParseAddr(u.Hostname()); err == nil && !localIP(ip) {
		return errors.New("forward URL must point to a loopback or private LAN address")
	}
	return nil
}

func newForwardClient() *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil // the package must travel directly to the configured local receiver
	transport.DialContext = dialLocal
	return &http.Client{Transport: transport, CheckRedirect: func(r *http.Request, via []*http.Request) error {
		if r.Method != http.MethodPost || len(via) >= 5 {
			return http.ErrUseLastResponse
		}
		return localForwardURL(r.URL.String())
	}}
}

func dialLocal(ctx context.Context, network, address string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}
	ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
	if err != nil {
		return nil, err
	}
	if len(ips) == 0 {
		return nil, fmt.Errorf("no address for forward host %q", host)
	}
	for _, ip := range ips {
		if !localIP(ip) {
			return nil, fmt.Errorf("forward host %q resolves outside the local network", host)
		}
	}
	dialer := net.Dialer{Timeout: 10 * time.Second}
	for _, ip := range ips {
		// Dial the checked address. A second DNS lookup could give a different answer.
		var conn net.Conn
		conn, err = dialer.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
		if err == nil {
			return conn, nil
		}
	}
	return nil, err
}
