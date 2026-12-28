package netguard

import (
	"net/netip"
	"testing"
)

func TestPublicPeer(t *testing.T) {
	for addr, want := range map[string]bool{
		"8.8.8.8:6881":             true,
		"100.63.255.255:6881":      true,
		"8.8.8.8:53":               false,
		"8.8.8.8:0":                false,
		"127.0.0.1:8000":           false,
		"10.2.0.1:6881":            false,
		"172.17.0.1:6881":          false,
		"192.168.1.1:6881":         false,
		"169.254.169.254:6881":     false,
		"100.64.0.1:6881":          false,
		"0.0.0.0:6881":             false,
		"0.1.2.3:6881":             false,
		"192.0.2.1:6881":           false,
		"224.0.0.1:6881":           false,
		"240.0.0.1:6881":           false,
		"255.255.255.255:6881":     false,
		"[2001:4860:4860::1]:6881": false,
		"[::ffff:127.0.0.1]:6881":  false,
		"[::ffff:8.8.8.8]:6881":    false,
		"198.19.255.255:6881":      false,
	} {
		if got := PublicPeer(netip.MustParseAddrPort(addr)); got != want {
			t.Errorf("PublicPeer(%s) = %v, want %v", addr, got, want)
		}
	}
	if PublicPeer(netip.AddrPort{}) {
		t.Error("the zero address was allowed")
	}
}

func TestInterfaceUp(t *testing.T) {
	if err := InterfaceUp("lo"); err != nil {
		t.Errorf("lo: %v", err)
	}
	if err := InterfaceUp("nosuchif0"); err == nil {
		t.Error("a missing interface was reported as up")
	}
}
