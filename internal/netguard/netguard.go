// Package netguard decides whether, and to whom, dhtective may send traffic.
package netguard

import (
	"fmt"
	"net"
	"net/netip"
)

// InterfaceUp returns nil if the named network interface exists and is up.
func InterfaceUp(name string) error {
	iface, err := net.InterfaceByName(name)
	if err != nil {
		return fmt.Errorf("interface %q: %w", name, err)
	}
	if iface.Flags&net.FlagUp == 0 {
		return fmt.Errorf("interface %q is down", name)
	}
	return nil
}

// Special-purpose IPv4 ranges that netip's own predicates don't cover.
var reserved = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("240.0.0.0/4"),
}

// PublicPeer reports whether an address learned from the network may be
// contacted. Only public IPv4 is allowed, so a hostile node can't point us at
// loopback services in the shared network namespace or at the LAN. Privileged
// ports are refused so we can't be used to bother DNS, mail or web servers.
func PublicPeer(ap netip.AddrPort) bool {
	addr := ap.Addr()
	if ap.Port() < 1024 || !addr.Is4() || !addr.IsGlobalUnicast() || addr.IsPrivate() {
		return false
	}
	for _, p := range reserved {
		if p.Contains(addr) {
			return false
		}
	}
	return true
}
