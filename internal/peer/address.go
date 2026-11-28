package peer

import (
	"errors"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"uuid"
)

const clientOnlyDomainSuffix = ".invalid"

// NewClientOnlyAddress mints a unique RFC 2606 .invalid sentinel address for a client-only host so multiple client-only hosts never collide on the provider's unique address index
func NewClientOnlyAddress() string {
	return "client-only-" + uuid.NewV4().String() + clientOnlyDomainSuffix + ":0"
}

func isClientOnlySentinelHost(host string) bool {
	if host == "client-only.invalid" {
		return true
	}

	return strings.HasPrefix(host, "client-only-") &&
		strings.HasSuffix(host, clientOnlyDomainSuffix) &&
		len(host) > len("client-only-"+clientOnlyDomainSuffix)
}

func validateHostPart(host string) error {
	if host == "" {
		return errors.New("host is empty")
	}

	for i := range len(host) {
		b := host[i]
		if b <= 0x20 || b >= 0x7f || strings.IndexByte("/?#@%\\", b) >= 0 {
			return fmt.Errorf("host %q contains an invalid character", host)
		}
	}

	ip, err := netip.ParseAddr(host)
	if err == nil && (ip.IsUnspecified() || ip.IsMulticast()) {
		return fmt.Errorf("host %q must not use an unspecified or multicast IP", host)
	}

	return nil
}

// ValidateAddress validates a dialable peer host:port address, rejecting URL delimiters, client-only sentinels, unspecified or multicast IPs, and out-of-range ports
func ValidateAddress(address string) (host string, port int, err error) {
	if address == "" {
		return "", 0, errors.New("address is empty")
	}

	var portStr string
	host, portStr, err = net.SplitHostPort(address)
	if err != nil {
		return "", 0, fmt.Errorf("cannot split host and port: %w", err)
	}

	err = validateHostPart(host)
	if err != nil {
		return "", 0, err
	}

	if isClientOnlySentinelHost(host) {
		return "", 0, errors.New("address uses the reserved client-only sentinel")
	}

	port, err = strconv.Atoi(portStr)
	if err != nil || port < 1 || port > 65535 {
		return "", 0, errors.New("port is invalid")
	}

	return host, port, nil
}

// ValidateRegistrationAddress checks the peer address advertised in a RegisterHostRequest, permitting a client-only sentinel only when no actor types are advertised
func ValidateRegistrationAddress(address string, hasActorTypes bool) error {
	if address == "" {
		return errors.New("registration is missing the host address")
	}

	host, portStr, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("invalid host address: %w", err)
	}

	err = validateHostPart(host)
	if err != nil {
		return fmt.Errorf("invalid host address: %w", err)
	}

	if isClientOnlySentinelHost(host) {
		if hasActorTypes || portStr != "0" {
			return errors.New("invalid client-only host address")
		}

		return nil
	}

	_, _, err = ValidateAddress(address)
	if err != nil {
		return fmt.Errorf("invalid host address: %w", err)
	}

	return nil
}

// FormatDialURL validates address and builds the canonical WebTransport HTTPS URL for connectPath
func FormatDialURL(address string, connectPath string) (string, error) {
	host, port, err := ValidateAddress(address)
	if err != nil {
		return "", fmt.Errorf("invalid peer address %q: %w", address, err)
	}

	u := &url.URL{
		Scheme: "https",
		Host:   net.JoinHostPort(host, strconv.Itoa(port)),
		Path:   connectPath,
	}
	return u.String(), nil
}
