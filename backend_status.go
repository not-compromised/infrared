package infrared

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"strconv"
	"time"

	"github.com/haveachin/infrared/protocol"
	"github.com/haveachin/infrared/protocol/handshaking"
	"github.com/haveachin/infrared/protocol/status"
	"github.com/pires/go-proxyproto"
)

const maxBackendStatus = 2 * 1024 * 1024

func readBoundedVarInt(reader io.ByteReader) (int, error) {
	var value uint32
	for i := 0; i < 5; i++ {
		b, err := reader.ReadByte()
		if err != nil {
			return 0, err
		}
		if i == 4 && b > 7 {
			return 0, fmt.Errorf("invalid status length")
		}
		value |= uint32(b&127) << (7 * i)
		if b&128 == 0 {
			return int(value), nil
		}
	}
	return 0, fmt.Errorf("invalid status length")
}

func readBackendPlayers(conn Conn) (int, error) {
	length, err := readBoundedVarInt(conn.Reader())
	if err != nil {
		return 0, err
	}
	if length < 2 || length > maxBackendStatus {
		return 0, fmt.Errorf("status packet size exceeds limit")
	}
	body := make([]byte, length)
	if _, err = io.ReadFull(conn.Reader(), body); err != nil {
		return 0, err
	}
	reader := bytes.NewReader(body)
	id, err := readBoundedVarInt(reader)
	if err != nil || id != 0 {
		return 0, fmt.Errorf("invalid status response")
	}
	textLength, err := readBoundedVarInt(reader)
	if err != nil || textLength != reader.Len() {
		return 0, fmt.Errorf("invalid status string length")
	}
	var response struct {
		Players *struct {
			Online *int `json:"online"`
		} `json:"players"`
	}
	if err = json.Unmarshal(body[length-textLength:], &response); err != nil {
		return 0, err
	}
	if response.Players == nil || response.Players.Online == nil || *response.Players.Online < 0 {
		return 0, fmt.Errorf("missing or invalid players.online")
	}
	return *response.Players.Online, nil
}

func (proxy *Proxy) backendPlayers() (int, error) {
	base, err := proxy.Dialer()
	if err != nil {
		return 0, err
	}
	dialer := base.Dialer
	deadline := time.Now().Add(3 * time.Second)
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	native, err := dialer.DialContext(ctx, "tcp", proxy.ProxyTo())
	if err != nil {
		return 0, err
	}
	defer native.Close()
	if err = native.SetDeadline(deadline); err != nil {
		return 0, err
	}
	conn := wrapConn(native)
	if proxy.ProxyProtocol() {
		header := &proxyproto.Header{Version: 2, Command: proxyproto.PROXY, TransportProtocol: proxyproto.TCPv4,
			SourceAddr: conn.LocalAddr(), DestinationAddr: conn.RemoteAddr()}
		if _, err = header.WriteTo(conn); err != nil {
			return 0, err
		}
	}
	_, portText, err := net.SplitHostPort(proxy.ProxyTo())
	if err != nil {
		return 0, err
	}
	port, err := strconv.ParseUint(portText, 10, 16)
	if err != nil {
		return 0, err
	}
	host := proxy.SpoofForcedHost()
	if host == "" {
		host = proxy.DomainName()
	}
	hs := handshaking.ServerBoundHandshake{ProtocolVersion: 767, ServerAddress: protocol.String(host),
		ServerPort: protocol.UnsignedShort(port), NextState: handshaking.ServerBoundHandshakeStatusState}
	if proxy.RealIP() {
		hs.UpgradeToRealIP(conn.LocalAddr(), time.Now())
	}
	if err = conn.WritePacket(hs.Marshal()); err != nil {
		return 0, err
	}
	if err = conn.WritePacket(status.ServerBoundRequest{}.Marshal()); err != nil {
		return 0, err
	}
	return readBackendPlayers(conn)
}
