package infrared

import (
	"encoding/json"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/haveachin/infrared/protocol"
	"github.com/haveachin/infrared/protocol/handshaking"
	"github.com/haveachin/infrared/protocol/status"
)

type rejectedStop struct{}

func (rejectedStop) Error() string        { return "Docker inspect failed before stop was sent" }
func (rejectedStop) StopWasNotSent() bool { return true }

type failingStopContainer struct {
	*fakeContainer
	attempted    chan struct{}
	failure      error
	attempts     int
	retryFailure error
}

func (container *failingStopContainer) Stop() error {
	container.mu.Lock()
	container.attempts++
	first := container.attempts == 1
	retryFailure := container.retryFailure
	container.mu.Unlock()
	if first {
		close(container.attempted)
		return container.failure
	}
	if retryFailure != nil {
		return retryFailure
	}
	return container.fakeContainer.Stop()
}

func TestRetryPreflightFailureCannotReopenAnEarlierAmbiguousStop(t *testing.T) {
	container := &failingStopContainer{fakeContainer: &fakeContainer{running: true}, attempted: make(chan struct{}),
		failure: fmt.Errorf("stop response was lost"), retryFailure: rejectedStop{}}
	backend := startRosterBackend(t, serverAddr(673), `{"players":{"online":0}}`)
	config := managedRoute("bots.pmserver.test", 673, serverAddr(673), container.fakeContainer, "mc-retry-preflight", 200*time.Millisecond)
	config.process = container
	startGateway(t, config)
	first := joinAs(t, "bots.pmserver.test", 673, "First")
	time.Sleep(30 * time.Millisecond)
	first.Close()
	deadline := time.Now().Add(2 * time.Second)
	for {
		container.mu.Lock()
		attempts := container.attempts
		container.mu.Unlock()
		if attempts >= 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("ambiguous stop was not retried")
		}
		time.Sleep(5 * time.Millisecond)
	}
	second := joinAs(t, "bots.pmserver.test", 673, "Second")
	defer second.Close()
	_ = second.SetReadDeadline(time.Now().Add(time.Second))
	packet, err := second.ReadPacket()
	if err != nil || packet.ID != 0 {
		t.Fatalf("missing retry disconnect after preflight error: %v %v", packet, err)
	}
	backend.mu.Lock()
	logins := backend.logins
	backend.mu.Unlock()
	container.mu.Lock()
	container.retryFailure = nil
	container.mu.Unlock()
	if logins != 1 {
		t.Fatalf("forwarded %d logins before earlier stop outcome was confirmed", logins)
	}
	if stops := waitForStops(container.fakeContainer, 1, time.Second); stops != 1 {
		t.Fatal("stop did not recover after preflight became healthy")
	}
}

func TestAmbiguousStopContinuesAfterLastRouteIsRemoved(t *testing.T) {
	container := &failingStopContainer{fakeContainer: &fakeContainer{running: true}, attempted: make(chan struct{}), failure: fmt.Errorf("stop response was lost")}
	startRosterBackend(t, serverAddr(674), `{"players":{"online":0}}`)
	config := managedRoute("bots.pmserver.test", 674, serverAddr(674), container.fakeContainer, "mc-removed-stop-route", 200*time.Millisecond)
	config.process = container
	gateway := Gateway{}
	if err := gateway.ListenAndServe(configsToProxies([]*ProxyConfig{config})); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(gateway.Close)
	first := joinAs(t, "bots.pmserver.test", 674, "First")
	time.Sleep(30 * time.Millisecond)
	first.Close()
	select {
	case <-container.attempted:
	case <-time.After(2 * time.Second):
		t.Fatal("idle stop was not attempted")
	}
	gateway.CloseProxy(proxyUID("bots.pmserver.test", gatewayAddr(674)))
	if stops := waitForStops(container.fakeContainer, 1, time.Second); stops != 1 {
		t.Fatal("removing the last route abandoned an ambiguous stop")
	}
}

func TestStopNeverSentDoesNotLockOutLaterLogin(t *testing.T) {
	for i, check := range []bool{false, true} {
		t.Run(fmt.Sprint(check), func(t *testing.T) {
			port := 670 + i
			container := &failingStopContainer{fakeContainer: &fakeContainer{running: true}, attempted: make(chan struct{}), failure: rejectedStop{}}
			backend := startRosterBackend(t, serverAddr(port), `{"players":{"online":0}}`)
			config := managedRoute("bots.pmserver.test", port, serverAddr(port), container.fakeContainer, fmt.Sprint("mc-stop-never-sent-", check), 200*time.Millisecond)
			config.process = container
			config.Docker.CheckBackendPlayers = check
			startGateway(t, config)
			first := joinAs(t, "bots.pmserver.test", port, "First")
			time.Sleep(30 * time.Millisecond)
			first.Close()
			select {
			case <-container.attempted:
			case <-time.After(2 * time.Second):
				t.Fatal("idle stop was not attempted")
			}
			time.Sleep(10 * time.Millisecond)
			second := joinAs(t, "bots.pmserver.test", port, "Second")
			defer second.Close()
			deadline := time.Now().Add(100 * time.Millisecond)
			for time.Now().Before(deadline) {
				backend.mu.Lock()
				logins := backend.logins
				backend.mu.Unlock()
				if logins == 2 {
					return
				}
				time.Sleep(5 * time.Millisecond)
			}
			t.Fatal("login remained blocked after Docker rejected stop before sending it")
		})
	}
}

func TestAmbiguousStopRetriesWithoutForwardingNewLogins(t *testing.T) {
	container := &failingStopContainer{fakeContainer: &fakeContainer{running: true}, attempted: make(chan struct{}), failure: fmt.Errorf("stop response was lost")}
	backend := startRosterBackend(t, serverAddr(672), `{"players":{"online":0}}`)
	config := managedRoute("bots.pmserver.test", 672, serverAddr(672), container.fakeContainer, "mc-ambiguous-stop-retry", 200*time.Millisecond)
	config.process = container
	startGateway(t, config)
	first := joinAs(t, "bots.pmserver.test", 672, "First")
	time.Sleep(30 * time.Millisecond)
	first.Close()
	select {
	case <-container.attempted:
	case <-time.After(2 * time.Second):
		t.Fatal("idle stop was not attempted")
	}
	second := joinAs(t, "bots.pmserver.test", 672, "Second")
	defer second.Close()
	_ = second.SetReadDeadline(time.Now().Add(time.Second))
	packet, err := second.ReadPacket()
	if err != nil || packet.ID != 0 {
		t.Fatalf("missing retry disconnect: %v %v", packet, err)
	}
	if stops := waitForStops(container.fakeContainer, 1, time.Second); stops != 1 {
		t.Fatalf("ambiguous stop was never retried: %d completed stops", stops)
	}
	backend.mu.Lock()
	defer backend.mu.Unlock()
	if backend.logins != 1 {
		t.Fatalf("forwarded %d logins during ambiguous shutdown", backend.logins)
	}
}

type rosterBackend struct {
	mu      sync.Mutex
	reply   string
	queries int
	logins  int
	raw     []byte
}

func startRosterBackend(t *testing.T, addr, reply string) *rosterBackend {
	t.Helper()
	backend := &rosterBackend{reply: reply}
	listener, err := Listen(addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
				packet, err := conn.ReadPacket()
				if err != nil {
					return
				}
				hs, err := handshaking.UnmarshalServerBoundHandshake(packet)
				if err != nil {
					return
				}
				if !hs.IsStatusRequest() {
					backend.mu.Lock()
					backend.logins++
					backend.mu.Unlock()
					_, _ = io.Copy(io.Discard, conn)
					return
				}
				if _, err = conn.ReadPacket(); err != nil {
					return
				}
				backend.mu.Lock()
				response := backend.reply
				raw := append([]byte(nil), backend.raw...)
				backend.queries++
				backend.mu.Unlock()
				if raw != nil {
					_, _ = conn.Write(raw)
					return
				}
				_ = conn.WritePacket(status.ClientBoundResponse{JSONResponse: protocol.String(response)}.Marshal())
			}()
		}
	}()
	return backend
}

func (backend *rosterBackend) set(reply string) {
	backend.mu.Lock()
	defer backend.mu.Unlock()
	backend.reply = reply
}

func (backend *rosterBackend) count() int {
	backend.mu.Lock()
	defer backend.mu.Unlock()
	return backend.queries
}

func rosterRoute(t *testing.T, portEnd int, container *fakeContainer, name string, idle time.Duration) *ProxyConfig {
	t.Helper()
	config := managedRoute("bots.pmserver.test", portEnd, serverAddr(portEnd), container, name, idle)
	if err := json.Unmarshal([]byte(`{"checkBackendPlayers":true}`), &config.Docker); err != nil {
		t.Fatal(err)
	}
	return config
}

func TestRestartAdoptsRunningNativePlayersWithoutFrontendLogin(t *testing.T) {
	const idle = 160 * time.Millisecond
	container := &fakeContainer{running: true}
	backend := startRosterBackend(t, serverAddr(680), `{"players":{"online":1}}`)
	startGateway(t, rosterRoute(t, 680, container, "mc-restart-native", idle))
	time.Sleep(3 * idle)
	if backend.count() < 2 {
		t.Fatalf("restart did not monitor native players without a frontend login: %d queries", backend.count())
	}
	if _, stops := container.counts(); stops != 0 {
		t.Fatalf("restart stopped a native player: %d stops", stops)
	}
	backend.set(`{"players":{"online":0}}`)
	time.Sleep(idle / 2)
	if _, stops := container.counts(); stops != 0 {
		t.Fatalf("restart reused an earlier empty deadline: %d stops", stops)
	}
	if stops := waitForStops(container, 1, 4*idle); stops != 1 {
		t.Fatalf("restart did not stop after native logout and full idle interval: %d stops", stops)
	}
}

func TestRestartLeavesSleepingAndDefaultRoutesAlone(t *testing.T) {
	for i, check := range []bool{false, true} {
		t.Run(fmt.Sprint(check), func(t *testing.T) {
			port := 681 + i
			container := &fakeContainer{running: !check}
			backend := startRosterBackend(t, serverAddr(port), `{"players":{"online":0}}`)
			config := managedRoute("bots.pmserver.test", port, serverAddr(port), container, fmt.Sprint("mc-restart-untouched-", check), 80*time.Millisecond)
			config.Docker.CheckBackendPlayers = check
			startGateway(t, config)
			time.Sleep(300 * time.Millisecond)
			starts, stops := container.counts()
			if starts != 0 || stops != 0 || backend.count() != 0 {
				t.Fatalf("restart touched sleeping or default backend: starts=%d stops=%d queries=%d", starts, stops, backend.count())
			}
		})
	}
}

func TestInternalPlayersKeepBackendAwakeAndLogoutStartsFullIdleInterval(t *testing.T) {
	const idle = 240 * time.Millisecond
	container := &fakeContainer{running: true}
	backend := startRosterBackend(t, serverAddr(630), `{"players":{"online":2}}`)
	startGateway(t, rosterRoute(t, 630, container, "mc-internal-roster", idle))
	player := joinAs(t, "bots.pmserver.test", 630, "Wake")
	time.Sleep(60 * time.Millisecond)
	player.Close()
	time.Sleep(3 * idle)
	if _, stops := container.counts(); stops != 0 {
		t.Fatalf("stopped %d times with two internal players online", stops)
	}
	if backend.count() < 2 {
		t.Fatalf("backend presence was not monitored: %d queries", backend.count())
	}
	backend.set(`{"players":{"online":1}}`)
	time.Sleep(2 * idle)
	if _, stops := container.counts(); stops != 0 {
		t.Fatalf("stopped %d times with the other controller still online", stops)
	}
	backend.set(`{"players":{"online":0}}`)
	time.Sleep(idle / 2)
	if _, stops := container.counts(); stops != 0 {
		t.Fatalf("stopped before a full empty interval: %d stops", stops)
	}
	if stops := waitForStops(container, 1, 4*idle); stops != 1 {
		t.Fatalf("stops after idle logout = %d, want 1", stops)
	}
}

func TestUnknownBackendPresenceNeverMeansEmpty(t *testing.T) {
	for i, reply := range []string{`{}`, `{"players":null}`, `{"players":{"online":null}}`, `{"players":{"online":-1}}`, `{"players":{"online":1.5}}`, `{"players":{"online":"0"}}`} {
		t.Run(reply, func(t *testing.T) {
			port := 640 + i
			container := &fakeContainer{running: true}
			backend := startRosterBackend(t, serverAddr(port), reply)
			startGateway(t, rosterRoute(t, port, container, "mc-unknown-"+string(rune('a'+i)), 100*time.Millisecond))
			player := joinAs(t, "bots.pmserver.test", port, "Wake")
			time.Sleep(30 * time.Millisecond)
			player.Close()
			time.Sleep(300 * time.Millisecond)
			if _, stops := container.counts(); stops != 0 {
				t.Fatalf("unknown presence stopped backend %d times", stops)
			}
			backend.set(`{"players":{"online":0}}`)
			if stops := waitForStops(container, 1, 600*time.Millisecond); stops != 1 {
				t.Fatalf("valid empty presence failed to permit idle stop: %d", stops)
			}
		})
	}
}

func TestAliasesCannotDisagreeAboutBackendOccupancy(t *testing.T) {
	container := &fakeContainer{running: true}
	protected := rosterRoute(t, 660, container, "mc-policy-conflict", time.Second)
	ordinary := managedRoute("other.pmserver.test", 660, serverAddr(660), container, "mc-policy-conflict", time.Second)
	gateway := Gateway{}
	err := gateway.ListenAndServe(configsToProxies([]*ProxyConfig{protected, ordinary}))
	if err == nil {
		gateway.Close()
		t.Fatal("conflicting aliases were accepted")
	}
}

func TestBackendUncertaintyRestartsTheFullEmptyInterval(t *testing.T) {
	const idle = 240 * time.Millisecond
	container := &fakeContainer{running: true}
	backend := startRosterBackend(t, serverAddr(661), `{"players":{"online":0}}`)
	startGateway(t, rosterRoute(t, 661, container, "mc-roster-uncertainty", idle))
	player := joinAs(t, "bots.pmserver.test", 661, "Wake")
	time.Sleep(30 * time.Millisecond)
	player.Close()
	time.Sleep(idle / 3)
	backend.set(`{"players":null}`)
	time.Sleep(2 * idle)
	if _, stops := container.counts(); stops != 0 {
		t.Fatalf("uncertainty did not cancel the earlier empty interval: %d stops", stops)
	}
	backend.set(`{"players":{"online":0}}`)
	time.Sleep(idle / 2)
	if _, stops := container.counts(); stops != 0 {
		t.Fatalf("stopped without a new full idle interval: %d stops", stops)
	}
	if stops := waitForStops(container, 1, 3*idle); stops != 1 {
		t.Fatalf("stops after fresh empty interval = %d", stops)
	}
}

func TestOversizedBackendPacketDoesNotAllocateOrAuthorizeStop(t *testing.T) {
	container := &fakeContainer{running: true}
	backend := startRosterBackend(t, serverAddr(662), `{"players":{"online":0}}`)
	backend.mu.Lock()
	backend.raw = protocol.VarInt(1 << 30).Encode()
	backend.mu.Unlock()
	startGateway(t, rosterRoute(t, 662, container, "mc-oversized-status", 100*time.Millisecond))
	player := joinAs(t, "bots.pmserver.test", 662, "Wake")
	time.Sleep(30 * time.Millisecond)
	player.Close()
	time.Sleep(300 * time.Millisecond)
	if _, stops := container.counts(); stops != 0 {
		t.Fatalf("oversized response authorized %d stops", stops)
	}
	if backend.count() < 2 {
		t.Fatalf("bounded probe did not retry: %d", backend.count())
	}
}

type slowStopContainer struct {
	*fakeContainer
	began  chan struct{}
	finish chan struct{}
}

func (container *slowStopContainer) Stop() error {
	close(container.began)
	<-container.finish
	return container.fakeContainer.Stop()
}

func TestAdmissionAfterStopReservationGetsRetryWithoutBackendForwarding(t *testing.T) {
	container := &slowStopContainer{fakeContainer: &fakeContainer{running: true}, began: make(chan struct{}), finish: make(chan struct{})}
	t.Cleanup(func() {
		select {
		case <-container.finish:
		default:
			close(container.finish)
		}
	})
	backend := startRosterBackend(t, serverAddr(663), `{"players":{"online":0}}`)
	config := managedRoute("bots.pmserver.test", 663, serverAddr(663), container.fakeContainer, "mc-stopping-admission", 100*time.Millisecond)
	config.process = container
	startGateway(t, config)
	first := joinAs(t, "bots.pmserver.test", 663, "First")
	time.Sleep(30 * time.Millisecond)
	first.Close()
	select {
	case <-container.began:
	case <-time.After(2 * time.Second):
		t.Fatal("idle stop did not begin")
	}
	second := joinAs(t, "bots.pmserver.test", 663, "Second")
	defer second.Close()
	_ = second.SetReadDeadline(time.Now().Add(time.Second))
	packet, err := second.ReadPacket()
	if err != nil || packet.ID != 0 {
		t.Fatalf("missing bounded retry response: %v %v", packet, err)
	}
	backend.mu.Lock()
	logins := backend.logins
	backend.mu.Unlock()
	if logins != 1 {
		t.Fatalf("forwarded %d login(s) into a stopping backend, expected only the original", logins)
	}
	close(container.finish)
	if stops := waitForStops(container.fakeContainer, 1, time.Second); stops != 1 {
		t.Fatalf("stop did not finish: %d", stops)
	}
}
