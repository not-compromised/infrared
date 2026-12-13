package infrared

import (
	"fmt"
	"log"
	"time"

	"github.com/haveachin/infrared/callback"
	"github.com/haveachin/infrared/process"
)

type occupancyPolicy struct {
	container string
	backend   string
	idle      time.Duration
	check     bool
}

func (proxy *Proxy) occupancyPolicy() occupancyPolicy {
	proxy.Config.RLock()
	defer proxy.Config.RUnlock()
	return occupancyPolicy{proxy.Config.Docker.ContainerName, proxy.Config.ProxyTo,
		time.Duration(proxy.Config.Docker.Timeout) * time.Millisecond, proxy.Config.Docker.CheckBackendPlayers}
}

func (state *containerState) policy(fallback *Proxy) (occupancyPolicy, error) {
	policy := fallback.occupancyPolicy()
	for proxy := range state.routes {
		if candidate := proxy.occupancyPolicy(); candidate.check {
			policy = candidate
			break
		}
	}
	if !policy.check {
		return policy, nil
	}
	for proxy := range state.routes {
		if proxy.occupancyPolicy() != policy {
			return policy, fmt.Errorf("aliases disagree on backend occupancy or idle policy")
		}
	}
	return policy, nil
}

func (state *containerState) cancelTimer() {
	state.generation++
	if state.cancelTimeoutFunc != nil {
		state.cancelTimeoutFunc()
		state.cancelTimeoutFunc = nil
	}
}

func (proxy *Proxy) registerLifecycle() error {
	state := proxy.containerState()
	state.mu.Lock()
	defer state.mu.Unlock()
	already := state.routes[proxy]
	state.routes[proxy] = true
	policy, err := state.policy(proxy)
	if err != nil {
		if !already {
			delete(state.routes, proxy)
		}
		return err
	}
	state.cancelTimer()
	state.emptySince = time.Time{}
	if policy.check && policy.idle > 0 && len(state.players) == 0 && state.pending == 0 && !state.stopping {
		proxy.scheduleCheck(state, 0)
	}
	return nil
}

func (proxy *Proxy) unregisterLifecycle() {
	state := proxy.containerState()
	state.mu.Lock()
	delete(state.routes, proxy)
	monitoring := state.cancelTimeoutFunc != nil
	state.cancelTimer()
	state.emptySince = time.Time{}
	var remaining *Proxy
	for route := range state.routes {
		remaining = route
		break
	}
	state.mu.Unlock()
	if monitoring && remaining != nil {
		remaining.timeoutProcess()
	}
}

func (proxy *Proxy) reserveAdmission() (func(), bool) {
	state := proxy.containerState()
	state.mu.Lock()
	if state.stopping {
		state.mu.Unlock()
		return nil, false
	}
	state.pending++
	state.cancelTimer()
	state.emptySince = time.Time{}
	state.mu.Unlock()
	return func() {
		state.mu.Lock()
		state.pending--
		state.mu.Unlock()
		proxy.timeoutProcess()
	}, true
}

func probeInterval(idle time.Duration) time.Duration {
	if idle > 0 && idle < time.Minute {
		return idle / 4
	}
	return 15 * time.Second
}

func (proxy *Proxy) scheduleCheck(state *containerState, delay time.Duration) {
	state.cancelTimer()
	generation := state.generation
	timer := time.AfterFunc(delay, func() { proxy.checkIdle(state, generation) })
	state.cancelTimeoutFunc = func() { timer.Stop() }
}

func (proxy *Proxy) timeoutProcess() {
	if proxy.Process() == nil {
		return
	}
	state := proxy.containerState()
	state.mu.Lock()
	defer state.mu.Unlock()
	policy, err := state.policy(proxy)
	if policy.idle <= 0 || len(state.players) > 0 || state.pending > 0 || state.stopping || len(state.routes) == 0 {
		return
	}
	if state.cancelTimeoutFunc != nil {
		return
	}
	delay := policy.idle
	if policy.check || err != nil {
		delay = 0
	}
	proxy.scheduleCheck(state, delay)
}

func (proxy *Proxy) cancelProcessTimeout() {
	state := proxy.containerState()
	state.mu.Lock()
	defer state.mu.Unlock()
	state.cancelTimer()
	state.emptySince = time.Time{}
}

func (proxy *Proxy) checkIdle(state *containerState, generation uint64) {
	state.mu.Lock()
	if state.generation != generation || len(state.players) > 0 || state.pending > 0 || state.stopping || len(state.routes) == 0 {
		state.mu.Unlock()
		return
	}
	policy, err := state.policy(proxy)
	state.mu.Unlock()
	count := 0
	asleep := false
	if err == nil && policy.check {
		proc := proxy.Process()
		if proc == nil {
			err = fmt.Errorf("backend process is unavailable")
		} else {
			var running bool
			running, err = proc.IsRunning()
			asleep = err == nil && !running
			if err == nil && running {
				count, err = proxy.backendPlayers()
			}
		}
	}
	state.mu.Lock()
	current, currentErr := state.policy(proxy)
	if state.generation != generation || len(state.players) > 0 || state.pending > 0 || state.stopping || len(state.routes) == 0 {
		state.mu.Unlock()
		return
	}
	if currentErr != nil {
		err = currentErr
	}
	if current != policy {
		err = fmt.Errorf("backend occupancy policy changed during probe")
	}
	if asleep && err == nil {
		state.cancelTimer()
		state.emptySince = time.Time{}
		state.mu.Unlock()
		return
	}
	if err != nil || count > 0 {
		state.emptySince = time.Time{}
		if err != nil {
			log.Printf("[w] Unknown backend presence on %s; retaining backend: %v", proxy.UID(), err)
		}
		proxy.scheduleCheck(state, probeInterval(policy.idle))
		state.mu.Unlock()
		return
	}
	if policy.check {
		if state.emptySince.IsZero() {
			state.emptySince = time.Now()
		}
		remaining := policy.idle - time.Since(state.emptySince)
		if remaining > 0 {
			delay := probeInterval(policy.idle)
			if remaining < delay {
				delay = remaining
			}
			proxy.scheduleCheck(state, delay)
			state.mu.Unlock()
			return
		}
	}
	state.cancelTimer()
	state.stopping = true
	state.mu.Unlock()
	proc := proxy.Process()
	log.Printf("[i] Stopping idle container on %s", proxy.UID())
	proxy.logEvent(callback.ContainerStopEvent{ProxyUID: proxy.UID()})
	proxy.stopProcess(state, proc, false)
}

func (proxy *Proxy) stopProcess(state *containerState, proc process.Process, uncertain bool) {
	err := proc.Stop()
	if err != nil && process.StopWasNotSent(err) && !uncertain {
		log.Printf("[w] Stop was not sent on %s; reopening admission: %v", proxy.UID(), err)
		state.mu.Lock()
		state.stopping = false
		state.emptySince = time.Time{}
		var remaining *Proxy
		for route := range state.routes {
			remaining = route
			break
		}
		state.mu.Unlock()
		if remaining != nil {
			remaining.timeoutProcess()
		}
		return
	}
	if err != nil {
		log.Printf("[w] Stop is unconfirmed on %s: %v", proxy.UID(), err)
	}
	proxy.reconcileStop(state, proc)
}

func (proxy *Proxy) reconcileStop(state *containerState, proc process.Process) {
	running, err := proc.IsRunning()
	state.mu.Lock()
	defer state.mu.Unlock()
	if err == nil && !running {
		state.stopping = false
		state.emptySince = time.Time{}
		state.cancelTimer()
		return
	}
	log.Printf("[w] Waiting for confirmed container stop on %s", proxy.UID())
	policy, _ := state.policy(proxy)
	time.AfterFunc(probeInterval(policy.idle), func() {
		if err == nil && running {
			proxy.stopProcess(state, proc, true)
		} else {
			proxy.reconcileStop(state, proc)
		}
	})
}
