package serverplugin

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/rpcxio/libkv/store"
)

type fakeConsulRegisterStore struct {
	mu             sync.Mutex
	values         map[string][]byte
	putErr         error
	existsErrors   map[string]error
	deleteErrors   map[string]error
	closed         bool
	closeCalls     int
	blockOperation string
	blockKey       string
	blockStarted   chan struct{}
	blockRelease   chan struct{}
	blockUsed      bool
}

func newFakeConsulRegisterStore() *fakeConsulRegisterStore {
	return &fakeConsulRegisterStore{
		values:       make(map[string][]byte),
		existsErrors: make(map[string]error),
		deleteErrors: make(map[string]error),
	}
}

func (s *fakeConsulRegisterStore) Put(key string, value []byte, _ *store.WriteOptions) error {
	s.waitIfBlocked("Put", key)

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.putErr != nil {
		return s.putErr
	}
	s.values[key] = append([]byte(nil), value...)
	return nil
}

func (s *fakeConsulRegisterStore) Get(key string) (*store.KVPair, error) {
	s.waitIfBlocked("Get", key)

	s.mu.Lock()
	defer s.mu.Unlock()
	value, ok := s.values[key]
	if !ok {
		return nil, store.ErrKeyNotFound
	}
	return &store.KVPair{Key: key, Value: append([]byte(nil), value...)}, nil
}

func (s *fakeConsulRegisterStore) Delete(key string) error {
	s.waitIfBlocked("Delete", key)

	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.deleteErrors[key]; err != nil {
		return err
	}
	delete(s.values, key)
	return nil
}

func (s *fakeConsulRegisterStore) Exists(key string) (bool, error) {
	s.waitIfBlocked("Exists", key)

	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.existsErrors[key]; err != nil {
		return false, err
	}
	_, ok := s.values[key]
	return ok, nil
}

func (s *fakeConsulRegisterStore) Watch(string, <-chan struct{}) (<-chan *store.KVPair, error) {
	return nil, store.ErrCallNotSupported
}

func (s *fakeConsulRegisterStore) WatchTree(string, <-chan struct{}) (<-chan []*store.KVPair, error) {
	return nil, store.ErrCallNotSupported
}

func (s *fakeConsulRegisterStore) NewLock(string, *store.LockOptions) (store.Locker, error) {
	return nil, store.ErrCallNotSupported
}

func (s *fakeConsulRegisterStore) List(string) ([]*store.KVPair, error) {
	return nil, store.ErrCallNotSupported
}

func (s *fakeConsulRegisterStore) DeleteTree(string) error {
	return store.ErrCallNotSupported
}

func (s *fakeConsulRegisterStore) AtomicPut(string, []byte, *store.KVPair, *store.WriteOptions) (bool, *store.KVPair, error) {
	return false, nil, store.ErrCallNotSupported
}

func (s *fakeConsulRegisterStore) AtomicDelete(string, *store.KVPair) (bool, error) {
	return false, store.ErrCallNotSupported
}

func (s *fakeConsulRegisterStore) Close() {
	s.mu.Lock()
	s.closed = true
	s.closeCalls++
	s.mu.Unlock()
}

func (s *fakeConsulRegisterStore) setDeleteError(key string, err error) {
	s.mu.Lock()
	s.deleteErrors[key] = err
	s.mu.Unlock()
}

func (s *fakeConsulRegisterStore) setExistsError(key string, err error) {
	s.mu.Lock()
	s.existsErrors[key] = err
	s.mu.Unlock()
}

func (s *fakeConsulRegisterStore) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

func (s *fakeConsulRegisterStore) closeCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closeCalls
}

func (s *fakeConsulRegisterStore) waitIfBlocked(operation, key string) {
	s.mu.Lock()
	var started chan struct{}
	var release chan struct{}
	if operation == s.blockOperation && key == s.blockKey && !s.blockUsed {
		s.blockUsed = true
		started = s.blockStarted
		release = s.blockRelease
	}
	s.mu.Unlock()

	if started != nil {
		close(started)
		<-release
	}
}

func (s *fakeConsulRegisterStore) blockNext(operation, key string) (<-chan struct{}, func()) {
	s.mu.Lock()
	started := make(chan struct{})
	release := make(chan struct{})
	s.blockOperation = operation
	s.blockKey = key
	s.blockStarted = started
	s.blockRelease = release
	s.blockUsed = false
	s.mu.Unlock()

	var once sync.Once
	return started, func() {
		once.Do(func() {
			close(release)
		})
	}
}

func (s *fakeConsulRegisterStore) blockNextGet(key string) (<-chan struct{}, func()) {
	return s.blockNext("Get", key)
}

func (s *fakeConsulRegisterStore) blockNextPut(key string) (<-chan struct{}, func()) {
	return s.blockNext("Put", key)
}

func (s *fakeConsulRegisterStore) blockNextExists(key string) (<-chan struct{}, func()) {
	return s.blockNext("Exists", key)
}

func (s *fakeConsulRegisterStore) blockNextDelete(key string) (<-chan struct{}, func()) {
	return s.blockNext("Delete", key)
}

func (s *fakeConsulRegisterStore) hasValue(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.values[key]
	return ok
}

func consulCallWithin(t *testing.T, timeout time.Duration, fn func() error) error {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		done <- fn()
	}()
	select {
	case err := <-done:
		return err
	case <-time.After(timeout):
		t.Fatal("operation did not finish")
		return nil
	}
}

func consulCallWithTimeout(t *testing.T, fn func() error) error {
	t.Helper()
	return consulCallWithin(t, time.Second, fn)
}

func waitForConsulStopRequest(t *testing.T, p *ConsulRegisterPlugin) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if p.stopRequested.Load() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("Stop() did not publish its request")
}

func TestConsulRegisterPluginRejectsEmptyBasePath(t *testing.T) {
	tests := []struct {
		name string
		call func(*ConsulRegisterPlugin) error
	}{
		{name: "Start", call: func(p *ConsulRegisterPlugin) error { return p.Start() }},
		{name: "Stop", call: func(p *ConsulRegisterPlugin) error { return p.Stop() }},
		{name: "Register", call: func(p *ConsulRegisterPlugin) error { return p.Register("Arith", nil, "") }},
		{name: "RegisterFunction", call: func(p *ConsulRegisterPlugin) error { return p.RegisterFunction("Arith", "Mul", nil, "") }},
		{name: "Unregister", call: func(p *ConsulRegisterPlugin) error {
			p.Services = []string{"Arith"}
			return p.Unregister("Arith")
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := &ConsulRegisterPlugin{kv: newFakeConsulRegisterStore()}
			if err := tt.call(p); !errors.Is(err, errConsulBasePathEmpty) {
				t.Fatalf("error = %v, want %v", err, errConsulBasePathEmpty)
			}
		})
	}
}

func TestConsulRegisterPluginStopWithoutRefreshDoesNotBlock(t *testing.T) {
	fake := newFakeConsulRegisterStore()
	p := &ConsulRegisterPlugin{BasePath: "rpcx", ServiceAddress: "tcp@127.0.0.1:8972", kv: fake}
	if err := p.Start(); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	if err := consulCallWithTimeout(t, p.Stop); err != nil {
		t.Fatalf("Stop() error = %v", err)
	}
	if !fake.isClosed() {
		t.Fatal("Stop() did not close the store")
	}
}

func TestConsulRegisterPluginStopBeforeStartAndRepeatedStop(t *testing.T) {
	fake := newFakeConsulRegisterStore()
	p := &ConsulRegisterPlugin{BasePath: "rpcx", kv: fake}
	if err := consulCallWithTimeout(t, p.Stop); err != nil {
		t.Fatalf("first Stop() error = %v", err)
	}
	if err := consulCallWithTimeout(t, p.Stop); err != nil {
		t.Fatalf("second Stop() error = %v", err)
	}
}

func TestConsulRegisterPluginStartFailureThenStopIsSafe(t *testing.T) {
	startErr := errors.New("start failed")
	fake := newFakeConsulRegisterStore()
	fake.putErr = startErr
	p := &ConsulRegisterPlugin{BasePath: "rpcx", kv: fake}
	if err := p.Start(); !errors.Is(err, startErr) {
		t.Fatalf("Start() error = %v, want %v", err, startErr)
	}
	if err := consulCallWithTimeout(t, p.Stop); err != nil {
		t.Fatalf("Stop() error = %v", err)
	}
	if !fake.isClosed() {
		t.Fatal("failed Start() did not close the store")
	}
}

func TestConsulRegisterPluginStopRetriesFailedCleanup(t *testing.T) {
	fake := newFakeConsulRegisterStore()
	p := &ConsulRegisterPlugin{
		BasePath:       "rpcx",
		ServiceAddress: "tcp@127.0.0.1:8972",
		UpdateInterval: time.Hour,
		kv:             fake,
	}
	if err := p.Start(); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	for _, name := range []string{"Arith", "Greeter"} {
		if err := p.Register(name, nil, "state=active"); err != nil {
			t.Fatalf("Register(%q) error = %v", name, err)
		}
	}

	arithPath := "rpcx/Arith/tcp@127.0.0.1:8972"
	greeterPath := "rpcx/Greeter/tcp@127.0.0.1:8972"
	deleteErr := errors.New("delete Arith failed")
	existsErr := errors.New("check Greeter failed")
	fake.setDeleteError(arithPath, deleteErr)
	fake.setExistsError(greeterPath, existsErr)

	err := p.Stop()
	if !errors.Is(err, deleteErr) || !errors.Is(err, existsErr) {
		t.Fatalf("first Stop() error = %v, want both cleanup errors", err)
	}
	if fake.isClosed() {
		t.Fatal("first Stop() closed the store after cleanup failed")
	}
	if p.kv != fake {
		t.Fatal("first Stop() did not retain the store for a cleanup retry")
	}
	if !fake.hasValue(arithPath) || !fake.hasValue(greeterPath) {
		t.Fatal("first Stop() removed a node whose cleanup failed")
	}
	if err := p.Start(); !errors.Is(err, errConsulRegisterPluginStopped) {
		t.Fatalf("Start() after failed Stop error = %v, want %v", err, errConsulRegisterPluginStopped)
	}
	if err := p.Register("Other", nil, ""); !errors.Is(err, errConsulRegisterPluginStopped) {
		t.Fatalf("Register() after failed Stop error = %v, want %v", err, errConsulRegisterPluginStopped)
	}
	if err := p.Unregister("Arith"); err != nil {
		t.Fatalf("Unregister() after failed Stop error = %v, want nil", err)
	}

	fake.setDeleteError(arithPath, nil)
	fake.setExistsError(greeterPath, nil)
	if err := p.Stop(); err != nil {
		t.Fatalf("second Stop() error = %v", err)
	}
	if fake.hasValue(arithPath) || fake.hasValue(greeterPath) {
		t.Fatal("second Stop() did not remove all registered nodes")
	}
	if !fake.isClosed() {
		t.Fatal("second Stop() did not close the store after cleanup succeeded")
	}
	if p.kv != nil {
		t.Fatal("second Stop() retained the store after cleanup succeeded")
	}
	if err := p.Stop(); err != nil {
		t.Fatalf("third Stop() error = %v", err)
	}
}

func TestConsulRegisterPluginUnregisterReturnsDuringRequestedStop(t *testing.T) {
	tests := []struct {
		name               string
		updateInterval     time.Duration
		block              func(*fakeConsulRegisterStore, string) (<-chan struct{}, func())
		waitBeforeStopping bool
	}{
		{name: "refresh Get", updateInterval: time.Millisecond, block: (*fakeConsulRegisterStore).blockNextGet, waitBeforeStopping: true},
		{name: "cleanup Exists", block: (*fakeConsulRegisterStore).blockNextExists},
		{name: "cleanup Delete", block: (*fakeConsulRegisterStore).blockNextDelete},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := newFakeConsulRegisterStore()
			p := &ConsulRegisterPlugin{
				BasePath:       "rpcx",
				ServiceAddress: "tcp@127.0.0.1:8972",
				UpdateInterval: tt.updateInterval,
				kv:             fake,
			}
			if err := p.Start(); err != nil {
				t.Fatalf("Start() error = %v", err)
			}
			if err := p.Register("Arith", nil, "state=active"); err != nil {
				t.Fatalf("Register() error = %v", err)
			}

			nodePath := "rpcx/Arith/tcp@127.0.0.1:8972"
			blocked, release := tt.block(fake, nodePath)
			defer release()
			if tt.waitBeforeStopping {
				select {
				case <-blocked:
				case <-time.After(time.Second):
					t.Fatal("refresh did not reach the blocked store operation")
				}
			}

			stopDone := make(chan error, 1)
			go func() {
				stopDone <- p.Stop()
			}()
			if !tt.waitBeforeStopping {
				select {
				case <-blocked:
				case <-time.After(time.Second):
					t.Fatal("Stop() did not reach the blocked store operation")
				}
			}
			waitForConsulStopRequest(t, p)

			if err := consulCallWithin(t, 100*time.Millisecond, func() error { return p.Unregister("Arith") }); err != nil {
				t.Fatalf("Unregister() during Stop error = %v, want nil", err)
			}
			if err := consulCallWithin(t, 100*time.Millisecond, p.Start); !errors.Is(err, errConsulRegisterPluginStopped) {
				t.Fatalf("Start() during Stop error = %v, want %v", err, errConsulRegisterPluginStopped)
			}
			if err := consulCallWithin(t, 100*time.Millisecond, func() error {
				return p.Register("Other", nil, "state=active")
			}); !errors.Is(err, errConsulRegisterPluginStopped) {
				t.Fatalf("Register() during Stop error = %v, want %v", err, errConsulRegisterPluginStopped)
			}

			release()
			select {
			case err := <-stopDone:
				if err != nil {
					t.Fatalf("Stop() error = %v", err)
				}
			case <-time.After(time.Second):
				t.Fatal("Stop() did not finish after the store operation was released")
			}
			if fake.hasValue(nodePath) {
				t.Fatal("Stop() did not remove the registered node")
			}
			if !fake.isClosed() {
				t.Fatal("Stop() did not close the store")
			}
		})
	}
}

func TestConsulRegisterPluginConcurrentStopClosesOnce(t *testing.T) {
	fake := newFakeConsulRegisterStore()
	p := &ConsulRegisterPlugin{
		BasePath:       "rpcx",
		ServiceAddress: "tcp@127.0.0.1:8972",
		kv:             fake,
	}
	if err := p.Start(); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	if err := p.Register("Arith", nil, "state=active"); err != nil {
		t.Fatalf("Register() error = %v", err)
	}

	nodePath := "rpcx/Arith/tcp@127.0.0.1:8972"
	blocked, release := fake.blockNextExists(nodePath)
	defer release()
	stopDone := make(chan error, 2)
	go func() { stopDone <- p.Stop() }()
	select {
	case <-blocked:
	case <-time.After(time.Second):
		t.Fatal("first Stop() did not reach the blocked Exists")
	}
	go func() { stopDone <- p.Stop() }()
	select {
	case err := <-stopDone:
		t.Fatalf("Stop() returned before the blocked cleanup was released: %v", err)
	case <-time.After(20 * time.Millisecond):
	}

	release()
	for i := 0; i < 2; i++ {
		select {
		case err := <-stopDone:
			if err != nil {
				t.Fatalf("Stop() error = %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("concurrent Stop() did not finish")
		}
	}
	if got := fake.closeCount(); got != 1 {
		t.Fatalf("store Close() calls = %d, want 1", got)
	}
}

func TestConsulRegisterPluginStopTimeoutIsBoundedAndRetryable(t *testing.T) {
	tests := []struct {
		name           string
		updateInterval time.Duration
		block          func(*fakeConsulRegisterStore, string) (<-chan struct{}, func())
		waitForBlock   bool
	}{
		{name: "refresh shutdown", updateInterval: time.Millisecond, block: (*fakeConsulRegisterStore).blockNextGet, waitForBlock: true},
		{name: "cleanup exists", block: (*fakeConsulRegisterStore).blockNextExists},
		{name: "cleanup delete", block: (*fakeConsulRegisterStore).blockNextDelete},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := newFakeConsulRegisterStore()
			p := &ConsulRegisterPlugin{
				BasePath:       "rpcx",
				ServiceAddress: "tcp@127.0.0.1:8972",
				UpdateInterval: tt.updateInterval,
				StopTimeout:    25 * time.Millisecond,
				kv:             fake,
			}
			if err := p.Start(); err != nil {
				t.Fatalf("Start() error = %v", err)
			}
			if err := p.Register("Arith", nil, "state=active"); err != nil {
				t.Fatalf("Register() error = %v", err)
			}

			nodePath := "rpcx/Arith/tcp@127.0.0.1:8972"
			blocked, release := tt.block(fake, nodePath)
			defer release()
			if tt.waitForBlock {
				select {
				case <-blocked:
				case <-time.After(time.Second):
					t.Fatal("refresh did not reach the blocked store operation")
				}
			}

			start := time.Now()
			err := p.Stop()
			if !errors.Is(err, ErrConsulRegisterPluginStopTimeout) {
				t.Fatalf("Stop() error = %v, want %v", err, ErrConsulRegisterPluginStopTimeout)
			}
			if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
				t.Fatalf("Stop() exceeded its budget: %v", elapsed)
			}
			if !tt.waitForBlock {
				select {
				case <-blocked:
				case <-time.After(time.Second):
					t.Fatal("cleanup did not reach the blocked store operation")
				}
			}
			if fake.isClosed() {
				t.Fatal("timed-out cleanup closed the store before it completed")
			}

			release()
			if err := consulCallWithin(t, time.Second, p.Stop); err != nil {
				t.Fatalf("Stop() retry error = %v", err)
			}
			if !fake.isClosed() {
				t.Fatal("completed cleanup did not close the store")
			}
		})
	}
}

func TestConsulRegisterPluginStopBudgetIncludesLifecycleContention(t *testing.T) {
	tests := []struct {
		name      string
		prepare   func(*testing.T, *ConsulRegisterPlugin)
		block     func(*fakeConsulRegisterStore, string) (<-chan struct{}, func())
		operation func(*ConsulRegisterPlugin) error
	}{
		{
			name:      "register put",
			block:     (*fakeConsulRegisterStore).blockNextPut,
			operation: func(p *ConsulRegisterPlugin) error { return p.Register("Arith", nil, "state=active") },
		},
		{
			name: "unregister delete",
			prepare: func(t *testing.T, p *ConsulRegisterPlugin) {
				t.Helper()
				if err := p.Register("Arith", nil, "state=active"); err != nil {
					t.Fatalf("Register() error = %v", err)
				}
			},
			block:     (*fakeConsulRegisterStore).blockNextDelete,
			operation: func(p *ConsulRegisterPlugin) error { return p.Unregister("Arith") },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := newFakeConsulRegisterStore()
			p := &ConsulRegisterPlugin{
				BasePath:       "rpcx",
				ServiceAddress: "tcp@127.0.0.1:8972",
				StopTimeout:    25 * time.Millisecond,
				kv:             fake,
			}
			if err := p.Start(); err != nil {
				t.Fatalf("Start() error = %v", err)
			}
			if tt.prepare != nil {
				tt.prepare(t, p)
			}

			nodePath := "rpcx/Arith/tcp@127.0.0.1:8972"
			blocked, release := tt.block(fake, nodePath)
			defer release()
			operationDone := make(chan error, 1)
			go func() { operationDone <- tt.operation(p) }()
			select {
			case <-blocked:
			case <-time.After(time.Second):
				t.Fatal("lifecycle operation did not reach the blocked store call")
			}

			start := time.Now()
			err := p.Stop()
			if !errors.Is(err, ErrConsulRegisterPluginStopTimeout) {
				t.Fatalf("Stop() error = %v, want %v", err, ErrConsulRegisterPluginStopTimeout)
			}
			if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
				t.Fatalf("Stop() lifecycle-lock wait exceeded its budget: %v", elapsed)
			}

			release()
			select {
			case err := <-operationDone:
				if err != nil {
					t.Fatalf("blocked lifecycle operation error = %v", err)
				}
			case <-time.After(time.Second):
				t.Fatal("blocked lifecycle operation did not finish")
			}
			if err := consulCallWithin(t, time.Second, p.Stop); err != nil {
				t.Fatalf("Stop() retry error = %v", err)
			}
			if !fake.isClosed() {
				t.Fatal("Stop() retry did not close the store")
			}
		})
	}
}

func TestConsulRegisterPluginConcurrentRegisterAndRefresh(t *testing.T) {
	fake := newFakeConsulRegisterStore()
	p := &ConsulRegisterPlugin{
		BasePath:       "rpcx",
		ServiceAddress: "tcp@127.0.0.1:8972",
		UpdateInterval: time.Millisecond,
		kv:             fake,
	}
	if err := p.Start(); err != nil {
		t.Fatalf("Start() error = %v", err)
	}

	errCh := make(chan error, 40)
	var wg sync.WaitGroup
	for worker := 0; worker < 4; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for service := 0; service < 10; service++ {
				name := fmt.Sprintf("service-%d-%d", worker, service)
				if err := p.Register(name, nil, "state=active"); err != nil {
					errCh <- err
				}
			}
		}(worker)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Errorf("Register() error = %v", err)
	}
	time.Sleep(5 * time.Millisecond)
	if err := p.Stop(); err != nil {
		t.Fatalf("Stop() error = %v", err)
	}
}

func TestConsulRegisterPluginUnregisterWinsAgainstInFlightRefresh(t *testing.T) {
	fake := newFakeConsulRegisterStore()
	p := &ConsulRegisterPlugin{
		BasePath:       "rpcx",
		ServiceAddress: "tcp@127.0.0.1:8972",
		UpdateInterval: time.Millisecond,
		kv:             fake,
	}
	if err := p.Start(); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	defer func() {
		if err := p.Stop(); err != nil {
			t.Errorf("Stop() error = %v", err)
		}
	}()
	if err := p.Register("Arith", nil, "state=active"); err != nil {
		t.Fatalf("Register() error = %v", err)
	}

	nodePath := "rpcx/Arith/tcp@127.0.0.1:8972"
	refreshStarted, releaseRefresh := fake.blockNextGet(nodePath)
	defer releaseRefresh()
	select {
	case <-refreshStarted:
	case <-time.After(time.Second):
		t.Fatal("refresh did not reach the blocked Get")
	}

	unregisterDone := make(chan error, 1)
	go func() {
		unregisterDone <- p.Unregister("Arith")
	}()
	select {
	case err := <-unregisterDone:
		t.Fatalf("Unregister() returned before the in-flight refresh completed: %v", err)
	case <-time.After(20 * time.Millisecond):
	}

	releaseRefresh()
	select {
	case err := <-unregisterDone:
		if err != nil {
			t.Fatalf("Unregister() error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Unregister() did not finish")
	}

	time.Sleep(5 * time.Millisecond)
	if fake.hasValue(nodePath) {
		t.Fatal("refresh recreated the service after Unregister() returned")
	}
}
