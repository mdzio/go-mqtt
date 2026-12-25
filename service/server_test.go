package service

import (
	"testing"

	"github.com/mdzio/go-mqtt/message"
	"github.com/mdzio/go-mqtt/sessions"
	"github.com/stretchr/testify/require"
)

// newTestService creates a minimal service that can be stopped without
// panicking, registered with the server's removeService callback.
func newTestService(svr *Server, id uint64) *service {
	in, err := newBuffer(1024)
	if err != nil {
		panic(err)
	}
	out, err := newBuffer(1024)
	if err != nil {
		panic(err)
	}
	return &service{
		id:     id,
		client: false,
		in:     in,
		out:    out,
		sess: &sessions.Session{
			Cmsg: message.NewConnectMessage(),
		},
		onStop: svr.removeService,
	}
}

func TestServerRemoveServiceOnStop(t *testing.T) {
	svr := &Server{}

	svc1 := newTestService(svr, 1)
	svc2 := newTestService(svr, 2)
	svc3 := newTestService(svr, 3)
	svr.svcs = []*service{svc1, svc2, svc3}
	require.Len(t, svr.svcs, 3)

	// Stopping the middle service must remove it from the list.
	svc2.stop()
	require.Len(t, svr.svcs, 2)
	require.NotContains(t, svr.svcs, svc2)
	require.Contains(t, svr.svcs, svc1)
	require.Contains(t, svr.svcs, svc3)

	// Stopping the remaining services must empty the list.
	svc1.stop()
	svc3.stop()
	require.Len(t, svr.svcs, 0)
}

func TestServerRemoveServiceUnknown(t *testing.T) {
	svr := &Server{}
	svc1 := newTestService(svr, 1)
	svr.svcs = []*service{svc1}

	// Removing a service that is not in the list must be a no-op.
	svr.removeService(newTestService(svr, 99))
	require.Len(t, svr.svcs, 1)
}

func TestServerStopAllEmptiesList(t *testing.T) {
	svr := &Server{}

	// Simulate the server shutdown path: iterate over a copy while stop()
	// removes each service from the original list.
	for i := uint64(1); i <= 5; i++ {
		svr.svcs = append(svr.svcs, newTestService(svr, i))
	}
	require.Len(t, svr.svcs, 5)

	svcs := append([]*service{}, svr.svcs...)
	for _, svc := range svcs {
		svc.stop()
	}
	require.Len(t, svr.svcs, 0)
}
