package broker

import (
	"log"

	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
)

// t3Config is what the T3 adapter has to know of the settings.
func t3Config(mf *mappings.MappingsFile) ipc.T3ConfigMsg {
	config := ipc.T3ConfigMsg{Op: ipc.OpT3Config}
	if settings := mf.AutoModeApprovalSettings(); settings.Enabled && settings.DenyOnTimeout() {
		config.ApprovalTimeoutSec = settings.WaitSeconds
	}
	return config
}

// sendT3Config tells a T3 thread's connection the settings as they are now. A reload can come while an earlier push
// is still on its way: each one looks anew, one after the other, so what the adapter gets last is what holds.
func (b *Broker) sendT3Config(stub *Stub) {
	conn, _ := stub.ConnValue().(*ipc.Conn)
	if conn == nil {
		return
	}
	stub.t3ConfigMu.Lock()
	defer stub.t3ConfigMu.Unlock()
	if err := conn.WriteJSON(t3Config(b.Mappings())); err != nil {
		log.Printf("t3 config for conn=%d: %v", stub.ConnID, err) // the connection is gone, and the next one gets it anew
	}
}
