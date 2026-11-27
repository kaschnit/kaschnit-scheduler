package quotaawarepreempt

import (
	"errors"
	"fmt"

	"github.com/kaschnit/kaschnit-scheduler/internal/queue"
	fwk "k8s.io/kube-scheduler/framework"
)

const stateKeyQueueSnapshot fwk.StateKey = PluginName + "QueueSnapshot"

var errReadState = errors.New("failed to read from cycleState")

var _ fwk.StateData = (*queueSnapshotState)(nil)

// queueSnapshotState is shared scheduling state related to quota usage.
type queueSnapshotState struct {
	QueueMgr *queue.Manager
}

// newQueueSnapshotState creates a snapshot of the queue manager.
func newQueueSnapshotState(queueMgr *queue.Manager) *queueSnapshotState {
	if queueMgr == nil {
		queueMgr = queue.NewManager()
	} else {
		queueMgr = queueMgr.Clone()
	}

	return &queueSnapshotState{
		QueueMgr: queueMgr,
	}
}

// Clone implements [fwk.StateData].
func (s *queueSnapshotState) Clone() fwk.StateData {
	return &queueSnapshotState{
		QueueMgr: s.QueueMgr.Clone(),
	}
}

// readQueueSnapshot reads the queue snapshot from the scheduling cycle state.
func readQueueSnapshot(cycleState fwk.CycleState) (*queueSnapshotState, error) {
	rawState, err := cycleState.Read(stateKeyQueueSnapshot)
	if err != nil {
		return nil, fmt.Errorf("%w: error reading %q: %w", errReadState, stateKeyQueueSnapshot, err)
	}

	state, ok := rawState.(*queueSnapshotState)
	if !ok {
		return nil, fmt.Errorf("%w: failed to convert state %+v to *queueSnapshotState", errReadState, rawState)
	}

	return state, nil
}

// writeQueueSnapshot writes the queue snapshot to the scheduling cycle state.
func writeQueueSnapshot(cycleState fwk.CycleState, data *queueSnapshotState) {
	cycleState.Write(stateKeyQueueSnapshot, data)
}
