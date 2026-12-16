package remote

import "github.com/LucasNobrega/mapreduce/internal/coordinator"

// handler is the type Serve registers with net/rpc: it has the three RPC
// methods and nothing else, so net/rpc exposes exactly those.
type handler struct {
	coordinator *coordinator.Coordinator
}

func (h *handler) RequestTask(_ struct{}, reply *coordinator.Assignment) error {
	*reply = h.coordinator.RequestTask()
	return nil
}

func (h *handler) ReportCompletion(done coordinator.Completion, _ *struct{}) error {
	return h.coordinator.ReportCompletion(done)
}

func (h *handler) ReportFailure(f coordinator.Failure, _ *struct{}) error {
	return h.coordinator.ReportFailure(f)
}
