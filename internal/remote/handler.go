package remote

import "github.com/LucasNobrega/mapreduce/internal/coordinator"

// handler is the type Serve registers with net/rpc: it has the three RPC
// methods and nothing else, so net/rpc exposes exactly those. Every call is
// checked against the job ID; a new worker's first request carries none, and
// its reply tells it the ID.
type handler struct {
	coordinator *coordinator.Coordinator
	jobID       string
}

// RequestTask's body is the asking worker's ID.
func (h *handler) RequestTask(req Envelope[string], reply *Envelope[coordinator.Assignment]) error {
	if req.JobID != "" && req.JobID != h.jobID {
		return errOtherJob(req.JobID, h.jobID)
	}
	*reply = Envelope[coordinator.Assignment]{JobID: h.jobID, Body: h.coordinator.RequestTask(req.Body)}
	return nil
}

func (h *handler) ReportCompletion(report Envelope[coordinator.Completion], _ *struct{}) error {
	if report.JobID != h.jobID {
		return errOtherJob(report.JobID, h.jobID)
	}
	return h.coordinator.ReportCompletion(report.Body)
}

func (h *handler) ReportFailure(report Envelope[coordinator.Failure], _ *struct{}) error {
	if report.JobID != h.jobID {
		return errOtherJob(report.JobID, h.jobID)
	}
	return h.coordinator.ReportFailure(report.Body)
}
