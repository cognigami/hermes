package controllerhttp

import (
	"hermes/internal/contracts"
	"net/http"
)

func (s *server) controlRoute(w http.ResponseWriter, r *http.Request, operator, worker bool) bool {
	operatorRoute := r.URL.Path == "/v1/control" || r.URL.Path == "/v1/lost-spool"
	workerRoute := r.URL.Path == "/v1/control/poll" || r.URL.Path == "/v1/control/ack" || r.URL.Path == "/v1/reconcile"
	if !operatorRoute && !workerRoute {
		return false
	}
	if (operatorRoute && !operator) || (workerRoute && !worker) {
		http.Error(w, "wrong role", 403)
		return true
	}
	var b []byte
	var e error
	switch r.URL.Path {
	case "/v1/control":
		var p contracts.ControlRequest
		if e = contracts.Decode(r.Body, &p); e == nil {
			b, e = s.controller.RequestControl(r.Context(), p)
		}
	case "/v1/lost-spool":
		var p contracts.LostSpoolResolution
		if e = contracts.Decode(r.Body, &p); e == nil {
			b, e = s.controller.ResolveLostSpool(r.Context(), p)
		}
	case "/v1/control/ack":
		var p contracts.ControlAck
		if e = contracts.Decode(r.Body, &p); e == nil {
			b, e = s.controller.AcknowledgeControl(r.Context(), p)
		}
	case "/v1/reconcile":
		var p contracts.ReconcileRequest
		if e = contracts.Decode(r.Body, &p); e == nil {
			b, e = s.controller.Reconcile(r.Context(), p)
		}
	case "/v1/control/poll":
		var p contracts.Receipt
		if e = contracts.Decode(r.Body, &p); e == nil {
			b, e = s.controller.PollControl(r.Context(), p)
		}
	}
	if e != nil {
		http.Error(w, e.Error(), 400)
	} else {
		w.Write(b)
	}
	return true
}
