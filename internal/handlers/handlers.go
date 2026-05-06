package handlers

import (
	"encoding/json"
	"net/http"

	"ticket-queue/internal/queue"
	"ticket-queue/internal/seats"
)

type Handler struct {
	queue *queue.Queue
	seats *seats.SeatManager
}

func New(q *queue.Queue, s *seats.SeatManager) *Handler {
	return &Handler{queue: q, seats: s}
}

// POST /queue/confirm  body: {"token": "<uuid emitido pelo servidor>", "seat_id": <opcional>}
func (h *Handler) Confirm(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Token  string `json:"token"`
		SeatID int    `json:"seat_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Token == "" {
		respond(w, http.StatusBadRequest, map[string]string{"error": "token é obrigatório"})
		return
	}

	if err := h.queue.Confirm(body.Token, body.SeatID); err != nil {
		respond(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	// The seat confirmation is handled by queue.Confirm.
	respond(w, http.StatusOK, map[string]string{"status": "confirmed"})
}

// selection endpoint removed: clients must call /confirm with seat_id

func respond(w http.ResponseWriter, status int, body interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(body)
}
