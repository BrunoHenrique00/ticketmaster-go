package models

import "time"

// Status representa em qual etapa da fila o usuário está
type Status string

const (
	StatusWaiting   Status = "waiting"   // aguardando na fila
	StatusReserved  Status = "reserved"  // assento reservado, aguardando pagamento
	StatusBuying    Status = "buying"    // usuário está na etapa de pagamento/compra
	StatusConfirmed Status = "confirmed" // compra finalizada
	StatusExpired   Status = "expired"   // TTL estourou, perdeu a vez
)

// QueueEntry representa um usuário na fila
type QueueEntry struct {
	UserID    string    `json:"user_id"`
	SeatID    int       `json:"seat_id,omitempty"`
	Position  int       `json:"position"`
	Status    Status    `json:"status"`
	JoinedAt  time.Time `json:"joined_at"`
	ExpiresAt time.Time `json:"expires_at,omitempty"` // preenchido quando vira "reserved"
}

// Event é o que o servidor manda via WebSocket pro cliente
type Event struct {
	Type    string      `json:"type"`    // "position_update", "reserved", "expired", "confirmed"
	Payload interface{} `json:"payload"` // dados do evento
}

// PositionUpdate é o payload enviado quando a posição muda
type PositionUpdate struct {
	Position  int    `json:"position"`
	QueueSize int    `json:"queue_size"`
	Status    Status `json:"status"`
}
