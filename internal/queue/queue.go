package queue

import (
	"fmt"
	"log"
	"sync"
	"time"

	"ticket-queue/internal/models"
	"ticket-queue/internal/seats"
)

const (
	ReservationTTL = 5 * time.Minute // tempo para pagar após reservar assento
	WorkerCount    = 3               // quantos workers processam a fila simultaneamente
	TickInterval   = 5 * time.Second // intervalo para avançar a fila
)

// NotifyFunc é chamada sempre que o status de um usuário muda
// os handlers de WebSocket vão registrar funções aqui
type NotifyFunc func(userID string, event models.Event)

// Queue gerencia toda a lógica da fila
type Queue struct {
	mu       sync.RWMutex
	entries  []*models.QueueEntry          // fila ordenada por posição
	byUserID map[string]*models.QueueEntry // acesso rápido por userID

	jobs   chan string   // canal de userIDs prontos para reservar assento
	done   chan struct{} // sinal para parar os workers
	notify NotifyFunc    // callback para notificar via WebSocket

	seatsManager *seats.SeatManager // referência para gerenciar assentos
	totalSeats   int
}

func New(notify NotifyFunc, seatsManager *seats.SeatManager) *Queue {
	q := &Queue{
		entries:      make([]*models.QueueEntry, 0),
		byUserID:     make(map[string]*models.QueueEntry),
		jobs:         make(chan string, 100),
		done:         make(chan struct{}),
		notify:       notify,
		seatsManager: seatsManager,
	}
	q.totalSeats = len(seatsManager.GetAllSeats())

	// sobe os workers que processam a fila
	for i := 0; i < WorkerCount; i++ {
		go q.worker(i + 1)
	}

	// goroutine que avança a fila periodicamente
	go q.tick()

	return q
}

// Join coloca um usuário na fila e retorna sua posição inicial
func (q *Queue) Join(userID string) (*models.QueueEntry, error) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if _, exists := q.byUserID[userID]; exists {
		return nil, fmt.Errorf("usuário %s já está na fila", userID)
	}

	entry := &models.QueueEntry{
		UserID:   userID,
		Position: len(q.entries) + 1,
		Status:   models.StatusWaiting,
		JoinedAt: time.Now(),
	}

	q.entries = append(q.entries, entry)
	q.byUserID[userID] = entry

	return entry, nil
}

// Status retorna a situação atual de um usuário na fila
func (q *Queue) Status(userID string) (*models.QueueEntry, error) {
	q.mu.RLock()
	defer q.mu.RUnlock()

	entry, exists := q.byUserID[userID]
	if !exists {
		return nil, fmt.Errorf("usuário %s não encontrado na fila", userID)
	}

	return entry, nil
}

// Confirm finaliza a compra de um usuário que estava em "reserved".
// seatID pode ser 0 (nenhum) ou o id do assento que o cliente escolheu.
func (q *Queue) Confirm(userID string, seatID int) error {
	q.mu.Lock()
	entry, exists := q.byUserID[userID]
	if !exists {
		q.mu.Unlock()
		return fmt.Errorf("usuário %s não encontrado", userID)
	}

	if entry.Status != models.StatusReserved {
		q.mu.Unlock()
		return fmt.Errorf("usuário %s não está com assento reservado (status: %s)", userID, entry.Status)
	}

	if time.Now().After(entry.ExpiresAt) {
		entry.Status = models.StatusExpired
		if entry.SeatID != 0 {
			_ = q.seatsManager.Release(entry.SeatID)
			entry.SeatID = 0
		}
		q.mu.Unlock()
		return fmt.Errorf("reserva expirada para usuário %s", userID)
	}

	// se o cliente enviou um seatID e ainda não há assento atribuído,
	// tente reservar esse assento para o usuário (se estiver disponível)
	if entry.SeatID == 0 && seatID != 0 {
		q.mu.Unlock()
		seat, err := q.seatsManager.ReserveByID(seatID)
		if err != nil {
			return err
		}
		// associar o assento reservado à entrada
		q.mu.Lock()
		// re-check entry existence/status/expiration
		entry, exists = q.byUserID[userID]
		if !exists || entry.Status != models.StatusReserved || time.Now().After(entry.ExpiresAt) {
			// se a entrada não está mais válida, libera o assento e retorna erro
			_ = q.seatsManager.Release(seat.ID)
			if exists && time.Now().After(entry.ExpiresAt) {
				entry.Status = models.StatusExpired
			}
			q.mu.Unlock()
			return fmt.Errorf("não foi possível associar assento ao usuário %s", userID)
		}
		entry.SeatID = seat.ID
		q.mu.Unlock()
	}

	// confirme o assento com SeatManager
	if err := q.seatsManager.Confirm(entry.SeatID); err != nil {
		return err
	}

	// marca como confirmado
	q.mu.Lock()
	entry.Status = models.StatusConfirmed

	// Notifica todos os usuários que estão em "reserved":
	// trocamos o status para "buying" e informamos apenas o `seat_id`
	// para que o cliente remova o assento da lista. Não enviamos mensagens de texto.
	for _, e := range q.entries {
		if e.Status == models.StatusReserved {
			// não notificar quem confirmou
			if e.UserID == entry.UserID {
				continue
			}
			e.Status = models.StatusBuying
			q.notify(e.UserID, models.Event{
				Type: "someone_confirmed",
				Payload: map[string]interface{}{
					"seat_id": entry.SeatID,
				},
			})
		}
	}

	q.mu.Unlock()
	return nil
}

// Size retorna o tamanho atual da fila (só quem está waiting)
func (q *Queue) Size() int {
	q.mu.RLock()
	defer q.mu.RUnlock()

	count := 0
	for _, e := range q.entries {
		if e.Status == models.StatusWaiting {
			count++
		}
	}
	return count
}

// tick avança a fila periodicamente, enviando os primeiros usuários para os workers
func (q *Queue) tick() {
	ticker := time.NewTicker(TickInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			q.mu.RLock()
			confirmed := len(q.seatsManager.GetAllConfirmedSeats())
			total := len(q.seatsManager.GetAllSeats())
			q.mu.RUnlock()
			// se não estiver esgotado, avança a fila e atualiza posições
			if confirmed != total {
				q.advanceQueue()
				q.checkExpiredReservations()
				q.broadcastPositions()
			} else {
				q.notifyAll(models.Event{
					Type: "sold_out",
					Payload: map[string]interface{}{
						"message": "Ingressos esgotados!",
					},
				})
			}

		case <-q.done:
			return
		}
	}
}

// advanceQueue pega os próximos usuários da fila e manda pro canal de jobs
func (q *Queue) advanceQueue() {
	q.mu.RLock()
	defer q.mu.RUnlock()

	// check available seats via SeatManager
	available := 0
	if q.seatsManager != nil {
		if seats, err := q.seatsManager.GetAllAvailableSeats(); err == nil {
			available = len(seats)
		} else {
			available = 0
		}
	} else {
		available = q.totalSeats
	}

	if available == 0 {
		return
	}

	for _, entry := range q.entries {
		if available == 0 {
			break
		}
		if entry.Status != models.StatusWaiting {
			continue
		}

		// manda pro worker de forma não-bloqueante
		select {
		case q.jobs <- entry.UserID:
			available--
		default:
			// canal cheio, tenta no próximo tick
		}
	}
}

func (q *Queue) notifyAll(event models.Event) {
	q.mu.RLock()
	defer q.mu.RUnlock()
	for _, entry := range q.entries {
		q.notify(entry.UserID, event)
	}
}

// worker processa jobs: reserva o assento e inicia o TTL
func (q *Queue) worker(id int) {
	for {
		select {
		case userID := <-q.jobs:
			// apenas oferecer o assento para o usuário escolher;
			// a reserva só será feita quando o cliente enviar a seleção
			q.offerSeat(userID)

		case <-q.done:
			return
		}
	}
}

// offerSeat envia uma oferta de assentos disponíveis ao usuário.
// Agora o cliente deve chamar /confirm com `seat_id` para reservar+confirmar.
func (q *Queue) offerSeat(userID string) {
	q.mu.Lock()
	entry, exists := q.byUserID[userID]
	if !exists || entry.Status != models.StatusWaiting {
		q.mu.Unlock()
		return
	}
	// marca como "reserved" para que o front saiba que o usuário
	// pode escolher um assento (a reserva efetiva ocorre em /confirm)
	entry.Status = models.StatusReserved
	entry.ExpiresAt = time.Now().Add(ReservationTTL)
	q.mu.Unlock()

	// pega assentos disponíveis
	seatsList, err := q.seatsManager.GetAllAvailableSeats()
	if err != nil || len(seatsList) == 0 {
		return
	}

	var ids []int
	for _, s := range seatsList {
		ids = append(ids, s.ID)
	}

	// envia oferta com lista de ids e TTL
	q.notify(userID, models.Event{
		Type: "offer",
		Payload: map[string]interface{}{
			"seats":   ids,
			"ttl":     int(ReservationTTL.Seconds()),
			"message": "Escolha um assento para reservar dentro do TTL",
		},
	})

	// agenda expiração: se não confirmar dentro do TTL, expira e libera assento (se houver)
	go func() {
		t := time.NewTimer(ReservationTTL)
		defer t.Stop()
		<-t.C

		q.mu.Lock()
		defer q.mu.Unlock()
		if e, ok := q.byUserID[userID]; ok && e.Status == models.StatusReserved {
			e.Status = models.StatusExpired
			if e.SeatID != 0 {
				_ = q.seatsManager.Release(e.SeatID)
				e.SeatID = 0
			}
			q.notify(userID, models.Event{Type: "offer_expired", Payload: map[string]interface{}{"message": "Oferta expirada."}})
		}
	}()
}

// reserveSeat muda o status para "reserved" e agenda expiração
func (q *Queue) reserveSeat(userID string) {
	q.mu.Lock()

	entry, exists := q.byUserID[userID]
	if !exists || entry.Status != models.StatusWaiting {
		q.mu.Unlock()
		return
	}

	// try to reserve a seat from the SeatManager
	q.mu.Unlock()

	seat, err := q.seatsManager.Reserve()
	if err != nil {
		// no seats available right now
		return
	}

	q.mu.Lock()
	// ensure entry still waiting
	if entry.Status != models.StatusWaiting {
		// release the seat we just reserved
		_ = q.seatsManager.Release(seat.ID)
		q.mu.Unlock()
		return
	}

	entry.Status = models.StatusReserved
	entry.ExpiresAt = time.Now().Add(ReservationTTL)
	entry.SeatID = seat.ID
	q.mu.Unlock()

	// notifica o usuário via WebSocket
	q.notify(userID, models.Event{
		Type: "reserved",
		Payload: map[string]interface{}{
			"expires_at": entry.ExpiresAt,
			"seat_id":    entry.SeatID,
			"message":    fmt.Sprintf("Assento reservado! Você tem %s para confirmar.", ReservationTTL.String()),
		},
	})

	// goroutine que expira automaticamente se não confirmar no tempo
	go func() {
		timer := time.NewTimer(ReservationTTL)
		defer timer.Stop()

		<-timer.C

		q.mu.Lock()
		defer q.mu.Unlock()

		// só expira se ainda estiver "reserved" (não confirmou)
		if entry.Status == models.StatusReserved {
			entry.Status = models.StatusExpired

			// release the seat
			if entry.SeatID != 0 {
				_ = q.seatsManager.Release(entry.SeatID)
				entry.SeatID = 0
			}

			q.notify(userID, models.Event{
				Type:    "expired",
				Payload: map[string]interface{}{"message": "Tempo esgotado. Sua reserva foi cancelada."},
			})
		}
	}()
}

// checkExpiredReservations limpa entradas expiradas e recalcula posições
func (q *Queue) checkExpiredReservations() {
	q.mu.Lock()
	defer q.mu.Unlock()

	active := make([]*models.QueueEntry, 0)
	pos := 1

	for _, entry := range q.entries {
		if entry.Status == models.StatusExpired {
			// release seat if still assigned
			if entry.SeatID != 0 {
				_ = q.seatsManager.Release(entry.SeatID)
				entry.SeatID = 0
			}
			delete(q.byUserID, entry.UserID) // libera memória
			continue
		}
		if entry.Status == models.StatusWaiting {
			entry.Position = pos
			pos++
		}
		active = append(active, entry)
	}

	q.entries = active
}

// broadcastPositions notifica todos os que estão "waiting" com sua posição atual
func (q *Queue) broadcastPositions() {
	q.mu.RLock()
	defer q.mu.RUnlock()

	queueSize := 0
	for _, e := range q.entries {
		if e.Status == models.StatusWaiting {
			queueSize++
		}
	}

	for _, entry := range q.entries {
		log.Printf("notificando token %s: posição %d, status %s", entry.UserID, entry.Position, entry.Status)
		if entry.Status != models.StatusWaiting {
			continue
		}

		q.notify(entry.UserID, models.Event{
			Type: "position_update",
			Payload: models.PositionUpdate{
				Position:  entry.Position,
				QueueSize: queueSize,
				Status:    entry.Status,
			},
		})
	}
}

// Leave remove um usuário da fila (chamado ao desconectar do WebSocket)
func (q *Queue) Leave(userID string) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	entry, exists := q.byUserID[userID]
	if !exists {
		return fmt.Errorf("usuário %s não encontrado na fila", userID)
	}

	// libera assento se estava reservado
	if entry.Status == models.StatusReserved {
		if entry.SeatID != 0 {
			_ = q.seatsManager.Release(entry.SeatID)
			entry.SeatID = 0
		}
	}

	// remove do mapa e da slice, renumerando posições
	delete(q.byUserID, userID)

	active := make([]*models.QueueEntry, 0, len(q.entries)-1)
	pos := 1
	for _, e := range q.entries {
		if e.UserID == userID {
			continue
		}
		if e.Status == models.StatusWaiting {
			e.Position = pos
			pos++
		}
		active = append(active, e)
	}
	q.entries = active

	return nil
}

// Stop encerra os workers e o ticker
func (q *Queue) Stop() {
	close(q.done)
}
