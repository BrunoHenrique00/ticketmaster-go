package seats

import (
	"errors"
	"log"
	"sync"
	"time"
)

const confirmDBLatency = 5 * time.Second

type Seat struct {
	ID     int    `json:"id"`
	Status string `json:"status"` // "available", "reserved", "confirmed"
}

type SeatManager struct {
	seats []Seat
	mu    sync.Mutex
}

func NewSeatManager(total int) *SeatManager {
	seats := make([]Seat, total)
	for i := 0; i < total; i++ {
		seats[i] = Seat{ID: i + 1, Status: "available"}
	}
	return &SeatManager{seats: seats}
}

func (sm *SeatManager) Reserve() (*Seat, error) {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	for i := range sm.seats {
		if sm.seats[i].Status == "available" {
			sm.seats[i].Status = "reserved"
			return &sm.seats[i], nil
		}
	}
	return nil, ErrNoSeatsAvailable
}

func (sm *SeatManager) Confirm(seatID int) error {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	for i := range sm.seats {
		if sm.seats[i].ID == seatID {
			if sm.seats[i].Status != "reserved" {
				return ErrSeatNotReserved
			}

			// Simula uma transação no banco no trecho crítico de confirmação.
			// Enquanto este lock estiver ativo, outra confirmação do mesmo assento espera.
			time.Sleep(confirmDBLatency)

			sm.seats[i].Status = "confirmed"
			return nil
		}
	}
	log.Printf("tentou confirmar assento %d, mas não encontrado", seatID)
	return ErrSeatNotFound
}

func (sm *SeatManager) GetAllAvailableSeats() ([]Seat, error) {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	var availableSeats []Seat
	for i := range sm.seats {
		if sm.seats[i].Status == "available" {
			availableSeats = append(availableSeats, sm.seats[i])
		}
	}
	if len(availableSeats) == 0 {
		return nil, ErrNoSeatsAvailable
	}
	return availableSeats, nil
}

func (sm *SeatManager) GetAllSeats() []Seat {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	// return a copy to avoid races
	copySeats := make([]Seat, len(sm.seats))
	copy(copySeats, sm.seats)
	return copySeats
}

func (sm *SeatManager) GetAllConfirmedSeats() []Seat {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	var confirmedSeats []Seat
	for i := range sm.seats {
		if sm.seats[i].Status == "confirmed" {
			confirmedSeats = append(confirmedSeats, sm.seats[i])
		}
	}
	return confirmedSeats
}

// Release marks a previously reserved seat as available again.
func (sm *SeatManager) Release(seatID int) error {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	for i := range sm.seats {
		if sm.seats[i].ID == seatID {
			if sm.seats[i].Status != "reserved" {
				return ErrSeatNotReserved
			}
			sm.seats[i].Status = "available"
			return nil
		}
	}
	return ErrSeatNotFound
}

var (
	ErrNoSeatsAvailable = errors.New("no seats available")
	ErrSeatNotReserved  = errors.New("seat not reserved")
	ErrSeatNotFound     = errors.New("seat not found")
	ErrSeatNotAvailable = errors.New("seat not available")
)

// ReserveByID tenta reservar um assento específico pelo ID.
func (sm *SeatManager) ReserveByID(seatID int) (*Seat, error) {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	for i := range sm.seats {
		if sm.seats[i].ID == seatID {
			if sm.seats[i].Status != "available" {
				return nil, ErrSeatNotAvailable
			}
			sm.seats[i].Status = "reserved"
			return &sm.seats[i], nil
		}
	}

	return nil, ErrSeatNotFound
}
