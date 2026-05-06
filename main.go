package main

import (
	"log"
	"net/http"

	"ticket-queue/internal/handlers"
	"ticket-queue/internal/queue"
	"ticket-queue/internal/seats"
	"ticket-queue/pkg/ws"
)

func main() {
	// 1. cria o hub de WebSocket
	hub := ws.NewHub()
	// 2. cria o gerenciador de assentos e a fila, passando o hub como notificador
	const totalSeats = 5
	seatsManager := seats.NewSeatManager(totalSeats)
	q := queue.New(hub.Notify, seatsManager)
	defer q.Stop()
	// 3. injeta a fila no hub (resolve a inicialização circular)
	hub.SetQueue(q)

	// 4. cria os handlers HTTP
	h := handlers.New(q, seatsManager)

	// 5. registra as rotas
	mux := http.NewServeMux()

	// único endpoint REST: confirmar assento usando o token recebido no welcome
	mux.HandleFunc("/queue/confirm", h.Confirm)
	// selection endpoint removed: clients must call /queue/confirm with seat_id

	// servir client.html estaticamente para facilitar testes
	mux.HandleFunc("/client.html", func(w http.ResponseWriter, r *http.Request) {
		http.ServeFile(w, r, "client.html")
	})

	// rota WebSocket: ponto de entrada único — emite token e entra na fila automaticamente
	mux.HandleFunc("/ws", hub.ServeWS)

	// habilita CORS envolvendo o mux
	handler := corsMiddleware(mux)

	log.Println("servidor rodando em http://localhost:8080")
	log.Println("conecte via WebSocket em ws://localhost:8080/ws para entrar na fila")
	log.Fatal(http.ListenAndServe(":8080", handler))
}

// corsMiddleware adiciona headers CORS básicos e responde a preflight OPTIONS.
func corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")

		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}

		next.ServeHTTP(w, r)
	})
}
