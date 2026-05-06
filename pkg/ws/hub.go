package ws

import (
	"crypto/rand"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sync"

	"ticket-queue/internal/models"
	"ticket-queue/internal/queue"

	"github.com/gorilla/websocket"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true // em produção, validar a origem
	},
}

// client representa uma conexão WebSocket ativa
type client struct {
	conn   *websocket.Conn
	send   chan models.Event
	userID string // o token emitido pelo servidor
}

// Hub mantém todas as conexões ativas e distribui eventos
type Hub struct {
	mu      sync.RWMutex
	clients map[string]*client // token -> client
	q       *queue.Queue
}

func NewHub() *Hub {
	return &Hub{
		clients: make(map[string]*client),
	}
}

// SetQueue injeta a fila após a construção do Hub, resolvendo a inicialização circular.
func (h *Hub) SetQueue(q *queue.Queue) {
	h.q = q
}

// newToken gera um UUID v4 usando crypto/rand (sem dependências externas)
func newToken() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40 // versão 4
	b[8] = (b[8] & 0x3f) | 0x80 // variante RFC 4122
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:])
}

// Notify é a função passada para a Queue — entrega evento ao usuário certo
func (h *Hub) Notify(userID string, event models.Event) {
	h.mu.RLock()
	c, exists := h.clients[userID]
	h.mu.RUnlock()

	if !exists {
		return
	}

	defer func() {
		if r := recover(); r != nil {
			log.Printf("recuperado de panic ao enviar para %s: %v", userID, r)
		}
	}()

	select {
	case c.send <- event:
	default:
		log.Printf("canal cheio para token %s, descartando evento", userID)
	}
}

// ServeWS faz o upgrade HTTP → WebSocket, emite um token único e entra na fila
func (h *Hub) ServeWS(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("erro ao fazer upgrade WebSocket: %v", err)
		return
	}
	// get token from the web socket connection
	token := r.Header.Get("X-User-Token")
	// if the user is already in the queue, fetch their existing entry
	entry, err := h.q.Status(token)

	if token == "" || err != nil {
		token = newToken()
		log.Printf("gerado token %s para nova conexão WebSocket", token)
	}

	c := &client{
		conn:   conn,
		send:   make(chan models.Event, 10),
		userID: token,
	}

	h.mu.Lock()
	h.clients[token] = c
	h.mu.Unlock()

	if err != nil {
		// not in queue yet, join now
		entry, err = h.q.Join(token)
		if err != nil {
			log.Printf("erro ao entrar na fila para token %s: %v", token, err)
			conn.Close()
			h.mu.Lock()
			delete(h.clients, token)
			h.mu.Unlock()
			return
		}
	}

	log.Printf("token %s conectado — posição %d na fila", token, entry.Position)

	// inicia o pump de escrita antes de enviar a mensagem de boas-vindas
	go c.writePump()

	c.send <- models.Event{
		Type: "welcome",
		Payload: map[string]interface{}{
			"token":    token,
			"position": entry.Position,
			"status":   entry.Status,
		},
	}

	// readPump bloqueia; ao encerrar, apenas remove do hub (mantém entrada na fila)
	c.readPump(func() {
		h.mu.Lock()
		if cur, ok := h.clients[token]; ok && cur == c {
			delete(h.clients, token)
		}
		h.mu.Unlock()

		log.Printf("token %s desconectado; permanece na fila na posição atual", token)
	})
}

// writePump lê do canal interno e escreve no WebSocket
func (c *client) writePump() {
	defer c.conn.Close()

	for event := range c.send {
		data, err := json.Marshal(event)
		if err != nil {
			log.Printf("erro ao serializar evento: %v", err)
			continue
		}
		if err := c.conn.WriteMessage(websocket.TextMessage, data); err != nil {
			log.Printf("erro ao escrever WebSocket para %s: %v", c.userID, err)
			return
		}
	}
}

// readPump mantém a conexão viva, processa mensagens do cliente e detecta desconexão
func (c *client) readPump(onClose func()) {
	defer func() {
		onClose()
		close(c.send)
		c.conn.Close()
	}()

	for {
		_, _, err := c.conn.ReadMessage()
		if err != nil {
			break
		}
		// Mensagens do cliente são ignoradas neste protocolo;
		// todas as ações (ex: confirm) são feitas via REST.
	}
}
