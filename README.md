# Ticket Queue

A small Go application that simulates a real-time ticket queue with WebSocket updates, seat reservation, and confirmation through a REST endpoint.

## Features

- Real-time queue entry over WebSocket
- Automatic queue position updates
- Seat offers with reservation TTL
- Seat confirmation through a REST endpoint
- Automatic expiration of unconfirmed reservations
- Simple browser client for testing

## How It Works

1. A client connects to the WebSocket endpoint at `/ws`.
2. The server generates a token and sends a `welcome` event with the user's queue position.
3. When the user reaches the front of the queue, the server sends an `offer` event with the available seat IDs.
4. The client selects a seat and confirms it with `POST /queue/confirm`.
5. If confirmation is not completed within the TTL, the reservation expires automatically.

## Tech Stack

- Go 1.22
- [gorilla/websocket](https://github.com/gorilla/websocket)

## Prerequisites

- Go 1.22 or newer

## Running the Project

```bash
go mod tidy
go run .
```

The server starts at:

```bash
http://localhost:8080
```

## Test Client

Open the built-in client in your browser:

```bash
http://localhost:8080/client.html
```

Use it to connect to the WebSocket, receive your token, choose a seat, and confirm your reservation.

## API

### WebSocket

#### `GET /ws`

Creates a WebSocket connection and automatically joins the queue.

Optional request header:

- `X-User-Token`: reuses an existing queue token if present

#### WebSocket Events

- `welcome`
- `position_update`
- `offer`
- `reserved`
- `expired`
- `offer_expired`
- `someone_confirmed`
- `sold_out`

### Confirm Reservation

#### `POST /queue/confirm`

Confirms the reservation for a token, optionally sending the seat ID selected by the client.

Request body:

```json
{
  "token": "user-token-here",
  "seat_id": 1
}
```

Response on success:

```json
{
  "status": "confirmed"
}
```

## Project Structure

```text
main.go
internal/
  handlers/
  models/
  queue/
  seats/
pkg/
  ws/
client.html
```

## Configuration Notes

- The server runs on port `8080`
- The queue currently uses `5` seats
- Reservation TTL is `5 minutes`
- The queue advances every `5 seconds`
- Seat confirmation is processed by `3` workers
