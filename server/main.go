package main

import (
	"fmt"
	"log"
	"net/http"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
)

type Client struct {
	Conn     *websocket.Conn
	Id       string
	Username string
}

type ClientView struct {
	Id       string
	Username string
}

type Message struct {
	Type       string          `json:"type"`
	Sender     *websocket.Conn `json:"sender,omitempty"`
	SenderId   string          `json:"sender_id,omitempty"`
	ReceiverId string          `json:"receiver_id,omitempty"`
	Message    string          `json:"message,omitempty"`
	ClientList []ClientView    `json:"client_list,omitempty"`
}

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

var clients = make(map[string]*Client)
var broadcast = make(chan Message)

var usernames = make(map[string]bool)

func main() {
	http.HandleFunc("/ws", handleConnection)

	go handleMessages()

	fmt.Print("Server started at PORT:8000")
	log.Fatal(http.ListenAndServe(":8000", nil))
}

func handleConnection(w http.ResponseWriter, r *http.Request) {
	ws, err := upgrader.Upgrade(w, r, nil)

	if err != nil {
		log.Printf("Failed to set websocket upgrade: %v\n", err)
	}

	id := uuid.NewString()
	clients[id] = &Client{
		Conn: ws,
		Id:   id,
	}

	defer func() {
		ws.Close()
		delete(clients, id)
		log.Printf("Client disconnected: %v\n", id)

		// Notify new client list after a client is disconnected
		notifyClientsOfNewClientList()
	}()

	initialMessage := Message{
		Type:    "handshake",
		Message: "You are connected to the server, please enter your username",
	}
	ws.WriteJSON(&initialMessage)

	for {
		var msg Message
		err := ws.ReadJSON(&msg)

		if err != nil {
			if websocket.IsCloseError(
				err,
				websocket.CloseNormalClosure,
				websocket.CloseGoingAway,
				websocket.CloseAbnormalClosure,
			) {
				log.Printf("Client closed connection: %v\n", msg.SenderId)
			} else {
				log.Printf("Failed to read message: %v\n", err)
			}

			delete(clients, id)
			break
		}

		// fmt.Printf("Received message: %v\n from client: %v\n", msg, ws)

		switch msg.Type {
		case "handshake":
			if !checkUsernameAvailability(msg.Message) {
				ws.WriteJSON(Message{
					Type:    "handshake",
					Message: "Username already taken, please try another one!",
				})
			} else {
				clients[id].Username = msg.Message
				notifyClientsOfNewClientList()
			}
		case "client_list":
		case "message":
			broadcast <- msg
		default:
			log.Printf("Unknown message type: %v\n", msg.Type)
		}
	}
}

func notifyClientsOfNewClientList() {
	connList := make([]ClientView, 0, len(clients))
	for id, client := range clients {
		connList = append(connList, ClientView{
			Id:       id,
			Username: client.Username,
		})
	}

	list := Message{
		Type:       "client_list",
		ClientList: connList,
	}

	for _, client := range clients {
		client.Conn.WriteJSON(list)
	}
}

func handleMessages() {
	for {
		msg := <-broadcast

		if msg.ReceiverId != "" {
			if client, ok := clients[msg.ReceiverId]; ok {
				client.Conn.WriteJSON(msg)
			}
		} else {
			for id, client := range clients {

				if msg.SenderId == id {
					continue
				}

				err := client.Conn.WriteJSON(msg)

				if err != nil {
					log.Printf("Failed to write message: %v\n", err)
					client.Conn.Close()
					delete(clients, client.Id)
				}
			}
		}
	}
}

func checkUsernameAvailability(username string) bool {
	if _, ok := usernames[username]; ok {
		return false
	}

	usernames[username] = true
	return true
}
