package main

import (
	"bufio"
	"fmt"
	"log"
	"os"
	"os/signal"
	"regexp"
	"syscall"
	"time"

	"github.com/gorilla/websocket"
)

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

var handshakeCompleted = false
var clients = make(map[string]*ClientView)

func main() {
	dialer := websocket.Dialer{
		HandshakeTimeout: 5 * time.Second,
	}
	conn, _, err := dialer.Dial("ws://localhost:8000/ws", nil)

	if err != nil {
		log.Fatalf("Failed to connect to server: %v\n", err)
	}

	defer conn.Close()

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, os.Interrupt, syscall.SIGTERM)

	go func() {
		<-sigs

		conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
		conn.Close()
	}()

	go func() {
		for {
			var msg Message
			err := conn.ReadJSON(&msg)

			if err != nil {
				log.Printf("Failed to read message: %v\n", err)
				return
			}

			switch msg.Type {
			case "handshake":
				fmt.Println(msg.Message)
				handshakeCompleted = false
			case "client_list":
				if clients != nil {
					clients = make(map[string]*ClientView)
				}

				for _, client := range msg.ClientList {
					fmt.Printf("ID: %v, Username: %v\n", client.Id, client.Username)
					clients[client.Username] = &client
				}
			default:
				fmt.Printf("Received message: %v\n", msg.Message)
			}
		}
	}()

	scanner := bufio.NewScanner(os.Stdin)

	for scanner.Scan() {
		text := scanner.Text()
		msg := Message{}
		if !handshakeCompleted {
			msg.Type = "handshake"
			msg.Message = text
			handshakeCompleted = true
		} else {
			msg.Type = "message"

			re := regexp.MustCompile(`^@([^:]+)::(.+)$`)
			matches := re.FindStringSubmatch(text)

			if len(matches) == 3 {
				receiverId := fetchReceiverId(matches[1])
				msg.ReceiverId = receiverId

				if receiverId == "" {
					fmt.Printf("User %v not found\n", matches[1])
					continue
				}

				msg.Message = matches[2]
			} else {
				msg.Message = text
			}
		}

		err := conn.WriteJSON(msg)

		if err != nil {
			log.Printf("Failed to write message: %v\n", err)
			return
		}
	}
}

func fetchReceiverId(username string) string {
	if client, ok := clients[username]; ok {
		return client.Id
	}

	return ""
}
