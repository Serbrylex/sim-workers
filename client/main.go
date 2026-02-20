package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
)

type GenerationStatus string

const (
	StatusQueued     GenerationStatus = "queued"
	StatusProcessing GenerationStatus = "processing"
	StatusPartial    GenerationStatus = "partial"
	StatusSuccess    GenerationStatus = "success"
	StatusFailed     GenerationStatus = "failed"
)

const (
	CLIENTS = 100
	SEED    = 12345
	HOST    = "localhost:8080"
)

type Notification struct {
	GenerationID uint             `json:"generation_id"`
	ImageID      uint             `json:"image_id"`
	Status       GenerationStatus `json:"status"`
}

func SocketClient(generationID uint, done chan bool) {
	defer func() { done <- true }()
	u := url.URL{
		Scheme: "ws",
		Host:   HOST,
		Path:   "/socket",
	}
	log.Printf("connection to %s", u.String())

	c, _, err := websocket.DefaultDialer.Dial(u.String(), nil)
	if err != nil {
		log.Printf("dial error: %v", err)
		done <- true
		return
	}
	defer c.Close()

	sub := map[string]uint{"subscribe_id": generationID}
	if err := c.WriteJSON(sub); err != nil {
		done <- true
		return
	}

	for {
		var note Notification
		err := c.ReadJSON(&note)
		if err != nil {
			log.Printf("error reading message: %s", err.Error())
			done <- true
			return
		}

		log.Printf("[client %d] update receive: image %d is %s",
			generationID, note.ImageID, note.Status)

		if note.ImageID == 0 && (note.Status == StatusSuccess || note.Status == StatusFailed) {
			log.Printf("[client %d] generation completed. closing socket.", generationID)
			done <- true
			return
		}
	}
}

// DTOS
type GenerateRequest struct {
	Prompt         string `json:"prompt"`
	Config         string `json:"config"` // json cofiguracion para el modelo
	Count          int    `json:"count"`  // cuantas imagenes
	IdempotencyKey string `json:"idempotency_key"`
}

type GenerationResponse struct {
	GenerationID uint   `json:"generation_id"`
	Error        string `json:"error"`
}

func Client(id int, s int64) {
	fmt.Printf("Client %d started...\n", id)

	source := rand.NewSource(s)
	r := rand.New(source)

	sleep := r.Intn(10) + 1
	time.Sleep(time.Duration(sleep) * time.Second)

	config := map[string]interface{}{
		"aspectRatio": "1:1",
		"imageSize":   "2k",
		"temperature": r.Float32(),
	}

	uuid := uuid.New()
	configStr, err := json.Marshal(config)
	if err != nil {
		log.Printf("error on client %d: %s", id, err.Error())
		return
	}

	data := GenerateRequest{
		Prompt:         fmt.Sprintf("Generate the images pleaseeeeee. For client: %d", id),
		Config:         string(configStr),
		Count:          1,
		IdempotencyKey: uuid.String(),
	}

	dataStr, err := json.Marshal(data)
	if err != nil {
		log.Printf("error on client %d: %s", id, err.Error())
		return
	}

	client := &http.Client{Timeout: 10 * time.Second}

	url := "http://" + HOST + "/generate"
	req, err := http.NewRequest("POST", url, bytes.NewBuffer(dataStr))
	if err != nil {
		log.Printf("error on client %d: %s", id, err.Error())
		return
	}

	req.Header.Set("Content-Type", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		log.Printf("error on client %d: %s", id, err.Error())
		return
	}

	defer resp.Body.Close()

	var apiRes GenerationResponse
	if err := json.NewDecoder(resp.Body).Decode(&apiRes); err != nil {
		log.Printf("Error decodificando respuesta: %v", err)
		return
	}

	fmt.Printf("generation started with id: %d\n", apiRes.GenerationID)

	done := make(chan bool)

	go SocketClient(apiRes.GenerationID, done)

	<-done
}

func StartSimulator(baseSeed int64, clients int) {
	var wg sync.WaitGroup

	for i := 1; i <= clients; i++ {
		wg.Add(1)
		clientSeed := baseSeed + int64(i)
		go func(clientID int, s int64) {
			defer wg.Done()
			Client(i, s)
		}(i, clientSeed)
	}

	fmt.Println("waiting for all clients to finish...")
	wg.Wait()
	fmt.Println("simulation completed!")
}

func main() {
	seedPtr := flag.Int64("seed", time.Now().UnixNano(), "Semilla para aleatoriedad")
	clientsPtr := flag.Int("n", 100, "Numero de clientes a simular")

	flag.Parse()

	seed := *seedPtr
	totalClients := *clientsPtr

	fmt.Printf("Simulacion iniciada con seed: %d y clientes: %d\n", seed, totalClients)

	StartSimulator(seed, totalClients)
}
