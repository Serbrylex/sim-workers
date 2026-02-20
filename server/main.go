package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	limiter "github.com/ulule/limiter/v3"
	mgin "github.com/ulule/limiter/v3/drivers/middleware/gin"
	"github.com/ulule/limiter/v3/drivers/store/memory"
	"gopkg.in/natefinch/lumberjack.v2"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type GenerationStatus string

const (
	StatusQueued     GenerationStatus = "queued"
	StatusProcessing GenerationStatus = "processing"
	StatusPartial    GenerationStatus = "partial"
	StatusSuccess    GenerationStatus = "success"
	StatusFailed     GenerationStatus = "failed"
)

type Generation struct {
	ID             uint `gorm:"primaryKey"`
	Prompt         string
	Config         string // json cofiguracion para el modelo
	Status         GenerationStatus
	Count          int    // cuantas imagenes
	IdempotencyKey string `gorm:"uniqueIndex;not null"`
	CreatedAt      time.Time
	UpdatedAt      time.Time

	GenerationImages []GenerationImages `gorm:"foreignKey:GenerationID;constraint:OnUpdate:CASCADE,OnDelete:CASCADE;"`
}

type GenerationImages struct {
	ID           uint `gorm:"primaryKey"`
	GenerationID uint `gorm:"index;not null"`
	Status       GenerationStatus
	Attempts     int
	LockedAt     *time.Time
	WorkerID     *uint
	ImageURL     *string
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

const (
	MAXATTEMPTS = 5
	WORKERS     = 100
	PORT        = "8080"
)

// revisar si estoy funciona en dev con mi simulador xd
var ALLOWED_DOMAINS = []string{"localhost"}

var (
	upgrader = websocket.Upgrader{
		// CheckOrigin: func(r *http.Request) bool {
		// 	return slices.Contains(ALLOWED_DOMAINS, r.Header.Get("Origin"))
		// },
	}
)

func Assert(cond bool, msg string) {
	if !cond {
		log.Error().Msg(fmt.Sprintf("assert fallido: %s", msg))
		panic(msg)
	}
}

type GormZerologBridge struct{}

// Implementamos el método Printf que GORM necesita
func (g GormZerologBridge) Printf(format string, args ...interface{}) {
	// Mandamos el mensaje a Zerolog directamente
	log.Info().Msgf(format, args...)
}

func InitDB() (*gorm.DB, error) {
	db, err := gorm.Open(sqlite.Open("../test.db?_journal=WAL&_busy_timeout=5000"), &gorm.Config{
		Logger: logger.New(
			GormZerologBridge{},
			logger.Config{
				SlowThreshold:             time.Second,
				LogLevel:                  logger.Warn,
				IgnoreRecordNotFoundError: true,
				Colorful:                  false,
			},
		),
	})

	if err != nil {
		return nil, err
	}

	if err := db.AutoMigrate(
		&Generation{},
		&GenerationImages{},
	); err != nil {
		return nil, err
	}

	log.Info().Msg("database migrated successfully")

	sqlDB, err := db.DB()
	if err != nil {
		log.Fatal().Err(err).Msg("failed to get generic database object ")
	}
	sqlDB.SetMaxOpenConns(1)

	return db, nil
}

func AreGenerationsOver(db *gorm.DB, generationID uint) (bool, GenerationStatus, error) {
	var totalFinished int64
	var generation Generation

	err := db.Select("count").Where("id = ?", generationID).
		First(&generation).Error

	if err != nil {
		return false, "", err
	}

	err = db.Model(&GenerationImages{}).
		Where("generation_id = ? AND status IN ?", generationID, []GenerationStatus{StatusSuccess, StatusFailed}).
		Count(&totalFinished).Error

	if err != nil {
		return false, "", err
	}

	arethey := int(totalFinished) == generation.Count

	if !arethey {
		return false, StatusProcessing, nil
	}

	var failCount int64
	err = db.Model(&GenerationImages{}).
		Where("generation_id = ? AND status = ?", generationID, StatusFailed).
		Count(&failCount).Error
	if err != nil {
		log.Error().Err(err).Msg("error updating on are generations over")
		return false, "", err
	}

	finalStatus := StatusSuccess
	if failCount == int64(generation.Count) {
		finalStatus = StatusFailed
	} else if failCount > 0 {
		finalStatus = StatusPartial
	}

	result := db.Model(&Generation{}).
		Where("id = ? AND status NOT IN ?", generationID, []GenerationStatus{StatusSuccess, StatusFailed, StatusPartial}).
		Update("status", finalStatus)

	if result.Error != nil {
		return false, "", result.Error
	}

	if result.RowsAffected == 1 {
		return true, finalStatus, nil
	}

	return false, StatusProcessing, nil
}

func SendNotification(ctx context.Context, n Notification) {
	sendCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)

	defer cancel()

	select {
	case globalHub.Broadcast <- n:
	case <-sendCtx.Done():
		return
	}
}

func ProcessImage(ctx context.Context, id int, img *GenerationImages) *GenerationImages {
	sleepTime := rand.Intn(10) + 1
	duration := time.Duration(sleepTime) * time.Second
	timer := time.NewTimer(duration)
	defer timer.Stop()

	// req, _ := http.NewRequestWithContext(ctx, "POST", "https://api.generadora.com", body)
	// client := &http.Client{}
	// resp, err := client.Do(req)

	select {
	case <-timer.C:
		if rand.Float32() < 0.3 { // probabilidad del 30% de que falle
			img.Attempts += 1
			if img.Attempts < MAXATTEMPTS {
				img.Status = StatusQueued
				img.WorkerID = nil
				log.Info().Msgf("Worker %d: Image %d failed, retryign...", id, img.ID)
			} else {
				img.Status = StatusFailed
				log.Info().Msgf("Worker %d: Image %d failed, permanently...", id, img.ID)
			}
		} else {
			imageURL := "https://www.prx-creations.com/_next/image?url=%2Felegant-wedding-invitation-card-with-floral-detail.webp&w=1920&q=75&dpl=dpl_F3UL2pWZD8PwBpJTXcnFfXM4naC9"
			img.Status = StatusSuccess
			img.ImageURL = &imageURL
		}

		return img
	case <-ctx.Done():
		fmt.Println("process image aborted, shutting down...")
		return nil
	}
}

func Janitor(ctx context.Context, db *gorm.DB) {
	log.Info().Msgf("Janitor started")
	ticker := time.NewTicker(30 * time.Second)

	for {
		select {
		case <-ctx.Done():
			fmt.Println("jannitor shutting down...")
			return
		case <-ticker.C:
			err := db.Model(GenerationImages{}).
				Where("status = ? AND locked_at < ?", StatusProcessing, time.Now().Add(-1*time.Minute)).
				Updates(map[string]interface{}{
					"status":    StatusQueued,
					"worker_id": nil,
					"locked_at": nil,
				}).Error

			if err != nil {
				log.Info().Msgf("Janitor error: %s", err.Error())
				continue
			}
		}
	}
}

type Notification struct {
	GenerationID uint             `json:"generation_id"`
	ImageID      uint             `json:"image_id"`
	Status       GenerationStatus `json:"status"`
}

type Hub struct {
	Clients   map[uint]*websocket.Conn
	Broadcast chan Notification
	Mu        sync.Mutex
}

var globalHub = Hub{
	Clients:   make(map[uint]*websocket.Conn),
	Broadcast: make(chan Notification, 100),
}

func StartDispatcher(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			fmt.Println("dispatcher shutting down...")
			return
		case msg := <-globalHub.Broadcast:
			globalHub.Mu.Lock()
			conn, exists := globalHub.Clients[msg.GenerationID]
			globalHub.Mu.Unlock()

			if exists {
				if err := conn.WriteJSON(msg); err != nil {
					conn.Close()

					globalHub.Mu.Lock()

					if currentConn := globalHub.Clients[msg.GenerationID]; currentConn == conn {
						delete(globalHub.Clients, msg.GenerationID)
					}
					globalHub.Mu.Unlock()
				}
			}
		}
	}
}

func SocketServer(db *gorm.DB) gin.HandlerFunc {
	return func(c *gin.Context) {
		conn, err := upgrader.Upgrade(c.Writer, c.Request, nil)
		if err != nil {
			log.Error().Err(err).Msg("websocket upgrade failed")
			return
		}

		_, msg, err := conn.ReadMessage()
		if err != nil {
			log.Error().Err(err).Msg("websocket upgrade failed")
			return
		}
		var sub struct {
			GenerationID uint `json:"subscribe_id"`
		}

		if err := json.Unmarshal(msg, &sub); err != nil {
			log.Error().Err(err).Msg("invalid request on socket server")
			conn.Close()
			return
		}

		if sub.GenerationID == 0 {
			log.Warn().Msg("client tried to subscribe to ID 0")
			conn.Close()
			return
		}

		var exists int64
		err = db.Model(&Generation{}).Where("id = ?", sub.GenerationID).Count(&exists).Error
		if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			log.Error().Err(err).Msg("error on socket server")
			conn.Close()
		}
		if exists == 0 {
			log.Warn().Uint("id", sub.GenerationID).Msg("suscription to inexistend ID")
			conn.Close()
			return
		}

		globalHub.Mu.Lock()
		if oldConn, exists := globalHub.Clients[sub.GenerationID]; exists {
			log.Info().
				Uint("gen_id", sub.GenerationID).
				Msg("closing duplicate connection")
			oldConn.Close()
		}
		globalHub.Clients[sub.GenerationID] = conn
		globalHub.Mu.Unlock()

		defer func() {
			globalHub.Mu.Lock()
			delete(globalHub.Clients, sub.GenerationID)
			globalHub.Mu.Unlock()
			conn.Close()
		}()

		for {
			_, _, err := conn.ReadMessage()
			if err != nil {
				if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
					log.Debug().Err(err).Msg("socket closed unexpectedly")
				} else {
					log.Debug().Msg("client disconnected normally")
				}
				break
			}
		}
	}
}

func LoggerMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		path := c.Request.URL.Path

		c.Next() // Procesa el request

		latency := time.Since(start)
		status := c.Writer.Status()

		event := log.Info()
		if status >= 400 {
			event = log.Error()
		}

		event.
			Str("method", c.Request.Method).
			Str("path", path).
			Int("status", status).
			Dur("latency", latency).
			Msg("HTTP Request")

		if status >= 400 {
			fmt.Printf("⚠️  ALERT: %s %s | Status: %d | Latency: %v\n",
				c.Request.Method, path, status, latency)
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

func Api(db *gorm.DB) *gin.Engine {

	rate := limiter.Rate{
		Period: 1 * time.Second,
		Limit:  10000, // 5,
	}
	store := memory.NewStore()
	middleware := mgin.NewMiddleware(limiter.New(store, rate))

	gin.SetMode(gin.ReleaseMode)
	r := gin.New()

	r.Use(gin.Recovery())
	r.Use(LoggerMiddleware())

	r.POST("/generate", middleware, func(c *gin.Context) {
		var req GenerateRequest
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}

		if req.Count <= 0 || req.Count > 10 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "count must be 1-10"})
			return
		}

		if req.IdempotencyKey == "" {
			c.JSON(http.StatusBadRequest, gin.H{"error": "idempotency_key is required"})
			return
		}

		var generationID uint

		err := db.Transaction(func(tx *gorm.DB) error {
			var existing Generation
			if err := tx.Where("idempotency_key = ?", req.IdempotencyKey).First(&existing).Error; err == nil {
				generationID = existing.ID
				return nil
			}

			images := make([]GenerationImages, req.Count)
			for i := 0; i < req.Count; i++ {
				images[i] = GenerationImages{
					Status: StatusQueued,
				}
			}

			generation := Generation{
				Config:           req.Config,
				Status:           StatusQueued,
				Count:            req.Count,
				IdempotencyKey:   req.IdempotencyKey,
				Prompt:           req.Prompt,
				GenerationImages: images,
			}

			if err := tx.Create(&generation).Error; err != nil {
				return err
			}

			generationID = generation.ID

			return nil
		})

		var response GenerationResponse

		if err != nil {
			response.Error = err.Error()
			response.GenerationID = 0

			c.JSON(http.StatusInternalServerError, response)
			return
		}

		response.Error = ""
		response.GenerationID = generationID

		c.JSON(
			http.StatusOK,
			response,
		)
	})

	r.Any("/socket", SocketServer(db))

	return r
}

func StartApi(ctx context.Context, db *gorm.DB) {
	r := Api(db)

	srv := &http.Server{
		Addr:    ":" + PORT,
		Handler: r,
	}

	go func() {
		fmt.Printf("server starting on port %s\n", PORT)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal().Err(err).Msg("api failed")
		}
	}()

	<-ctx.Done()
	fmt.Println("shutting down api...")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Error().Err(err).Msg("api shutdown forced")
	}
}

type TelegramHook struct {
	APIKey string
}

// Se ejecuta en cada log
func (h TelegramHook) Run(e *zerolog.Event, level zerolog.Level, msg string) {
	if level >= zerolog.ErrorLevel {
		go func() {
			// http.Post al servicio de logs/Telegram
			// sendToTelegram(h.APIKey, msg)
			fmt.Println("Error enviado baby")
		}()
	}
}

func SetupLogger() {

	hook := TelegramHook{APIKey: "key"}

	rollingLog := &lumberjack.Logger{
		Filename:   "logs/app.log",
		MaxSize:    100,
		MaxBackups: 3,
		MaxAge:     28,
		Compress:   true,
	}

	// multi := zerolog.MultiLevelWriter(
	// 	zerolog.ConsoleWriter{Out: os.Stdout, TimeFormat: time.Stamp},
	// 	file,
	// )

	// si quisiera reproducir los logs en consola, cambia file por multi
	log.Logger = zerolog.New(rollingLog).
		Hook(hook).
		With().
		Timestamp().
		Logger()
}

func TaskDispatcher(ctx context.Context, db *gorm.DB, taskQueue chan<- *GenerationImages) {
	ticker := time.NewTicker(1 * time.Second)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			var tasks []GenerationImages

			err := db.Transaction(func(tx *gorm.DB) error {
				err := tx.Raw(`
					UPDATE generation_images
					SET status = ?, locked_at = ?
					WHERE id IN (
						SELECT id FROM generation_images
						WHERE status = ?
						ORDER BY id ASC
						LIMIT ?
					)
					RETURNING *`,
					StatusProcessing, time.Now(), StatusQueued, WORKERS,
				).Scan(&tasks).Error
				return err
			})

			if err != nil {
				log.Error().Err(err).Msg("couldn't update and retrieve the generation images with status queued")
				continue
			}

			for i := range tasks {
				select {
				case <-ctx.Done():
					log.Info().Msg("dispatcher stopping task distribution due to shutdown")
					return
				case taskQueue <- &tasks[i]:
				}
			}
		}
	}
}

func BatchUpdater(ctx context.Context, db *gorm.DB, updateQueue <-chan *GenerationImages) {
	var buffer []GenerationImages
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	performFlush := func() {
		if len(buffer) == 0 {
			return
		}

		generationIds := make(map[uint]struct{})
		for _, img := range buffer {
			generationIds[img.GenerationID] = struct{}{}
		}

		flush(db, &buffer)

		for id := range generationIds {
			arethey, finalStatus, err := AreGenerationsOver(db, id)
			if err != nil {
				log.Error().Err(err).Uint("gen_id", id).Msg("error checking completion")
				continue
			}

			if arethey {
				SendNotification(ctx, Notification{
					GenerationID: id,
					ImageID:      0,
					Status:       finalStatus,
				})
			}
		}
	}

	for {
		select {
		case img, ok := <-updateQueue:
			if !ok {
				return
			}
			buffer = append(buffer, *img)
			if len(buffer) >= 50 {
				performFlush()
			}
		case <-ticker.C:
			performFlush()
		case <-ctx.Done():
			// Itera hasta que se vacie updateQueue, luego hace el flush y nos vamos a dormir
			for {
				select {
				case img := <-updateQueue:
					buffer = append(buffer, *img)
				default:
					performFlush()
					return
				}
			}
		}
	}
}

/*
Problemas:
- Se desconecto la bd
- Un dato esta corrupto
*/
func flush(db *gorm.DB, buffer *[]GenerationImages) {
	if err := db.Save(buffer).Error; err != nil {
		ids := make([]uint, len(*buffer))
		for i, img := range *buffer {
			ids[i] = img.ID
		}
		log.Error().
			Err(err).
			Uints("failed_ids", ids).
			Msg("flush failed. janitor will need to recover these tasks.")
		return
	}

	*buffer = nil
}

func Worker(
	ctx context.Context,
	id int,
	wg *sync.WaitGroup,
	taskQueue <-chan *GenerationImages,
	updateQueue chan<- *GenerationImages) {

	defer wg.Done()
	log.Info().Msgf("Worker %d started", id)

	for {
		select {
		case <-ctx.Done():
			fmt.Printf("shutting down worker %d...\n", id)
			return
		case task, ok := <-taskQueue:
			if !ok {
				return
			}

			log.Info().Msgf("Worker %d processing image %d...", id, task.ID)
			result := ProcessImage(ctx, id, task)

			if result == nil {
				log.Info().Int("worker", id).Msg("worker exiting without saving result (shutting down)")
				return
			}

			select {
			case updateQueue <- result:
			case <-ctx.Done():
				log.Warn().Int("worker", id).
					Uint("image_id", result.ID).
					Msg("shutdown: result discarted, janitor will recover")
				return
			}

			SendNotification(ctx, Notification{
				GenerationID: task.GenerationID,
				ImageID:      task.ID,
				Status:       result.Status,
			})
		}
	}
}

func StartWorkers(ctx context.Context, db *gorm.DB, wg *sync.WaitGroup) {
	taskQueue := make(chan *GenerationImages, WORKERS*2)
	updateQueue := make(chan *GenerationImages, WORKERS*2)

	var workersWg sync.WaitGroup

	go func() {
		TaskDispatcher(ctx, db, taskQueue)
		close(taskQueue)
	}()

	for i := 1; i <= WORKERS; i++ {
		workersWg.Add(1)
		go Worker(ctx, i, &workersWg, taskQueue, updateQueue)
	}

	go func() {
		workersWg.Wait()
		close(updateQueue)
	}()

	wg.Add(1)
	go func() { defer wg.Done(); BatchUpdater(ctx, db, updateQueue) }()
}

func StartServer(ctx context.Context) {

	SetupLogger()

	db, err := InitDB()
	if err != nil {
		log.Fatal().Err(err).Msg("failed to connect to database")
	}

	var wg sync.WaitGroup

	StartWorkers(ctx, db, &wg)

	wg.Add(1)
	go func() { defer wg.Done(); Janitor(ctx, db) }()

	wg.Add(1)
	go func() { defer wg.Done(); StartApi(ctx, db) }()

	wg.Add(1)
	go func() { defer wg.Done(); StartDispatcher(ctx) }()

	<-ctx.Done()

	fmt.Println("waiting for all components to stop")
	wg.Wait()
	fmt.Println("all workers finished")
}

func main() {
	ctx, cancel := context.WithCancel(context.Background())

	go func() {
		stop := make(chan os.Signal, 1)
		signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
		<-stop
		fmt.Println("\nshutdown signal received...")
		cancel()
	}()

	StartServer(ctx)
}
