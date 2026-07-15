package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/gorilla/websocket"
	"github.com/segmentio/kafka-go"
	kpkg "github.com/shaikzaheer/distributed-event-streamer/pkg/kafka"
	"github.com/shaikzaheer/distributed-event-streamer/pkg/models"
)

var (
	kafkaBrokers  = flag.String("brokers", "localhost:9092", "Comma separated list of Kafka brokers")
	kafkaTopic    = flag.String("topic", "telemetry-events", "Kafka topic to consume from")
	consumerGroup = flag.String("group", "telemetry-processors", "Consumer group identifier")
	serverPort    = flag.String("port", "8080", "Port to run the Dashboard & Web Server on")
	producerURL   = flag.String("producer-url", "http://localhost:8081", "Base URL of the producer service")
	webDir        = flag.String("web-dir", "./web", "Directory containing the static UI files")
)

// Hub handles websocket connection pools and broadcasting
type Hub struct {
	clients    map[*websocket.Conn]bool
	broadcast  chan []byte
	register   chan *websocket.Conn
	unregister chan *websocket.Conn
	mu         sync.Mutex
}

func NewHub() *Hub {
	return &Hub{
		clients:    make(map[*websocket.Conn]bool),
		broadcast:  make(chan []byte, 200),
		register:   make(chan *websocket.Conn),
		unregister: make(chan *websocket.Conn),
	}
}

func (h *Hub) Run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case client := <-h.register:
			h.mu.Lock()
			h.clients[client] = true
			h.mu.Unlock()
			log.Printf("[Dashboard] WebSocket client connected. Active: %d", len(h.clients))
		case client := <-h.unregister:
			h.mu.Lock()
			if _, ok := h.clients[client]; ok {
				delete(h.clients, client)
				client.Close()
			}
			h.mu.Unlock()
			log.Printf("[Dashboard] WebSocket client disconnected. Active: %d", len(h.clients))
		case message := <-h.broadcast:
			h.mu.Lock()
			for client := range h.clients {
				err := client.WriteMessage(websocket.TextMessage, message)
				if err != nil {
					log.Printf("[Dashboard] WebSocket write failed, removing client: %v", err)
					client.Close()
					delete(h.clients, client)
				}
			}
			h.mu.Unlock()
		}
	}
}

type ConsumerServer struct {
	kafkaClient  *kpkg.Client
	hub          *Hub
	metrics      models.SystemMetrics
	metricsMu    sync.RWMutex
	anomalies    []models.AnomalyReport
	anomaliesMu  sync.RWMutex
	upgrader     websocket.Upgrader
	msgRateCount int64
	startTime    time.Time

	// Multi-consumer Scaling Engine
	activeReaders   map[int]*kafka.Reader
	readerCancels   map[int]context.CancelFunc
	readersMu       sync.Mutex
	nextReaderID    int
	globalCtx       context.Context
}

func main() {
	flag.Parse()
	log.Printf("[Consumer] Starting Dynamic Consumer & Dashboard Service...")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	kClient := kpkg.NewClient([]string{*kafkaBrokers})

	// Ensure topic exists
	err := kClient.EnsureTopic(ctx, *kafkaTopic, 3, 1)
	if err != nil {
		log.Printf("[Consumer] Warning: Could not verify/create topic on startup: %v", err)
	}

	hub := NewHub()
	go hub.Run(ctx)

	server := &ConsumerServer{
		kafkaClient:   kClient,
		hub:           hub,
		startTime:     time.Now(),
		activeReaders: make(map[int]*kafka.Reader),
		readerCancels: make(map[int]context.CancelFunc),
		globalCtx:     ctx,
		metrics: models.SystemMetrics{
			DeviceSequences: make(map[string]int64),
			TopicLag:        make(map[string]int64),
		},
		anomalies: make([]models.AnomalyReport, 0),
		upgrader: websocket.Upgrader{
			ReadBufferSize:  1024,
			WriteBufferSize: 1024,
			CheckOrigin: func(r *http.Request) bool {
				return true
			},
		},
	}

	// Calculate and reset throughput in a background ticker
	go server.calculateThroughputLoop(ctx)

	// Scale up to 1 default reader on startup
	server.ScaleConsumers(1)

	// Setup API router
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", server.handleWebSocket)
	mux.HandleFunc("/api/metrics", server.handleGetMetrics)
	mux.HandleFunc("/api/anomalies", server.handleGetAnomalies)
	mux.HandleFunc("/api/simulator", server.handleProxySimulator)
	mux.HandleFunc("/api/consumer/scale", server.handleScaleConsumer)
	mux.HandleFunc("/api/kafka/metadata", server.handleGetKafkaMetadata)

	// Fallback to static folder file serving
	fileServer := http.FileServer(http.Dir(*webDir))
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path
		if path == "" || path == "/" {
			http.ServeFile(w, r, fmt.Sprintf("%s/index.html", *webDir))
			return
		}
		fPath := fmt.Sprintf("%s%s", *webDir, path)
		if _, err := os.Stat(fPath); os.IsNotExist(err) {
			http.ServeFile(w, r, fmt.Sprintf("%s/index.html", *webDir))
			return
		}
		fileServer.ServeHTTP(w, r)
	})

	srv := &http.Server{
		Addr:    ":" + *serverPort,
		Handler: mux,
	}

	go func() {
		log.Printf("[Consumer] Web UI and API serving on http://localhost:%s", *serverPort)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("[Consumer] Web Server failed: %v", err)
		}
	}()

	<-ctx.Done()
	log.Printf("[Consumer] Initiating graceful shutdown of consumer and UI server...")

	// Scale consumers down to 0 to safely close readers
	server.ScaleConsumers(0)

	// Close HTTP server
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("[Consumer] HTTP server shutdown error: %v", err)
	}

	log.Printf("[Consumer] Shutdown complete.")
}

// ScaleConsumers starts or stops consumer threads within the group
func (s *ConsumerServer) ScaleConsumers(targetCount int) {
	s.readersMu.Lock()
	defer s.readersMu.Unlock()

	currentCount := len(s.activeReaders)
	if targetCount == currentCount {
		return
	}

	log.Printf("[Consumer Engine] Scaling group members: %d -> %d", currentCount, targetCount)

	if targetCount > currentCount {
		// Spawn new threads
		diff := targetCount - currentCount
		for i := 0; i < diff; i++ {
			s.nextReaderID++
			rID := s.nextReaderID
			
			rCtx, rCancel := context.WithCancel(s.globalCtx)
			reader := s.kafkaClient.GetReader(*kafkaTopic, *consumerGroup)
			
			s.activeReaders[rID] = reader
			s.readerCancels[rID] = rCancel

			go s.runSingleReader(rCtx, rID, reader)
		}
	} else {
		// Shut down excess threads
		diff := currentCount - targetCount
		keysToRemove := make([]int, 0)
		
		// Find reader keys to stop
		for k := range s.activeReaders {
			keysToRemove = append(keysToRemove, k)
			if len(keysToRemove) == diff {
				break
			}
		}

		for _, k := range keysToRemove {
			s.readerCancels[k]() // Signal reader stop
			s.activeReaders[k].Close()
			
			delete(s.activeReaders, k)
			delete(s.readerCancels, k)
			log.Printf("[Consumer Engine] Closed Reader ID: %d", k)
		}
	}

	s.metricsMu.Lock()
	s.metrics.ActiveConsumers = len(s.activeReaders)
	s.metricsMu.Unlock()
}

func (s *ConsumerServer) runSingleReader(ctx context.Context, readerID int, reader *kafka.Reader) {
	log.Printf("[Consumer Thread %d] Started Kafka reader loop.", readerID)
	
	for {
		select {
		case <-ctx.Done():
			log.Printf("[Consumer Thread %d] Exiting reader loop.", readerID)
			return
		default:
		}

		msg, err := reader.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("[Consumer Thread %d] Read error: %v", readerID, err)
			time.Sleep(500 * time.Millisecond)
			continue
		}

		s.processMessage(msg, readerID)
	}
}

func (s *ConsumerServer) processMessage(msg kafka.Message, readerID int) {
	var event models.Event
	err := json.Unmarshal(msg.Value, &event)
	if err != nil {
		log.Printf("[Consumer Thread %d] Error unmarshaling Kafka payload: %v", readerID, err)
		s.reportAnomaly(models.AnomalyReport{
			EventID:     "unknown",
			Timestamp:   time.Now(),
			Type:        "integrity_error",
			Description: fmt.Sprintf("Failed to parse JSON payload on partition %d", msg.Partition),
			Severity:    "high",
			Metadata:    string(msg.Value),
		})
		return
	}

	// 1. Consistency Checks: Checksum and Signature Integrity
	validChecksum := event.ValidateChecksum()
	if !validChecksum {
		s.reportAnomaly(models.AnomalyReport{
			EventID:     event.EventID,
			Timestamp:   time.Now(),
			Type:        "integrity_error",
			Description: fmt.Sprintf("Payload checksum mismatch. Calculated: %s, Received: %s", event.CalculateChecksum(), event.Checksum),
			Severity:    "high",
			Metadata:    fmt.Sprintf("Type: %s, Seq: %d", event.Type, event.SequenceID),
		})
	}

	// 2. Consistency Checks: Sequence Gap Detection per Sender
	var seqKey string
	if event.Type == "telemetry" {
		seqKey = event.DeviceID
	} else {
		seqKey = event.AccountID
	}

	s.metricsMu.Lock()
	lastSeq, exists := s.metrics.DeviceSequences[seqKey]
	s.metrics.DeviceSequences[seqKey] = event.SequenceID
	s.metricsMu.Unlock()

	if exists {
		if event.SequenceID <= lastSeq {
			s.reportAnomaly(models.AnomalyReport{
				EventID:     event.EventID,
				Timestamp:   time.Now(),
				Type:        "sequence_gap",
				Description: fmt.Sprintf("Duplicate or out-of-order sequence detected for %s. Last: %d, Got: %d", seqKey, lastSeq, event.SequenceID),
				Severity:    "medium",
				Metadata:    fmt.Sprintf("Key: %s", seqKey),
			})
		} else if event.SequenceID > lastSeq+1 {
			s.reportAnomaly(models.AnomalyReport{
				EventID:     event.EventID,
				Timestamp:   time.Now(),
				Type:        "sequence_gap",
				Description: fmt.Sprintf("Sequence jump detected for %s (Packet Loss). Last: %d, Got: %d (Gap size: %d)", seqKey, lastSeq, event.SequenceID, event.SequenceID-lastSeq-1),
				Severity:    "high",
				Metadata:    fmt.Sprintf("Key: %s", seqKey),
			})
		}
	}

	// 3. Domain Logic Checks: Threshold Anomaly Detection
	if event.Type == "telemetry" {
		if event.Temperature > 80.0 {
			s.reportAnomaly(models.AnomalyReport{
				EventID:     event.EventID,
				Timestamp:   time.Now(),
				Type:        "value_anomaly",
				Description: fmt.Sprintf("Critical device temperature threshold exceeded: %.2f°C on device %s", event.Temperature, event.DeviceID),
				Severity:    "high",
				Metadata:    fmt.Sprintf("Temp: %.2f, Humid: %.2f", event.Temperature, event.Humidity),
			})
		}
	} else if event.Type == "transaction" {
		if event.Amount > 1000.0 {
			severity := "medium"
			if event.Amount > 5000.0 {
				severity = "high"
			}
			s.reportAnomaly(models.AnomalyReport{
				EventID:     event.EventID,
				Timestamp:   time.Now(),
				Type:        "value_anomaly",
				Description: fmt.Sprintf("High-value transaction flag: $%.2f charged to Account %s (Merchant: %s)", event.Amount, event.AccountID, event.Merchant),
				Severity:    severity,
				Metadata:    fmt.Sprintf("CC: %s, Status: %s", event.CreditCardType, event.Status),
			})
		}
		if event.Status == "declined" {
			s.reportAnomaly(models.AnomalyReport{
				EventID:     event.EventID,
				Timestamp:   time.Now(),
				Type:        "value_anomaly",
				Description: fmt.Sprintf("Declined transaction alert on account %s at merchant %s ($%.2f)", event.AccountID, event.Merchant, event.Amount),
				Severity:    "low",
				Metadata:    fmt.Sprintf("CC: %s", event.CreditCardType),
			})
		}
	}

	// 4. Update Stats & Metrics
	processLatency := time.Since(msg.Time).Milliseconds()
	if processLatency < 0 {
		processLatency = 0
	}

	s.metricsMu.Lock()
	s.metrics.TotalProcessed++
	if event.Type == "telemetry" {
		s.metrics.TotalTelemetry++
	} else {
		s.metrics.TotalTransaction++
	}
	s.metrics.LastEventTime = event.Timestamp
	s.metrics.AvgLatencyMs = (s.metrics.AvgLatencyMs*float64(s.metrics.TotalProcessed-1) + float64(processLatency)) / float64(s.metrics.TotalProcessed)
	s.metricsMu.Unlock()

	s.msgRateCount++

	// 5. Broadcast Event & Metadata over WS connection pool
	wsPayload := map[string]interface{}{
		"msg_type": "event",
		"event":    event,
		"meta": map[string]interface{}{
			"partition":       msg.Partition,
			"offset":          msg.Offset,
			"process_time_ms": processLatency,
			"valid_checksum":  validChecksum,
			"consumer_id":     fmt.Sprintf("Thread-%d", readerID),
		},
	}
	rawWS, err := json.Marshal(wsPayload)
	if err == nil {
		s.hub.broadcast <- rawWS
	}
}

func (s *ConsumerServer) reportAnomaly(rep models.AnomalyReport) {
	s.anomaliesMu.Lock()
	if len(s.anomalies) >= 100 {
		s.anomalies = s.anomalies[1:]
	}
	s.anomalies = append(s.anomalies, rep)
	s.anomaliesMu.Unlock()

	s.metricsMu.Lock()
	s.metrics.TotalAnomalies++
	s.metricsMu.Unlock()

	wsPayload := map[string]interface{}{
		"msg_type": "anomaly",
		"anomaly":  rep,
	}
	rawWS, err := json.Marshal(wsPayload)
	if err == nil {
		s.hub.broadcast <- rawWS
	}
}

func (s *ConsumerServer) calculateThroughputLoop(ctx context.Context) {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			rate := float64(s.msgRateCount)
			s.msgRateCount = 0

			s.readersMu.Lock()
			var totalLag int64 = 0
			for _, r := range s.activeReaders {
				totalLag += r.Stats().Lag
			}
			s.readersMu.Unlock()

			s.metricsMu.Lock()
			s.metrics.Throughput = rate
			s.metrics.TopicLag[*kafkaTopic] = totalLag
			metricsSnapshot := s.metrics
			s.metricsMu.Unlock()

			// Broadcast metrics
			wsPayload := map[string]interface{}{
				"msg_type": "metrics",
				"metrics":  metricsSnapshot,
			}
			rawWS, err := json.Marshal(wsPayload)
			if err == nil {
				s.hub.broadcast <- rawWS
			}
		}
	}
}

// REST Handlers
func (s *ConsumerServer) handleWebSocket(w http.ResponseWriter, r *http.Request) {
	conn, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("[Dashboard] WebSocket upgrade failure: %v", err)
		return
	}

	s.hub.register <- conn

	go func() {
		defer func() {
			s.hub.unregister <- conn
		}()
		for {
			_, _, err := conn.ReadMessage()
			if err != nil {
				break
			}
		}
	}()

	s.metricsMu.RLock()
	metricsSnap := s.metrics
	s.metricsMu.RUnlock()

	s.anomaliesMu.RLock()
	anomsSnap := make([]models.AnomalyReport, len(s.anomalies))
	copy(anomsSnap, s.anomalies)
	s.anomaliesMu.RUnlock()

	initialPayload := map[string]interface{}{
		"msg_type":  "init",
		"metrics":   metricsSnap,
		"anomalies": anomsSnap,
		"topic":     *kafkaTopic,
		"group":     *consumerGroup,
	}

	raw, err := json.Marshal(initialPayload)
	if err == nil {
		conn.WriteMessage(websocket.TextMessage, raw)
	}
}

func (s *ConsumerServer) handleGetMetrics(w http.ResponseWriter, r *http.Request) {
	s.metricsMu.RLock()
	defer s.metricsMu.RUnlock()

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")
	json.NewEncoder(w).Encode(s.metrics)
}

func (s *ConsumerServer) handleGetAnomalies(w http.ResponseWriter, r *http.Request) {
	s.anomaliesMu.RLock()
	defer s.anomaliesMu.RUnlock()

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")
	json.NewEncoder(w).Encode(s.anomalies)
}

func (s *ConsumerServer) handleScaleConsumer(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req struct {
		Scale int `json:"scale"`
	}

	err := json.NewDecoder(r.Body).Decode(&req)
	if err != nil || req.Scale < 1 || req.Scale > 3 {
		http.Error(w, "Invalid scale parameter. Must be between 1 and 3.", http.StatusBadRequest)
		return
	}

	s.ScaleConsumers(req.Scale)

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status":         "scaled",
		"active_threads": req.Scale,
	})
}

func (s *ConsumerServer) handleGetKafkaMetadata(w http.ResponseWriter, r *http.Request) {
	metadata, err := s.fetchKafkaMetadata()
	if err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		json.NewEncoder(w).Encode(map[string]interface{}{
			"status": "error",
			"error":  err.Error(),
		})
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(metadata)
}

func (s *ConsumerServer) fetchKafkaMetadata() ([]map[string]interface{}, error) {
	conn, err := kafka.Dial("tcp", s.kafkaClient.Brokers[0])
	if err != nil {
		return nil, fmt.Errorf("failed to dial broker: %w", err)
	}
	defer conn.Close()

	partitions, err := conn.ReadPartitions(*kafkaTopic)
	if err != nil {
		return nil, fmt.Errorf("failed to read partitions: %w", err)
	}

	var meta []map[string]interface{}
	for _, p := range partitions {
		leaderAddr := fmt.Sprintf("%s:%d", p.Leader.Host, p.Leader.Port)

		var startOffset, endOffset int64 = 0, 0
		leaderConn, err := kafka.Dial("tcp", leaderAddr)
		if err == nil {
			startOffset, _ = leaderConn.ReadPartitionStartOffset(*kafkaTopic, p.ID)
			endOffset, _ = leaderConn.ReadPartitionEndOffset(*kafkaTopic, p.ID)
			leaderConn.Close()
		}

		replicas := make([]int, len(p.Replicas))
		for i, r := range p.Replicas {
			replicas[i] = r.ID
		}

		isr := make([]int, len(p.Isr))
		for i, v := range p.Isr {
			isr[i] = v.ID
		}

		meta = append(meta, map[string]interface{}{
			"partition_id":  p.ID,
			"leader":        leaderAddr,
			"replicas":      replicas,
			"isr":           isr,
			"start_offset":  startOffset,
			"end_offset":    endOffset,
			"message_count": endOffset - startOffset,
		})
	}

	return meta, nil
}

func (s *ConsumerServer) handleProxySimulator(w http.ResponseWriter, r *http.Request) {
	targetURL := fmt.Sprintf("%s/api/simulator", *producerURL)
	var reqBody []byte
	if r.Method == http.MethodPost {
		var err error
		reqBody, err = io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, "Failed to read request body", http.StatusBadRequest)
			return
		}
	}

	req, err := http.NewRequest(r.Method, targetURL, bytes.NewBuffer(reqBody))
	if err != nil {
		http.Error(w, "Proxy request initialization failed: "+err.Error(), http.StatusInternalServerError)
		return
	}
	req.Header.Set("Content-Type", "application/json")

	client := &http.Client{Timeout: 3 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		http.Error(w, "Failed to reach Producer microservice: "+err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.WriteHeader(resp.StatusCode)
	io.Copy(w, resp.Body)
}
