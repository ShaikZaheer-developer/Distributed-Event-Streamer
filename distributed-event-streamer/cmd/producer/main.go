package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/shaikzaheer/distributed-event-streamer/pkg/kafka"
	"github.com/shaikzaheer/distributed-event-streamer/pkg/models"
)

var (
	kafkaBrokers = flag.String("brokers", "localhost:9092", "Comma separated list of Kafka brokers")
	kafkaTopic   = flag.String("topic", "telemetry-events", "Kafka topic to produce to")
	serverPort   = flag.String("port", "8081", "Port to run the HTTP control API on")
)

type ProducerServer struct {
	kafkaClient *kafka.Client
	writer      *kafka.Writer
	settings    models.SimulatorSettings
	settingsMu  sync.RWMutex
	seqMap      map[string]int64
	seqMu       sync.Mutex
	stopChan    chan struct{}
	simWg       sync.WaitGroup
}

func main() {
	flag.Parse()
	log.Printf("[Producer] Starting Event Producer Service...")

	// 1. Set up signal interception for graceful shutdown
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// 2. Initialize Kafka Client and Ensure Topic exists
	kClient := kafka.NewClient([]string{*kafkaBrokers})
	err := kClient.EnsureTopic(ctx, *kafkaTopic, 3, 1)
	if err != nil {
		log.Printf("[Producer] Warning: Could not ensure topic creation: %v", err)
	} else {
		log.Printf("[Producer] Topic '%s' successfully checked/created.", *kafkaTopic)
	}

	writer := kClient.GetWriter(*kafkaTopic)
	defer writer.Close()

	server := &ProducerServer{
		kafkaClient: kClient,
		writer:      writer,
		settings: models.SimulatorSettings{
			Running:      true,
			IntervalMs:   1000,
			AnomalyRate:  0.05,
			CorruptRate:  0.05,
			GapRate:      0.05,
			EventTypeMix: "both",
		},
		seqMap:   make(map[string]int64),
		stopChan: make(chan struct{}),
	}

	// 3. Start background simulator
	server.StartSimulation()

	// 4. Set up HTTP control API
	mux := http.NewServeMux()
	mux.HandleFunc("/health", server.handleHealth)
	mux.HandleFunc("/api/events", server.handleManualEvent)
	mux.HandleFunc("/api/simulator", server.handleSimulatorSettings)

	// Add basic CORS middleware for local development ease
	corsMux := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		if r.Method == "OPTIONS" {
			w.WriteHeader(http.StatusOK)
			return
		}
		mux.ServeHTTP(w, r)
	})

	srv := &http.Server{
		Addr:    ":" + *serverPort,
		Handler: corsMux,
	}

	go func() {
		log.Printf("[Producer] HTTP API listening on port %s", *serverPort)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("[Producer] Failed to start HTTP server: %v", err)
		}
	}()

	// 5. Block until termination signal
	<-ctx.Done()
	log.Printf("[Producer] Shutting down producer services...")

	// Stop Simulator
	server.StopSimulation()

	// Shutdown HTTP Server
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("[Producer] HTTP server shutdown error: %v", err)
	}

	log.Printf("[Producer] Shutdown complete.")
}

func (s *ProducerServer) StartSimulation() {
	s.settingsMu.Lock()
	defer s.settingsMu.Unlock()

	s.stopChan = make(chan struct{})
	s.simWg.Add(1)
	go s.runSimulationLoop(s.stopChan)
	log.Printf("[Producer] Real-time event simulator started.")
}

func (s *ProducerServer) StopSimulation() {
	s.settingsMu.Lock()
	defer s.settingsMu.Unlock()

	select {
	case <-s.stopChan:
		// already stopped
	default:
		close(s.stopChan)
		s.simWg.Wait()
		log.Printf("[Producer] Real-time event simulator stopped.")
	}
}

func (s *ProducerServer) runSimulationLoop(stop chan struct{}) {
	defer s.simWg.Done()

	r := rand.New(rand.NewSource(time.Now().UnixNano()))
	deviceList := []string{"sensor-alpha", "sensor-beta", "sensor-gamma"}
	merchantList := []string{"CloudScale SaaS", "EdgeNode Retail", "SecurePay Gateway", "Datastream Corp"}
	cardTypes := []string{"Visa", "MasterCard", "Amex"}

	for {
		s.settingsMu.RLock()
		running := s.settings.Running
		interval := time.Duration(s.settings.IntervalMs) * time.Millisecond
		anomalyRate := s.settings.AnomalyRate
		corruptRate := s.settings.CorruptRate
		gapRate := s.settings.GapRate
		mix := s.settings.EventTypeMix
		s.settingsMu.RUnlock()

		if !running {
			select {
			case <-stop:
				return
			case <-time.After(200 * time.Millisecond):
				continue
			}
		}

		select {
		case <-stop:
			return
		case <-time.After(interval):
			// Proceed to generate message
		}

		// Choose what type of event to send based on event mix settings
		eType := "telemetry"
		if mix == "transaction" {
			eType = "transaction"
		} else if mix == "both" {
			if r.Float64() > 0.5 {
				eType = "transaction"
			}
		}

		// Build simulated event payload
		event := models.Event{
			EventID:   fmt.Sprintf("evt-%08x", r.Uint32()),
			Timestamp: time.Now().UTC(),
			Type:      eType,
		}

		var seqKey string

		if eType == "telemetry" {
			dev := deviceList[r.Intn(len(deviceList))]
			event.DeviceID = dev
			seqKey = dev

			// Apply normal or anomalous temperature values
			if r.Float64() < anomalyRate {
				// Spike temperature (Anomaly)
				event.Temperature = 85.0 + r.Float64()*15.0 // 85°C to 100°C
				event.Humidity = r.Float64() * 20.0        // low humidity
			} else {
				// Normal telemetry bounds
				event.Temperature = 20.0 + r.Float64()*8.0 // 20°C to 28°C
				event.Humidity = 45.0 + r.Float64()*10.0   // 45% to 55%
			}
		} else {
			acc := fmt.Sprintf("ACC-%04d", 1000+r.Intn(50))
			event.AccountID = acc
			seqKey = acc
			event.CreditCardType = cardTypes[r.Intn(len(cardTypes))]
			event.Merchant = merchantList[r.Intn(len(merchantList))]
			event.Status = "approved"

			// Apply normal or anomalous transaction values
			if r.Float64() < anomalyRate {
				// High amount purchase (Anomaly)
				event.Amount = 1500.0 + r.Float64()*8500.0 // $1500 to $10000
				if r.Float64() < 0.3 {
					event.Status = "declined" // Inject declined anomalies
				}
			} else {
				// Normal purchasing behavior
				event.Amount = 5.0 + r.Float64()*195.0 // $5 to $200
			}
		}

		// Sequence gap injection
		s.seqMu.Lock()
		curSeq := s.seqMap[seqKey]
		increment := int64(1)
		if r.Float64() < gapRate {
			increment = int64(r.Intn(3) + 2) // Skip 2 or 3 sequence slots
		}
		newSeq := curSeq + increment
		s.seqMap[seqKey] = newSeq
		s.seqMu.Unlock()

		event.SequenceID = newSeq
		event.Checksum = event.CalculateChecksum()

		// Checksum corruption injection
		if r.Float64() < corruptRate {
			event.Checksum = event.Checksum + "-corrupted"
		}

		// Marshal event data and send to Kafka
		payload, err := json.Marshal(event)
		if err != nil {
			log.Printf("[Producer] Failed to marshal event: %v", err)
			continue
		}

		msg := kafka.Message{
			Key:   []byte(seqKey),
			Value: payload,
			Time:  time.Now(),
		}

		err = s.writer.WriteMessages(context.Background(), msg)
		if err != nil {
			log.Printf("[Producer] Failed to write message to Kafka: %v", err)
		} else {
			log.Printf("[Producer] Published event %s (Type: %s, Seq: %d, Key: %s, Anomalous: %t)",
				event.EventID, event.Type, event.SequenceID, seqKey, r.Float64() < anomalyRate)
		}
	}
}

func (s *ProducerServer) handleHealth(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	status, err := s.kafkaClient.HealthCheck(ctx)
	if err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		json.NewEncoder(w).Encode(map[string]interface{}{
			"status": "unhealthy",
			"error":  err.Error(),
		})
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(status)
}

func (s *ProducerServer) handleManualEvent(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var event models.Event
	err := json.NewDecoder(r.Body).Decode(&event)
	if err != nil {
		http.Error(w, "Malformed request body", http.StatusBadRequest)
		return
	}

	// Default fields if omitted
	if event.EventID == "" {
		event.EventID = fmt.Sprintf("evt-man-%08x", rand.Uint32())
	}
	if event.Timestamp.IsZero() {
		event.Timestamp = time.Now().UTC()
	}
	if event.Type == "" {
		event.Type = "telemetry"
	}

	// Handle sequence counting manually for manual injector
	var seqKey string
	if event.Type == "telemetry" {
		if event.DeviceID == "" {
			event.DeviceID = "sensor-manual"
		}
		seqKey = event.DeviceID
	} else {
		if event.AccountID == "" {
			event.AccountID = "ACC-MANUAL"
		}
		seqKey = event.AccountID
	}

	if event.SequenceID == 0 {
		s.seqMu.Lock()
		s.seqMap[seqKey]++
		event.SequenceID = s.seqMap[seqKey]
		s.seqMu.Unlock()
	}

	// Calculate checksum if not manually input
	if event.Checksum == "" {
		event.Checksum = event.CalculateChecksum()
	}

	payload, err := json.Marshal(event)
	if err != nil {
		http.Error(w, "Failed to marshal payload", http.StatusInternalServerError)
		return
	}

	msg := kafka.Message{
		Key:   []byte(seqKey),
		Value: payload,
		Time:  time.Now(),
	}

	err = s.writer.WriteMessages(r.Context(), msg)
	if err != nil {
		log.Printf("[Producer] Manual publish failed: %v", err)
		http.Error(w, "Kafka publish failed: "+err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status":   "published",
		"event_id": event.EventID,
		"event":    event,
	})
}

func (s *ProducerServer) handleSimulatorSettings(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		s.settingsMu.RLock()
		defer s.settingsMu.RUnlock()

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(s.settings)
		return
	}

	if r.Method == http.MethodPost {
		var req models.SimulatorSettings
		err := json.NewDecoder(r.Body).Decode(&req)
		if err != nil {
			http.Error(w, "Invalid configuration fields", http.StatusBadRequest)
			return
		}

		s.settingsMu.Lock()
		wasRunning := s.settings.Running

		// Update fields if within valid ranges
		if req.IntervalMs > 50 {
			s.settings.IntervalMs = req.IntervalMs
		}
		if req.AnomalyRate >= 0.0 && req.AnomalyRate <= 1.0 {
			s.settings.AnomalyRate = req.AnomalyRate
		}
		if req.CorruptRate >= 0.0 && req.CorruptRate <= 1.0 {
			s.settings.CorruptRate = req.CorruptRate
		}
		if req.GapRate >= 0.0 && req.GapRate <= 1.0 {
			s.settings.GapRate = req.GapRate
		}
		if req.EventTypeMix == "telemetry" || req.EventTypeMix == "transaction" || req.EventTypeMix == "both" {
			s.settings.EventTypeMix = req.EventTypeMix
		}

		s.settings.Running = req.Running
		isCurrentlyRunning := s.settings.Running
		s.settingsMu.Unlock()

		// Start or Stop simulation routines based on requested state transition
		if !wasRunning && isCurrentlyRunning {
			s.StartSimulation()
		} else if wasRunning && !isCurrentlyRunning {
			s.StopSimulation()
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]interface{}{
			"status":   "settings_updated",
			"settings": s.settings,
		})
		return
	}

	http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
}
