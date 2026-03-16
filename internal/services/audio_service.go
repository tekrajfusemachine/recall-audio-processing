package services

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"path"
	"slices"
	"strings"
	"sync"
	"time"

	"recall-audio-processing/internal/config"
	"recall-audio-processing/internal/dto"
)

const (
	textMessage   = 1
	binaryMessage = 2
)

// RecallService orchestrates Recall bot creation and event processing.
type RecallService struct {
	apiBaseURL         string
	apiKey             string
	authScheme         string
	publicWebSocketURL string
	webSocketToken     string
	realtimeEvents     []string
	requestTimeout     time.Duration
	httpClient         *http.Client
	audioPublisher     AudioChunkPublisher

	mu          sync.Mutex
	eventCounts map[string]int
}

// NewRecallService constructs a RecallService with configuration-derived defaults.
func NewRecallService(cfg config.RecallConfig) *RecallService {
	return &RecallService{
		apiBaseURL:         strings.TrimRight(cfg.APIBaseURL, "/"),
		apiKey:             cfg.APIKey,
		authScheme:         strings.TrimSpace(cfg.AuthScheme),
		publicWebSocketURL: cfg.PublicWebSocketURL,
		webSocketToken:     cfg.WebSocketToken,
		realtimeEvents:     slices.Clone(cfg.RealtimeEvents),
		requestTimeout:     cfg.RequestTimeout,
		httpClient:         &http.Client{Timeout: cfg.RequestTimeout},
		audioPublisher:     NewAudioChunkPublisher(cfg),
		eventCounts:        map[string]int{},
	}
}

// CreateBot creates a bot in Recall and subscribes the bot to this service's
// public WebSocket endpoint for realtime events.
func (s *RecallService) CreateBot(ctx context.Context, req dto.CreateBotRequest) (*dto.CreateBotResponse, error) {
	meetingURL := strings.TrimSpace(req.MeetingURL)

	events := req.Events
	if len(events) == 0 {
		events = slices.Clone(s.realtimeEvents)
	}

	realtimeURL, err := s.realtimeEndpointURL()
	if err != nil {
		return nil, err
	}

	payload := map[string]any{
		"meeting_url": meetingURL,
		"recording_config": map[string]any{
			"audio_mixed_raw": map[string]any{},
			"transcript": map[string]any{
				"provider": "recallai_streaming",
			},
			"realtime_endpoints": []map[string]any{
				{
					"type":   "websocket",
					"url":    realtimeURL,
					"events": events,
				},
			},
		},
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("marshal create bot payload: %w", err)
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, s.joinPath("/bot"), bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("build create bot request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Authorization", s.authorizationHeader())

	httpResp, err := s.httpClient.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("calling Recall create bot API: %w", err)
	}
	defer httpResp.Body.Close()

	respBody, err := io.ReadAll(httpResp.Body)
	if err != nil {
		return nil, fmt.Errorf("read Recall create bot response: %w", err)
	}

	if httpResp.StatusCode < http.StatusOK || httpResp.StatusCode >= http.StatusMultipleChoices {
		return nil, fmt.Errorf("Recall create bot returned status=%d body=%s", httpResp.StatusCode, truncateString(string(respBody), 512))
	}

	var raw map[string]any
	if err := json.Unmarshal(respBody, &raw); err != nil {
		return nil, fmt.Errorf("decode Recall create bot response: %w", err)
	}

	botID := stringFromMap(raw, "id")
	if botID == "" {
		botID = stringFromMap(raw, "bot_id")
	}
	if botID == "" {
		return nil, fmt.Errorf("Recall create bot response did not include id")
	}

	status := stringFromMap(raw, "status")
	return &dto.CreateBotResponse{BotID: botID, Status: status, Raw: raw}, nil
}

// ProcessRealtimeMessage parses and classifies a Recall realtime event.
func (s *RecallService) ProcessRealtimeMessage(messageType int, payload []byte, fallbackBotID string) (*dto.RealtimeProcessResult, error) {
	if messageType == binaryMessage {
		if err := s.audioPublisher.PublishAudioChunk(fallbackBotID, payload); err != nil {
			slog.Warn("failed to publish audio chunk",
				"bot_id", fallbackBotID,
				"audio_bytes", len(payload),
				"error", err,
			)
		}

		result := &dto.RealtimeProcessResult{
			Event:      "audio_mixed_raw.data",
			BotID:      fallbackBotID,
			AudioBytes: len(payload),
			Details:    "binary audio frame",
		}
		s.trackEvent(result.BotID, result.Event)
		return result, nil
	}

	if messageType != textMessage {
		return nil, fmt.Errorf("unsupported websocket message type: %d", messageType)
	}

	var env dto.RealtimeEnvelope
	if err := json.Unmarshal(payload, &env); err != nil {
		return nil, fmt.Errorf("decode realtime payload: %w", err)
	}
	if env.Event == "" {
		return nil, fmt.Errorf("realtime payload missing event")
	}

	botID := env.BotID
	if botID == "" {
		botID = fallbackBotID
	}

	result := &dto.RealtimeProcessResult{Event: env.Event, BotID: botID}

	switch env.Event {
	case "transcript.data", "transcript.partial_data":
		var data dto.TranscriptData
		_ = json.Unmarshal(env.Data, &data)
		result.Details = truncateString(data.Text, 120)
	case "participant_events.join", "participant_events.leave", "participant_events.speech_on", "participant_events.speech_off":
		var data dto.ParticipantEvent
		_ = json.Unmarshal(env.Data, &data)
		result.Details = firstNonEmpty(data.Participant.Name, data.Participant.ID, "participant event")
	case "participant_events.chat_message":
		var data dto.ChatMessageData
		_ = json.Unmarshal(env.Data, &data)
		result.Details = truncateString(data.Message, 120)
	case "audio_mixed_raw.data":
		result.Details = "audio metadata event"
	default:
		result.Details = "event captured"
	}

	s.trackEvent(result.BotID, result.Event)
	return result, nil
}

// HandleLifecycleEvent logs lifecycle webhook events.
func (s *RecallService) HandleLifecycleEvent(event dto.LifecycleWebhook) error {
	var details dto.LifecycleBotData
	_ = json.Unmarshal(event.Data, &details)

	slog.Info("recall lifecycle event",
		"event", event.Event,
		"bot_id", details.BotID,
		"reason", details.Reason,
		"error", details.Error,
	)

	s.trackEvent(details.BotID, event.Event)
	return nil
}

func (s *RecallService) trackEvent(botID, event string) {
	if event == "" {
		return
	}

	key := event
	if botID != "" {
		key = botID + ":" + event
	}

	s.mu.Lock()
	s.eventCounts[key]++
	count := s.eventCounts[key]
	s.mu.Unlock()

	if count%100 == 0 {
		slog.Info("event_count", "key", key, "count", count)
	}
}

func (s *RecallService) authorizationHeader() string {
	scheme := s.authScheme
	if scheme == "" {
		scheme = "Token"
	}
	return scheme + " " + s.apiKey
}

func (s *RecallService) realtimeEndpointURL() (string, error) {
	u, err := url.Parse(s.publicWebSocketURL)
	if err != nil {
		return "", fmt.Errorf("invalid RECALL_PUBLIC_WS_URL: %w", err)
	}

	if s.webSocketToken != "" {
		q := u.Query()
		if q.Get("token") == "" {
			q.Set("token", s.webSocketToken)
			u.RawQuery = q.Encode()
		}
	}

	return u.String(), nil
}

func (s *RecallService) joinPath(p string) string {
	u, err := url.Parse(s.apiBaseURL)
	if err != nil {
		return s.apiBaseURL + p
	}
	u.Path = path.Join(u.Path, p)
	return u.String()
}

func stringFromMap(m map[string]any, key string) string {
	v, ok := m[key]
	if !ok {
		return ""
	}
	s, ok := v.(string)
	if !ok {
		return ""
	}
	return s
}

func truncateString(s string, max int) string {
	if max <= 0 || len(s) <= max {
		return s
	}
	return s[:max] + "..."
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

// Close gracefully releases service resources.
func (s *RecallService) Close() error {
	if s.audioPublisher == nil {
		return nil
	}
	return s.audioPublisher.Close()
}
