package services

import (
	"bytes"
	"context"
	"encoding/base64"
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
	recallAPIBaseURL string
	recallAPIKey     string
	webSocketURL     string
	webhookAuthKey   string
	realtimeEvents   []string
	requestTimeout   time.Duration
	httpClient       *http.Client
	audioPublisher   AudioChunkPublisher

	mu          sync.Mutex
	eventCounts map[string]int

	// participantMu guards per-session participant index assignment.
	participantMu      sync.Mutex
	participantIndices map[string]map[string]int // sessionID -> (rawParticipantID -> index)
	participantNextIdx map[string]int            // sessionID -> next sequential index
}

// NewRecallService constructs a RecallService with configuration-derived defaults.
func NewRecallService(cfg config.RecallConfig) *RecallService {
	return &RecallService{
		recallAPIBaseURL:   strings.TrimRight(cfg.RecallAPIBaseURL, "/"),
		recallAPIKey:       cfg.RecallAPIKey,
		webSocketURL:       cfg.WebSocketURL,
		webhookAuthKey:     cfg.WebhookAuthKey,
		realtimeEvents:     slices.Clone(cfg.RealtimeEvents),
		requestTimeout:     cfg.RequestTimeout,
		httpClient:         &http.Client{Timeout: cfg.RequestTimeout},
		audioPublisher:     NewAudioChunkPublisher(cfg),
		eventCounts:        map[string]int{},
		participantIndices: map[string]map[string]int{},
		participantNextIdx: map[string]int{},
	}
}

// CreateBot creates a bot in Recall and subscribes the bot to this service's
// public WebSocket endpoint for realtime events.
func (s *RecallService) CreateBot(ctx context.Context, req dto.CreateBotRequest) (*dto.CreateBotResponse, error) {
	meetingURL := strings.TrimSpace(req.MeetingURL)
	if meetingURL == "" {
		return nil, fmt.Errorf("meeting_url is required")
	}

	events := req.Events
	if len(events) == 0 {
		events = slices.Clone(s.realtimeEvents)
	}

	realtimeURL, err := s.realtimeEndpointURL()
	if err != nil {
		return nil, err
	}

	botName := strings.TrimSpace(req.BotName)
	if botName == "" {
		botName = "Audio-Streamer-Bot"
	}

	audioMixedRaw := map[string]any{}
	if req.RecordingConfig != nil && req.RecordingConfig.AudioMixedRaw != nil {
		audioMixedRaw = req.RecordingConfig.AudioMixedRaw
	}

	audioSeparateRaw := map[string]any{}
	if req.RecordingConfig != nil && req.RecordingConfig.AudioSeparateRaw != nil {
		audioSeparateRaw = req.RecordingConfig.AudioSeparateRaw
	}

	realtimeEndpoints := make([]map[string]any, 0)
	if req.RecordingConfig != nil && len(req.RecordingConfig.RealtimeEndpoints) > 0 {
		realtimeEndpoints = make([]map[string]any, 0, len(req.RecordingConfig.RealtimeEndpoints))
		for _, ep := range req.RecordingConfig.RealtimeEndpoints {
			endpointType := strings.TrimSpace(ep.Type)
			if endpointType == "" {
				endpointType = "websocket"
			}

			endpointURL := strings.TrimSpace(ep.URL)
			if endpointURL == "" {
				endpointURL = realtimeURL
			}

			endpointEvents := ep.Events
			if len(endpointEvents) == 0 {
				endpointEvents = slices.Clone(events)
			}

			realtimeEndpoints = append(realtimeEndpoints, map[string]any{
				"type":   endpointType,
				"url":    endpointURL,
				"events": endpointEvents,
			})
		}
	} else {
		realtimeEndpoints = append(realtimeEndpoints, map[string]any{
			"type":   "websocket",
			"url":    realtimeURL,
			"events": events,
		})
	}

	payload := map[string]any{
		"meeting_url": meetingURL,
		"bot_name":    botName,
		"recording_config": map[string]any{
			"audio_mixed_raw":    audioMixedRaw,
			"audio_separate_raw": audioSeparateRaw,
			"realtime_endpoints": realtimeEndpoints,
		},
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("marshal create bot payload: %w", err)
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, s.joinPath("bot"), bytes.NewReader(body))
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
		audioSourceID := "mixed"
		if err := s.audioPublisher.PublishAudioChunk(fallbackBotID, audioSourceID, payload); err != nil {
			slog.Warn("failed to publish audio chunk",
				"bot_id", fallbackBotID,
				"audio_source_id", audioSourceID,
				"audio_bytes", len(payload),
				"error", err,
			)
		}

		result := &dto.RealtimeProcessResult{
			Event:           "audio_mixed_raw.data",
			BotID:           fallbackBotID,
			AudioSourceID:   audioSourceID,
			AudioSourceName: "mixed",
			AudioBytes:      len(payload),
			Details:         "binary audio frame",
			AudioChunk:      payload,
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
		audioChunk, eventBotID, _, _, err := decodeAudioChunkFromRealtimeData(env.Data)
		if err != nil {
			return nil, fmt.Errorf("decode %s payload: %w", env.Event, err)
		}

		if eventBotID != "" {
			result.BotID = eventBotID
		}
		result.AudioSourceID = "mixed"
		result.AudioSourceName = "mixed"

		if len(audioChunk) == 0 {
			result.Details = "audio event without buffer"
			break
		}

		if err := s.audioPublisher.PublishAudioChunk(result.BotID, result.AudioSourceID, audioChunk); err != nil {
			slog.Warn("failed to publish audio chunk",
				"bot_id", result.BotID,
				"audio_source_id", result.AudioSourceID,
				"audio_bytes", len(audioChunk),
				"error", err,
			)
		}

		result.AudioChunk = audioChunk
		result.AudioBytes = len(audioChunk)
		result.Details = "base64 audio frame (mixed)"

	case "audio_separate_raw.data":
		audioChunk, eventBotID, rawParticipantID, audioSourceName, err := decodeAudioChunkFromRealtimeData(env.Data)
		if err != nil {
			return nil, fmt.Errorf("decode %s payload: %w", env.Event, err)
		}

		if eventBotID != "" {
			result.BotID = eventBotID
		}

		// Assign a stable sequential index (1-based) to each unique participant
		// within this session so NATS subjects and WAV files are predictably named
		// (participant_1, participant_2, ...) rather than opaque UUIDs/integers.
		participantIdx := s.getOrAssignParticipantIndex(result.BotID, rawParticipantID)
		result.AudioSourceID = fmt.Sprintf("participant_%d", participantIdx)
		result.AudioParticipantID = rawParticipantID
		result.AudioSourceName = firstNonEmpty(strings.TrimSpace(audioSourceName), rawParticipantID)

		if len(audioChunk) == 0 {
			result.Details = "audio event without buffer"
			break
		}

		if err := s.audioPublisher.PublishAudioChunk(result.BotID, result.AudioSourceID, audioChunk); err != nil {
			slog.Warn("failed to publish audio chunk",
				"bot_id", result.BotID,
				"audio_source_id", result.AudioSourceID,
				"audio_participant_id", result.AudioParticipantID,
				"audio_bytes", len(audioChunk),
				"error", err,
			)
		}

		result.AudioChunk = audioChunk
		result.AudioBytes = len(audioChunk)
		result.Details = fmt.Sprintf("base64 audio frame (participant_%d / %s)", participantIdx, rawParticipantID)
	default:
		result.Details = "event captured"
	}

	s.trackEvent(result.BotID, result.Event)
	return result, nil
}

// ClearSessionState removes per-session participant index tracking state.
// It should be called when a WebSocket session closes.
func (s *RecallService) ClearSessionState(sessionID string) {
	s.participantMu.Lock()
	defer s.participantMu.Unlock()
	delete(s.participantIndices, sessionID)
	delete(s.participantNextIdx, sessionID)
}

// getOrAssignParticipantIndex returns the sequential 1-based index for the
// given rawParticipantID within a session, assigning a new one if needed.
func (s *RecallService) getOrAssignParticipantIndex(sessionID, rawParticipantID string) int {
	s.participantMu.Lock()
	defer s.participantMu.Unlock()

	if s.participantIndices[sessionID] == nil {
		s.participantIndices[sessionID] = map[string]int{}
	}

	if idx, ok := s.participantIndices[sessionID][rawParticipantID]; ok {
		return idx
	}

	s.participantNextIdx[sessionID]++
	idx := s.participantNextIdx[sessionID]
	s.participantIndices[sessionID][rawParticipantID] = idx
	return idx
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
	apiKey := strings.TrimSpace(s.recallAPIKey)
	if apiKey == "" {
		return ""
	}
	if strings.HasPrefix(strings.ToLower(apiKey), "token ") {
		return apiKey
	}
	return "Token " + apiKey
}

func (s *RecallService) realtimeEndpointURL() (string, error) {
	u, err := url.Parse(s.webSocketURL)
	if err != nil {
		return "", fmt.Errorf("invalid PUBLIC_WS_URL: %w", err)
	}

	if s.webhookAuthKey != "" {
		q := u.Query()
		if q.Get("token") == "" {
			q.Set("token", s.webhookAuthKey)
			u.RawQuery = q.Encode()
		}
	}

	return u.String(), nil
}

func (s *RecallService) joinPath(p string) string {
	u, err := url.Parse(s.recallAPIBaseURL)
	if err != nil {
		return s.recallAPIBaseURL + p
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

func stringFromAny(v any) string {
	switch t := v.(type) {
	case string:
		return strings.TrimSpace(t)
	case float64:
		return fmt.Sprintf("%.0f", t)
	case int:
		return fmt.Sprintf("%d", t)
	case int64:
		return fmt.Sprintf("%d", t)
	case uint64:
		return fmt.Sprintf("%d", t)
	default:
		return ""
	}
}

func normalizeAudioSourceID(v string) string {
	trimmed := strings.TrimSpace(v)
	if trimmed == "" {
		return "mixed"
	}
	return trimmed
}

type realtimeAudioDataEnvelope struct {
	Data struct {
		Buffer      string `json:"buffer"`
		Participant struct {
			ID   any    `json:"id"`
			Name string `json:"name"`
		} `json:"participant"`
	} `json:"data"`
	Buffer string `json:"buffer"`
	Bot    struct {
		ID string `json:"id"`
	} `json:"bot"`
}

func decodeAudioChunkFromRealtimeData(raw json.RawMessage) ([]byte, string, string, string, error) {
	if len(raw) == 0 {
		return nil, "", "mixed", "mixed", nil
	}

	var payload realtimeAudioDataEnvelope
	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil, "", "", "", err
	}

	audioSourceID := normalizeAudioSourceID(stringFromAny(payload.Data.Participant.ID))
	audioSourceName := firstNonEmpty(strings.TrimSpace(payload.Data.Participant.Name), audioSourceID)

	b64 := firstNonEmpty(payload.Data.Buffer, payload.Buffer)
	if strings.TrimSpace(b64) == "" {
		return nil, payload.Bot.ID, audioSourceID, audioSourceName, nil
	}

	decoded, err := decodeBase64Audio(b64)
	if err != nil {
		return nil, payload.Bot.ID, audioSourceID, audioSourceName, err
	}

	return decoded, payload.Bot.ID, audioSourceID, audioSourceName, nil
}

func decodeBase64Audio(v string) ([]byte, error) {
	v = strings.TrimSpace(v)
	if v == "" {
		return nil, nil
	}
	if idx := strings.Index(v, ","); idx > 0 && strings.Contains(v[:idx], ";base64") {
		v = v[idx+1:]
	}

	decoders := []*base64.Encoding{
		base64.StdEncoding,
		base64.RawStdEncoding,
		base64.URLEncoding,
		base64.RawURLEncoding,
	}

	var lastErr error
	for _, enc := range decoders {
		decoded, err := enc.DecodeString(v)
		if err == nil {
			return decoded, nil
		}
		lastErr = err
	}

	return nil, lastErr
}

// Close gracefully releases service resources.
func (s *RecallService) Close() error {
	if s.audioPublisher == nil {
		return nil
	}
	return s.audioPublisher.Close()
}
