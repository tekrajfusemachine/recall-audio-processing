package dto

import "encoding/json"

// CreateBotRequest asks this service to create a Recall bot for a meeting URL.
type CreateBotRequest struct {
	MeetingURL      string                    `json:"meeting_url"`
	BotName         string                    `json:"bot_name,omitempty"`
	Events          []string                  `json:"events,omitempty"`
	RecordingConfig *CreateBotRecordingConfig `json:"recording_config,omitempty"`
}

// CreateBotRecordingConfig captures Recall recording settings.
type CreateBotRecordingConfig struct {
	AudioMixedRaw     map[string]any              `json:"audio_mixed_raw,omitempty"`
	AudioSeparateRaw  map[string]any              `json:"audio_separate_raw,omitempty"`
	RealtimeEndpoints []CreateBotRealtimeEndpoint `json:"realtime_endpoints,omitempty"`
}

// CreateBotRealtimeEndpoint configures where Recall should send realtime events.
type CreateBotRealtimeEndpoint struct {
	Type   string   `json:"type,omitempty"`
	URL    string   `json:"url"`
	Events []string `json:"events,omitempty"`
}

// CreateBotResponse is returned to API clients after creating a Recall bot.
type CreateBotResponse struct {
	BotID  string         `json:"bot_id"`
	Status string         `json:"status,omitempty"`
	Raw    map[string]any `json:"raw,omitempty"`
}

// ErrorResponse is the standard JSON error envelope.
type ErrorResponse struct {
	Code    int    `json:"code"`
	Error   string `json:"error"`
	Details string `json:"details,omitempty"`
}

// RealtimeEnvelope models the incoming text-frame event wrapper over WebSocket.
type RealtimeEnvelope struct {
	Event     string          `json:"event"`
	Data      json.RawMessage `json:"data,omitempty"`
	BotID     string          `json:"bot_id,omitempty"`
	Timestamp string          `json:"timestamp,omitempty"`
}

// Participant identifies a meeting participant.
type Participant struct {
	ID    string `json:"id,omitempty"`
	Name  string `json:"name,omitempty"`
	Email string `json:"email,omitempty"`
}

// ParticipantEvent holds participant join/leave/speech events.
type ParticipantEvent struct {
	Participant Participant `json:"participant"`
}

// TranscriptData contains transcript message data.
type TranscriptData struct {
	Participant Participant `json:"participant,omitempty"`
	Text        string      `json:"text,omitempty"`
	IsFinal     bool        `json:"is_final,omitempty"`
	Language    string      `json:"language,omitempty"`
}

// ChatMessageData contains an in-meeting chat message.
type ChatMessageData struct {
	Participant Participant `json:"participant,omitempty"`
	Message     string      `json:"message,omitempty"`
}

// LifecycleWebhook is posted by Recall to the configured webhook URL.
type LifecycleWebhook struct {
	Event string          `json:"event"`
	Data  json.RawMessage `json:"data,omitempty"`
}

// LifecycleBotData captures common fields in lifecycle webhook payloads.
type LifecycleBotData struct {
	BotID  string `json:"bot_id,omitempty"`
	Reason string `json:"reason,omitempty"`
	Error  string `json:"error,omitempty"`
}

// RealtimeProcessResult describes what was extracted from an inbound event.
type RealtimeProcessResult struct {
	Event              string `json:"event"`
	BotID              string `json:"bot_id,omitempty"`
	AudioSourceID      string `json:"audio_source_id,omitempty"`
	AudioParticipantID string `json:"audio_participant_id,omitempty"`
	AudioSourceName    string `json:"audio_source_name,omitempty"`
	AudioBytes         int    `json:"audio_bytes,omitempty"`
	Details            string `json:"details,omitempty"`
	AudioChunk         []byte `json:"-"`
}
