package unit_test

import (
	"bytes"
	"encoding/base64"
	"testing"

	"recall-audio-processing/internal/config"
	"recall-audio-processing/internal/services"
)

const (
	testTextMessage   = 1
	testBinaryMessage = 2
)

func TestProcessRealtimeMessage_DecodesBase64AudioEvent(t *testing.T) {
	svc := services.NewRecallService(config.RecallConfig{})
	rawAudio := []byte{0x01, 0x02, 0x03, 0x04}
	b64 := base64.StdEncoding.EncodeToString(rawAudio)

	payload := []byte(`{
		"event":"audio_mixed_raw.data",
		"data":{
			"data":{"buffer":"` + b64 + `"},
			"bot":{"id":"bot_from_payload"}
		}
	}`)

	result, err := svc.ProcessRealtimeMessage(testTextMessage, payload, "fallback_bot")
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if result == nil {
		t.Fatal("expected non-nil result")
	}
	if result.BotID != "bot_from_payload" {
		t.Fatalf("expected bot id bot_from_payload, got %q", result.BotID)
	}
	if result.AudioBytes != len(rawAudio) {
		t.Fatalf("expected audio bytes %d, got %d", len(rawAudio), result.AudioBytes)
	}
	if result.AudioSourceID != "mixed" {
		t.Fatalf("expected audio source mixed, got %q", result.AudioSourceID)
	}
	if !bytes.Equal(result.AudioChunk, rawAudio) {
		t.Fatalf("decoded audio mismatch: got %v want %v", result.AudioChunk, rawAudio)
	}
}

func TestProcessRealtimeMessage_BinaryAudioFrame(t *testing.T) {
	svc := services.NewRecallService(config.RecallConfig{})
	rawAudio := []byte{0x10, 0x20, 0x30}

	result, err := svc.ProcessRealtimeMessage(testBinaryMessage, rawAudio, "fallback_bot")
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if result == nil {
		t.Fatal("expected non-nil result")
	}
	if result.Event != "audio_mixed_raw.data" {
		t.Fatalf("expected event audio_mixed_raw.data, got %q", result.Event)
	}
	if result.AudioBytes != len(rawAudio) {
		t.Fatalf("expected audio bytes %d, got %d", len(rawAudio), result.AudioBytes)
	}
	if result.AudioSourceID != "mixed" {
		t.Fatalf("expected audio source mixed, got %q", result.AudioSourceID)
	}
	if !bytes.Equal(result.AudioChunk, rawAudio) {
		t.Fatalf("binary audio mismatch: got %v want %v", result.AudioChunk, rawAudio)
	}
}

func TestProcessRealtimeMessage_DecodesSeparateAudioPerParticipant(t *testing.T) {
	svc := services.NewRecallService(config.RecallConfig{})
	rawAudio := []byte{0x05, 0x06, 0x07}
	b64 := base64.StdEncoding.EncodeToString(rawAudio)

	payload := []byte(`{
		"event":"audio_separate_raw.data",
		"data":{
			"data":{
				"buffer":"` + b64 + `",
				"participant":{"id":42,"name":"Alice"}
			},
			"bot":{"id":"bot_separate"}
		}
	}`)

	result, err := svc.ProcessRealtimeMessage(testTextMessage, payload, "fallback_bot")
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if result == nil {
		t.Fatal("expected non-nil result")
	}
	if result.Event != "audio_separate_raw.data" {
		t.Fatalf("expected event audio_separate_raw.data, got %q", result.Event)
	}
	if result.BotID != "bot_separate" {
		t.Fatalf("expected bot id bot_separate, got %q", result.BotID)
	}
	// First participant seen gets index 1.
	if result.AudioSourceID != "participant_1" {
		t.Fatalf("expected audio source participant_1, got %q", result.AudioSourceID)
	}
	if result.AudioParticipantID != "42" {
		t.Fatalf("expected audio participant id 42, got %q", result.AudioParticipantID)
	}
	if result.AudioSourceName != "Alice" {
		t.Fatalf("expected audio source name Alice, got %q", result.AudioSourceName)
	}
	if result.AudioBytes != len(rawAudio) {
		t.Fatalf("expected audio bytes %d, got %d", len(rawAudio), result.AudioBytes)
	}
	if !bytes.Equal(result.AudioChunk, rawAudio) {
		t.Fatalf("decoded audio mismatch: got %v want %v", result.AudioChunk, rawAudio)
	}
}

func TestProcessRealtimeMessage_SeparateAudioAssignsSequentialIndices(t *testing.T) {
	svc := services.NewRecallService(config.RecallConfig{})
	rawAudio := []byte{0x01, 0x02}
	b64 := base64.StdEncoding.EncodeToString(rawAudio)

	makePayload := func(participantID, name string) []byte {
		return []byte(`{"event":"audio_separate_raw.data","data":{"data":{"buffer":"` + b64 + `","participant":{"id":"` + participantID + `","name":"` + name + `"}},"bot":{"id":"session_abc"}}}`)
	}

	r1, err := svc.ProcessRealtimeMessage(testTextMessage, makePayload("p-aaa", "Alice"), "fallback")
	if err != nil || r1 == nil {
		t.Fatalf("participant 1 error: %v", err)
	}
	r2, err := svc.ProcessRealtimeMessage(testTextMessage, makePayload("p-bbb", "Bob"), "fallback")
	if err != nil || r2 == nil {
		t.Fatalf("participant 2 error: %v", err)
	}
	r3, err := svc.ProcessRealtimeMessage(testTextMessage, makePayload("p-ccc", "Carol"), "fallback")
	if err != nil || r3 == nil {
		t.Fatalf("participant 3 error: %v", err)
	}
	// Same participant as r1 — must get the same index.
	r1again, err := svc.ProcessRealtimeMessage(testTextMessage, makePayload("p-aaa", "Alice"), "fallback")
	if err != nil || r1again == nil {
		t.Fatalf("participant 1 repeat error: %v", err)
	}

	if r1.AudioSourceID != "participant_1" {
		t.Errorf("Alice: want participant_1, got %q", r1.AudioSourceID)
	}
	if r2.AudioSourceID != "participant_2" {
		t.Errorf("Bob: want participant_2, got %q", r2.AudioSourceID)
	}
	if r3.AudioSourceID != "participant_3" {
		t.Errorf("Carol: want participant_3, got %q", r3.AudioSourceID)
	}
	if r1again.AudioSourceID != "participant_1" {
		t.Errorf("Alice repeat: want participant_1, got %q", r1again.AudioSourceID)
	}

	// ParticipantIDs carry the original raw IDs.
	if r1.AudioParticipantID != "p-aaa" {
		t.Errorf("Alice participant id: want p-aaa, got %q", r1.AudioParticipantID)
	}
}
