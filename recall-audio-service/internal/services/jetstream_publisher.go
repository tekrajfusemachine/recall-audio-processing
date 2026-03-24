package services

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"time"

	"recall-audio-processing/internal/config"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

var subjectTokenSanitizer = regexp.MustCompile(`[^a-zA-Z0-9_-]`)

// AudioChunkPublisher publishes raw audio chunks for each session.
type AudioChunkPublisher interface {
	PublishAudioChunk(sessionID string, audioSourceID string, payload []byte) error
	Close() error
}

type nopAudioChunkPublisher struct{}

func (nopAudioChunkPublisher) PublishAudioChunk(_ string, _ string, _ []byte) error { return nil }
func (nopAudioChunkPublisher) Close() error                                         { return nil }

// JetStreamAudioPublisher lazily connects to NATS and publishes audio chunks.
type JetStreamAudioPublisher struct {
	enabled        bool
	url            string
	streamName     string
	subjectPrefix  string
	connectTimeout time.Duration
	publishTimeout time.Duration

	mu sync.Mutex
	nc *nats.Conn
	js jetstream.JetStream
}

// NewAudioChunkPublisher creates a publisher that uses NATS JetStream.
func NewAudioChunkPublisher(cfg config.RecallConfig) AudioChunkPublisher {
	if !cfg.NATSEnabled {
		return nopAudioChunkPublisher{}
	}

	return &JetStreamAudioPublisher{
		enabled:        true,
		url:            strings.TrimSpace(cfg.NATSURL),
		streamName:     strings.TrimSpace(cfg.NATSStreamName),
		subjectPrefix:  strings.TrimSpace(cfg.NATSSubjectPrefix),
		connectTimeout: cfg.NATSConnectTimeout,
		publishTimeout: cfg.NATSPublishTimeout,
	}
}

func (p *JetStreamAudioPublisher) PublishAudioChunk(sessionID string, audioSourceID string, payload []byte) error {
	if !p.enabled || len(payload) == 0 {
		return nil
	}
	if err := p.ensureConnected(); err != nil {
		return err
	}

	subject := p.buildSubject(sessionID, audioSourceID)
	ctx, cancel := context.WithTimeout(context.Background(), p.safePublishTimeout())
	defer cancel()

	if _, err := p.js.Publish(ctx, subject, payload); err != nil {
		return fmt.Errorf("publish audio chunk to %q: %w", subject, err)
	}
	slog.Info("Audio published",
		"sessionId", sessionID,
	)
	return nil
}

func (p *JetStreamAudioPublisher) Close() error {
	p.mu.Lock()
	nc := p.nc
	p.nc = nil
	p.js = nil
	p.mu.Unlock()

	if nc == nil {
		return nil
	}
	if err := nc.Drain(); err != nil {
		return fmt.Errorf("drain nats connection: %w", err)
	}
	return nil
}

func (p *JetStreamAudioPublisher) ensureConnected() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.js != nil {
		return nil
	}

	nc, err := nats.Connect(
		p.safeURL(),
		nats.Timeout(p.safeConnectTimeout()),
		nats.RetryOnFailedConnect(false),
	)
	if err != nil {
		return fmt.Errorf("connect nats: %w", err)
	}

	js, err := jetstream.New(nc)
	if err != nil {
		_ = nc.Drain()
		return fmt.Errorf("init jetstream client: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), p.safeConnectTimeout())
	defer cancel()

	if err := p.ensureStream(ctx, js); err != nil {
		_ = nc.Drain()
		return err
	}

	slog.Info("nats jetstream publisher initialized",
		"url", p.safeURL(),
		"stream", p.safeStreamName(),
		"subject_prefix", p.safeSubjectPrefix(),
	)

	p.nc = nc
	p.js = js
	return nil
}

func (p *JetStreamAudioPublisher) ensureStream(ctx context.Context, js jetstream.JetStream) error {
	streamName := p.safeStreamName()
	stream, err := js.Stream(ctx, streamName)
	if err == nil {
		info, infoErr := stream.Info(ctx)
		if infoErr != nil {
			return fmt.Errorf("lookup stream info %q: %w", streamName, infoErr)
		}

		probeSubject := p.buildSubject("session_probe", "source_probe")
		if streamHasMatchingSubject(info.Config.Subjects, probeSubject) {
			return nil
		}

		subjectPattern := p.streamSubjectPattern()
		if streamHasSubject(info.Config.Subjects, subjectPattern) {
			return nil
		}

		cfg := info.Config
		cfg.Subjects = append(cfg.Subjects, subjectPattern)
		if _, err := js.UpdateStream(ctx, cfg); err != nil {
			return fmt.Errorf("update stream %q subjects: %w", streamName, err)
		}

		slog.Info("updated nats jetstream stream subjects",
			"stream", streamName,
			"subject", subjectPattern,
		)
		return nil
	}
	if !errors.Is(err, jetstream.ErrStreamNotFound) {
		return fmt.Errorf("lookup stream %q: %w", streamName, err)
	}

	subjectPattern := p.streamSubjectPattern()

	_, err = js.CreateStream(ctx, jetstream.StreamConfig{
		Name:              streamName,
		Subjects:          []string{subjectPattern},
		Discard:           jetstream.DiscardOld,
		MaxMsgs:           100000,
		Storage:           jetstream.FileStorage,
		MaxMsgsPerSubject: 100,
	})
	if err != nil {
		return fmt.Errorf("create stream %q: %w", streamName, err)
	}

	slog.Info("created nats jetstream stream",
		"stream", streamName,
		"subject", subjectPattern,
	)
	return nil
}

func (p *JetStreamAudioPublisher) buildSubject(sessionID string, audioSourceID string) string {
	sessionToken := sanitizeSubjectToken(sessionID)
	audioSourceToken := sanitizeSubjectToken(audioSourceID)
	return p.safeSubjectPrefix() + "." + sessionToken + "." + audioSourceToken
}

func (p *JetStreamAudioPublisher) streamSubjectPattern() string {
	// We publish exactly: <prefix>.<session_id>.<audio_source_id>
	// Use a fixed two-token wildcard suffix to avoid overlap errors with
	// existing subjects such as "audio.chunk.*".
	return p.safeSubjectPrefix() + ".*.*"
}

func streamHasSubject(subjects []string, target string) bool {
	for _, s := range subjects {
		if s == target {
			return true
		}
	}
	return false
}

func streamHasMatchingSubject(subjects []string, subject string) bool {
	for _, pattern := range subjects {
		if subjectMatchesPattern(pattern, subject) {
			return true
		}
	}
	return false
}

func subjectMatchesPattern(pattern, subject string) bool {
	patternTokens := strings.Split(pattern, ".")
	subjectTokens := strings.Split(subject, ".")

	pi := 0
	si := 0
	for pi < len(patternTokens) && si < len(subjectTokens) {
		switch patternTokens[pi] {
		case ">":
			return true
		case "*":
			pi++
			si++
		default:
			if patternTokens[pi] != subjectTokens[si] {
				return false
			}
			pi++
			si++
		}
	}

	if pi < len(patternTokens) && patternTokens[pi] == ">" {
		return true
	}

	return pi == len(patternTokens) && si == len(subjectTokens)
}

func sanitizeSubjectToken(v string) string {
	v = strings.TrimSpace(v)
	if v == "" {
		return "unknown"
	}
	return subjectTokenSanitizer.ReplaceAllString(v, "_")
}

func (p *JetStreamAudioPublisher) safeURL() string {
	if strings.TrimSpace(p.url) == "" {
		return "nats://localhost:4222"
	}
	return p.url
}

func (p *JetStreamAudioPublisher) safeStreamName() string {
	if strings.TrimSpace(p.streamName) == "" {
		return "AUDIO_EVENTSS"
	}
	return p.streamName
}

func (p *JetStreamAudioPublisher) safeSubjectPrefix() string {
	if strings.TrimSpace(p.subjectPrefix) == "" {
		return "audio.chunk"
	}
	return p.subjectPrefix
}

func (p *JetStreamAudioPublisher) safeConnectTimeout() time.Duration {
	if p.connectTimeout <= 0 {
		return 2 * time.Second
	}
	return p.connectTimeout
}

func (p *JetStreamAudioPublisher) safePublishTimeout() time.Duration {
	if p.publishTimeout <= 0 {
		return 3 * time.Second
	}
	return p.publishTimeout
}
