import { Injectable, Logger, OnModuleDestroy } from '@nestjs/common';
import {
  RealtimeResult,
  RealtimeSttSession,
  RealtimeToken,
  RealtimeUtterance,
  RealtimeUtteranceBuffer,
} from '@soniox/node';
import { SonioxNodeClient, SttSessionConfig } from '@soniox/node';
import { Observable, Subject } from 'rxjs';

export type SonioxTokenPayload = {
  text: string;
  isFinal: boolean;
  speaker?: string;
  language?: string;
  confidence: number;
  startMs?: number;
  endMs?: number;
  translationStatus?: 'none' | 'original' | 'translation';
  sourceLanguage?: string;
};

export type SonioxSegmentPayload = {
  speaker?: string;
  language?: string;
  text: string;
  isFinal: boolean;
  startMs?: number;
  endMs?: number;
  tokens: SonioxTokenPayload[];
};

export type SonioxTranscriptPayload = {
  sessionId: string;
  type: 'result' | 'endpoint' | 'finished' | 'session-stopped';
  isFinal: boolean;
  text: string;
  finalAudioProcMs?: number;
  totalAudioProcMs?: number;
  segments: SonioxSegmentPayload[];
  tokens: SonioxTokenPayload[];
};

export type SonioxErrorPayload = {
  sessionId: string;
  message: string;
};

type SonioxSessionContext = {
  session: RealtimeSttSession;
  utteranceBuffer: RealtimeUtteranceBuffer;
};

@Injectable()
export class SonioxService implements OnModuleDestroy {
  private readonly logger = new Logger(SonioxService.name);

  private readonly sonioxWsUrl = process.env.SONIOX_WS_URL ?? '';
  private readonly sonioxApiKey = process.env.SONIOX_API_KEY ?? '';
  private readonly sonioxModel = process.env.SONIOX_MODEL ?? 'stt-rt-preview';
  private readonly sonioxAudioFormat = 'pcm_s16le';
  private readonly sonioxSampleRate = Number(16000);
  private readonly sonioxNumChannels = Number(1);

  private client?: SonioxNodeClient;
  private readonly sessions = new Map<string, SonioxSessionContext>();
  private readonly pendingSessionStarts = new Map<string, Promise<void>>();

  private transcriptionSubject = new Subject<SonioxTranscriptPayload>();
  private errorSubject = new Subject<SonioxErrorPayload>();
  private sessionStartedSubject = new Subject<{ sessionId: string }>();
  private sessionStoppedSubject = new Subject<{ sessionId: string }>();

  public get transcriptionChunk$(): Observable<SonioxTranscriptPayload> {
    return this.transcriptionSubject.asObservable();
  }

  public get error$(): Observable<SonioxErrorPayload> {
    return this.errorSubject.asObservable();
  }

  public get sessionStarted$(): Observable<{ sessionId: string }> {
    return this.sessionStartedSubject.asObservable();
  }

  public get sessionStopped$(): Observable<{ sessionId: string }> {
    return this.sessionStoppedSubject.asObservable();
  }

  getActiveSessionIds(): string[] {
    return Array.from(this.sessions.keys());
  }

  async onModuleDestroy(): Promise<void> {
    const sessionIds = Array.from(this.sessions.keys());
    for (const sessionId of sessionIds) {
      await this.stopSession(sessionId);
    }

    this.transcriptionSubject.complete();
    this.errorSubject.complete();
    this.sessionStartedSubject.complete();
    this.sessionStoppedSubject.complete();
  }

  async processAudioChunk(sessionId: string, audio: Uint8Array): Promise<void> {
    if (!sessionId || audio.length === 0) {
      return;
    }

    if (!this.client) {
      if (!this.sonioxApiKey) {
        this.logger.warn(
          'SONIOX_API_KEY is missing. Soniox realtime processing is disabled.',
        );
        return;
      }

      this.client = new SonioxNodeClient({
        api_key: this.sonioxApiKey,
        realtime: { ws_base_url: this.sonioxWsUrl },
      });
    }

    if (!this.sessions.has(sessionId)) {
      if (!this.pendingSessionStarts.has(sessionId)) {
        const pending = this.startSession(sessionId).finally(() => {
          this.pendingSessionStarts.delete(sessionId);
        });
        this.pendingSessionStarts.set(sessionId, pending);
      }

      try {
        await this.pendingSessionStarts.get(sessionId);
      } catch (err) {
        const message = err instanceof Error ? err.message : String(err);
        this.emitError({ sessionId, message });
        return;
      }
    }

    const context = this.sessions.get(sessionId);
    if (!context) {
      return;
    }

    try {
      context.session.sendAudio(audio);
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      this.logger.warn(
        `sendAudio failed for ${sessionId}; dropping session: ${message}`,
      );
      this.sessions.delete(sessionId);
      this.emitError({ sessionId, message });
    }
  }

  async stopSession(sessionId: string): Promise<void> {
    const pending = this.pendingSessionStarts.get(sessionId);
    if (pending) {
      await pending.catch(() => {
        // Ignore pending connect failures during shutdown.
      });
    }

    const context = this.sessions.get(sessionId);
    if (!context) {
      return;
    }

    this.sessions.delete(sessionId);
    this.pendingSessionStarts.delete(sessionId);

    try {
      await context.session.finish();
    } catch {
      context.session.close();
    }

    this.emitTranscript({
      sessionId,
      type: 'session-stopped',
      isFinal: true,
      text: '',
      segments: [],
      tokens: [],
    });
    this.sessionStoppedSubject.next({ sessionId });
  }

  private async startSession(sessionId: string): Promise<void> {
    if (!this.client || this.sessions.has(sessionId)) {
      return;
    }

    const config: SttSessionConfig = {
      model: this.sonioxModel,
      audio_format: this.sonioxAudioFormat,
      sample_rate: this.sonioxSampleRate,
      num_channels: this.sonioxNumChannels,
      enable_speaker_diarization: true,
      enable_endpoint_detection: true,
      language_hints: ['en'],
      language_hints_strict: true,
      enable_language_identification: false,
    };

    const session = this.client.realtime.stt(config);
    const utteranceBuffer = new RealtimeUtteranceBuffer();

    session.on('connected', () => {
      this.logger.log(`Soniox session connected: ${sessionId}`);
      this.sessionStartedSubject.next({ sessionId });
    });

    session.on('result', (result: RealtimeResult) => {
      utteranceBuffer.addResult(result);
      this.emitTranscript(this.toResultPayload(sessionId, result));
    });

    session.on('endpoint', () => {
      const utterance = utteranceBuffer.markEndpoint();
      if (!utterance) {
        return;
      }

      this.emitTranscript(
        this.toUtterancePayload(sessionId, 'endpoint', utterance),
      );
    });

    session.on('finished', () => {
      const trailing = utteranceBuffer.markEndpoint();
      if (trailing) {
        this.emitTranscript(
          this.toUtterancePayload(sessionId, 'finished', trailing),
        );
      }

      this.sessions.delete(sessionId);
      this.sessionStoppedSubject.next({ sessionId });
      this.logger.log(`Soniox session finished: ${sessionId}`);
    });

    session.on('error', (error: unknown) => {
      const message = error instanceof Error ? error.message : String(error);
      this.sessions.delete(sessionId);
      this.emitError({ sessionId, message });
      this.logger.error(`Soniox session error (${sessionId}): ${message}`);
    });

    await session.connect();
    this.sessions.set(sessionId, { session, utteranceBuffer });
  }

  private mapTokens(tokens: RealtimeToken[]): SonioxTokenPayload[] {
    return tokens.map((token) => ({
      text: token.text,
      isFinal: token.is_final,
      speaker: token.speaker,
      language: token.language,
      confidence: token.confidence,
      startMs: token.start_ms,
      endMs: token.end_ms,
      translationStatus: token.translation_status,
      sourceLanguage: token.source_language,
    }));
  }

  private groupTokens(tokens: SonioxTokenPayload[]): SonioxSegmentPayload[] {
    const segments: SonioxSegmentPayload[] = [];

    for (const token of tokens) {
      const previous = segments[segments.length - 1];

      if (
        previous &&
        previous.speaker === token.speaker &&
        previous.language === token.language
      ) {
        previous.tokens.push(token);
        previous.text += token.text;
        previous.endMs = token.endMs ?? previous.endMs;
        previous.isFinal = previous.isFinal && token.isFinal;
        continue;
      }

      segments.push({
        speaker: token.speaker,
        language: token.language,
        text: token.text,
        isFinal: token.isFinal,
        startMs: token.startMs,
        endMs: token.endMs,
        tokens: [token],
      });
    }

    return segments;
  }

  private toResultPayload(
    sessionId: string,
    result: RealtimeResult,
  ): SonioxTranscriptPayload {
    const tokens = this.mapTokens(result.tokens);
    const segments = this.groupTokens(tokens);

    return {
      sessionId,
      type: 'result',
      isFinal: false,
      text: tokens
        .map((token) => token.text)
        .join('')
        .trim(),
      finalAudioProcMs: result.final_audio_proc_ms,
      totalAudioProcMs: result.total_audio_proc_ms,
      segments,
      tokens,
    };
  }

  private toUtterancePayload(
    sessionId: string,
    type: 'endpoint' | 'finished',
    utterance: RealtimeUtterance,
  ): SonioxTranscriptPayload {
    const tokens = this.mapTokens(utterance.tokens || []);
    const segments = (utterance.segments || []).map((segment) => ({
      speaker: segment.speaker,
      language: segment.language,
      text: segment.text,
      isFinal: true,
      startMs: segment.start_ms,
      endMs: segment.end_ms,
      tokens: this.mapTokens(segment.tokens || []),
    }));

    return {
      sessionId,
      type,
      isFinal: true,
      text: utterance.text.trim(),
      finalAudioProcMs: utterance.final_audio_proc_ms,
      totalAudioProcMs: utterance.total_audio_proc_ms,
      segments,
      tokens,
    };
  }

  private emitTranscript(payload: SonioxTranscriptPayload): void {
    this.transcriptionSubject.next(payload);
  }

  private emitError(payload: SonioxErrorPayload): void {
    this.errorSubject.next(payload);
  }
}
