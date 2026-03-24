import { Injectable, Logger, OnModuleDestroy } from '@nestjs/common';
import { connect } from '@nats-io/transport-node';
import {
  AckPolicy,
  DeliverPolicy,
  Consumer,
  ConsumerMessages,
  JsMsg,
  jetstream,
  JetStreamClient,
  JetStreamManager,
  jetstreamManager,
  StorageType,
  DiscardPolicy,
} from '@nats-io/jetstream';
import { NatsConnection } from '@nats-io/nats-core';
import { Subject, Observable } from 'rxjs';

export type NatsAudioChunk = {
  sessionId: string;
  subject: string;
  audio: Uint8Array;
};

type SerializedBuffer = {
  type: 'Buffer';
  data: number[];
};

@Injectable()
export class NatsService implements OnModuleDestroy {
  private readonly logger = new Logger(NatsService.name);

  private readonly natsUrl = process.env.NATS_URL || 'nats://localhost:4222';
  private readonly streamName = 'AUDIO_EVENTS';
  private readonly filterSubject = 'audio.chunk.>';
  private readonly durableName = 'AUDIO_TO_SONIOX_NEST';
  private readonly deliverPolicy = DeliverPolicy.All;

  private nc?: NatsConnection;
  private js?: JetStreamClient;
  private jsm?: JetStreamManager;
  private consumer?: Consumer;
  private messages?: ConsumerMessages;

  private loggedRawFallback = false;
  private isShuttingDown = false;

  private audioChunkSubject = new Subject<NatsAudioChunk>();

  public get audioChunk$(): Observable<NatsAudioChunk> {
    return this.audioChunkSubject.asObservable();
  }

  async onModuleDestroy(): Promise<void> {
    this.isShuttingDown = true;
    this.messages?.stop();
    this.audioChunkSubject.complete();

    if (this.nc) {
      try {
        await this.nc.drain();
      } catch {
        // Ignore drain errors during shutdown.
      }
    }
  }

  async connectToNat() {
    if (this.nc) {
      return;
    }

    try {
      this.nc = await connect({
        servers: this.natsUrl,
      });

      this.js = jetstream(this.nc);
      this.jsm = await jetstreamManager(this.nc);

      await this.ensureStream();
      await this.ensureDurableConsumer();

      this.consumer = await this.js.consumers.get(
        this.streamName,
        this.durableName,
      );
      this.messages = await this.consumer.consume();
      void this.consumeLoop();

      this.logger.log(
        `NATS JetStream Consumer initialized: ${this.streamName}/${this.durableName}`,
      );
    } catch (error) {
      this.logger.error('Failed to connect to NATS', error);
    }
  }

  private async ensureStream() {
    if (!this.jsm) return;

    try {
      await this.jsm.streams.info(this.streamName);
      // Stream already exists — never mutate subjects here; other publishers
      // may have registered broader patterns (e.g. audio.chunk.>) and merging
      // wildcard subjects causes NATS err_code 10052 overlap errors.
      this.logger.log(`Stream ${this.streamName} already exists.`);
    } catch {
      // Stream does not exist yet; create it.
      try {
        await this.jsm.streams.add({
          name: this.streamName,
          subjects: [this.filterSubject],
          discard: DiscardPolicy.Old,
          max_msgs: 100_000,
          storage: StorageType.File,
          max_msgs_per_subject: 100,
        });
        this.logger.log(`Stream ${this.streamName} created.`);
      } catch (err) {
        this.logger.error(`Failed to create stream ${this.streamName}:`, err);
      }
    }
  }

  private async ensureDurableConsumer(): Promise<void> {
    if (!this.jsm) {
      return;
    }

    try {
      const existingConsumer = await this.jsm.consumers.info(
        this.streamName,
        this.durableName,
      );
      const filterSubject = existingConsumer.config.filter_subject;
      const deliverPolicy = existingConsumer.config.deliver_policy;

      const subjectMatches = filterSubject === this.filterSubject;
      const deliverPolicyMatches = deliverPolicy === this.deliverPolicy;

      if (subjectMatches && deliverPolicyMatches) {
        return;
      }

      this.logger.warn(
        `Recreating durable consumer ${this.durableName} due to config mismatch (filter_subject=${filterSubject ?? 'n/a'}, deliver_policy=${deliverPolicy ?? 'n/a'})`,
      );
      await this.jsm.consumers.delete(this.streamName, this.durableName);
    } catch {
      // Consumer does not exist yet.
    }

    await this.jsm.consumers.add(this.streamName, {
      durable_name: this.durableName,
      ack_policy: AckPolicy.Explicit,
      deliver_policy: this.deliverPolicy,
      filter_subject: this.filterSubject,
    });
  }

  private async consumeLoop(): Promise<void> {
    if (!this.messages) {
      this.logger.warn('NATS consumer message iterator was not created.');
      return;
    }

    for await (const msg of this.messages) {
      if (this.isShuttingDown) {
        break;
      }

      try {
        const sessionId = this.getSessionIdFromSubject(msg.subject);
        const audio = this.decodeAudioChunk(msg);

        if (audio.length === 0) {
          msg.ack();
          continue;
        }

        this.audioChunkSubject.next({ sessionId, subject: msg.subject, audio });
        msg.ack();
      } catch (error) {
        this.logger.error('Failed to process NATS audio chunk', error);
        msg.nak();
      }
    }
  }

  private getSessionIdFromSubject(subject: string): string {
    const parts = subject.split('.');
    if (parts.length < 3) {
      return 'global';
    }

    // Keep the full suffix so publishers can encode
    // session/source in the subject after audio.chunk.
    return parts.slice(2).join('.') || 'global';
  }

  private decodeAudioChunk(message: JsMsg): Uint8Array {
    const data = message.data;

    if (!this.looksLikeJSON(data)) {
      return data;
    }

    try {
      const parsed = JSON.parse(Buffer.from(data).toString('utf-8')) as unknown;

      if (
        parsed &&
        typeof parsed === 'object' &&
        'data' in parsed &&
        (parsed as { data?: unknown }).data
      ) {
        return this.asUint8Array((parsed as { data: unknown }).data);
      }

      return this.asUint8Array(parsed);
    } catch {
      if (!this.loggedRawFallback) {
        this.logger.warn(
          'Received non-JSON payload from NATS; forwarding raw binary payload.',
        );
        this.loggedRawFallback = true;
      }

      return data;
    }
  }

  private asUint8Array(payload: unknown): Uint8Array {
    if (payload instanceof Uint8Array) {
      return payload;
    }

    if (
      payload &&
      typeof payload === 'object' &&
      'type' in payload &&
      'data' in payload
    ) {
      const candidate = payload as SerializedBuffer;
      if (candidate.type === 'Buffer' && Array.isArray(candidate.data)) {
        return Uint8Array.from(candidate.data);
      }
    }

    if (typeof payload === 'string') {
      return this.decodeBase64String(payload);
    }

    throw new Error('Unsupported payload format received from NATS');
  }

  private decodeBase64String(value: string): Uint8Array {
    const trimmed = value.trim();
    if (!trimmed) {
      return new Uint8Array();
    }

    const marker = ',';
    const markerIndex = trimmed.indexOf(marker);
    const base64Candidate =
      markerIndex > 0 && trimmed.slice(0, markerIndex).includes(';base64')
        ? trimmed.slice(markerIndex + 1)
        : trimmed;

    return new Uint8Array(Buffer.from(base64Candidate, 'base64'));
  }

  private looksLikeJSON(data: Uint8Array): boolean {
    for (let index = 0; index < data.length; index += 1) {
      const charCode = data[index];
      if (
        charCode === 32 ||
        charCode === 9 ||
        charCode === 10 ||
        charCode === 13
      ) {
        continue;
      }

      return charCode === 123 || charCode === 91;
    }

    return false;
  }
}
