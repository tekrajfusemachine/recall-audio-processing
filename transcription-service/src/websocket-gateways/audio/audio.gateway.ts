import { Logger, OnModuleDestroy } from '@nestjs/common';
import type {
  OnGatewayConnection,
  OnGatewayDisconnect,
  OnGatewayInit,
} from '@nestjs/websockets';
import { WebSocketGateway, WebSocketServer } from '@nestjs/websockets';
import { Server, Socket } from 'socket.io';
import { Subscription } from 'rxjs';
import { NatsService } from '../services/nat.service';
import { SonioxService } from '../services/soniox.service';

@WebSocketGateway({
  transports: ['websocket'],
  cors: true,
  namespace: 'audio',
  path: '/save-audio',
})
export class AudioGateway
  implements
    OnGatewayInit,
    OnGatewayConnection,
    OnGatewayDisconnect,
    OnModuleDestroy
{
  private readonly logger = new Logger(AudioGateway.name);
  @WebSocketServer() server!: Server;

  private readonly subscriptions = new Subscription();
  private readonly knownSourceIds = new Set<string>();

  constructor(
    private natService: NatsService,
    private sonioxService: SonioxService,
  ) {}

  afterInit(): void {
    this.logger.log('AudioGateway initialized.');

    void this.natService.connectToNat();

    this.subscriptions.add(
      this.natService.audioChunk$.subscribe(async (chunk) => {
        if (!this.knownSourceIds.has(chunk.sessionId)) {
          this.knownSourceIds.add(chunk.sessionId);
          this.server.emit('session-started', { sessionId: chunk.sessionId });
        }

        await this.sonioxService.processAudioChunk(
          chunk.sessionId,
          chunk.audio,
        );
      }),
    );

    this.subscriptions.add(
      this.sonioxService.transcriptionChunk$.subscribe((payload) => {
        this.server.emit('soniox-transcription', payload);
      }),
    );

    this.subscriptions.add(
      this.sonioxService.error$.subscribe((payload) => {
        this.server.emit('soniox-error', payload);
      }),
    );

    this.subscriptions.add(
      this.sonioxService.sessionStarted$.subscribe(({ sessionId }) => {
        if (!this.knownSourceIds.has(sessionId)) {
          this.knownSourceIds.add(sessionId);
          this.server.emit('session-started', { sessionId });
        }
      }),
    );

    this.subscriptions.add(
      this.sonioxService.sessionStopped$.subscribe(({ sessionId }) => {
        this.knownSourceIds.delete(sessionId);
      }),
    );
  }

  onModuleDestroy(): void {
    this.subscriptions.unsubscribe();
  }

  handleConnection(client: Socket): void {
    const active = this.sonioxService.getActiveSessionIds();

    for (const sessionId of active) {
      this.knownSourceIds.add(sessionId);
    }

    client.emit('sessions-list', { sessions: Array.from(this.knownSourceIds) });
    this.logger.log(
      `Client connected: ${client.id}; active sources=${this.knownSourceIds.size}`,
    );
  }

  handleDisconnect(client: Socket): void {
    this.logger.log(`Client disconnected: ${client.id}`);
  }
}
