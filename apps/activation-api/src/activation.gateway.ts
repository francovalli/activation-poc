import { WebSocketGateway, WebSocketServer } from '@nestjs/websockets';
import { Server } from 'socket.io';
import { EventEnvelope } from '../../../../libs/contracts/src';

@WebSocketGateway({ cors: { origin: '*' } })
export class ActivationGateway {
  @WebSocketServer()
  server!: Server;

  emitTimelineEvent(activationId: string, event: EventEnvelope) {
    this.server.emit('activation.timeline', { activationId, event });
  }
}
