import 'reflect-metadata';
import { Module } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { ActivationController } from './activation.controller';
import { ActivationService } from './activation.service';
import { ActivationGateway } from './activation.gateway';

@Module({
  controllers: [ActivationController],
  providers: [ActivationService, ActivationGateway],
})
class AppModule {}

async function bootstrap() {
  const app = await NestFactory.create(AppModule, { cors: true });
  await app.listen(3000);
}
bootstrap();
