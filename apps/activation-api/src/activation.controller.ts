import { Body, Controller, Get, HttpCode, Param, Post } from '@nestjs/common';
import { ActivationService } from './activation.service';
import { SimulateFailure } from '../../../../libs/contracts/src';

@Controller('activations')
export class ActivationController {
  constructor(private readonly service: ActivationService) {}

  @Post()
  @HttpCode(202)
  async create(
    @Body() body: { customerId: string; planId: string; simulateFailure?: SimulateFailure },
  ) {
    return this.service.createActivation(body.customerId, body.planId, body.simulateFailure ?? 'none');
  }

  @Get(':id')
  async findOne(@Param('id') id: string) {
    return this.service.getActivation(id);
  }
}
