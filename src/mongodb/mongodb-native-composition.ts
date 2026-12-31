import { MongoInfrastructureService } from './mongodb-infrastructure.service';
import { isMongoNativeWrite, MongoNativeWrite } from './mongodb-native-write';

// Captured originals are invoked with the validated receiver via .call.
// oxlint-disable-next-line typescript/unbound-method
const infrastructureClient = MongoInfrastructureService.prototype.getClient;
const infrastructureDatabase =
  // oxlint-disable-next-line typescript/unbound-method
  MongoInfrastructureService.prototype.getDatabaseName;

export function validateNativeComposition(
  nativeWrite?: MongoNativeWrite,
  infrastructure?: MongoInfrastructureService,
): MongoInfrastructureService | undefined {
  if (nativeWrite === undefined && infrastructure === undefined) {
    return undefined;
  }

  if (
    !isMongoNativeWrite(nativeWrite) ||
    !Object.isFrozen(nativeWrite) ||
    !MongoInfrastructureService.isConcrete(infrastructure) ||
    process.env.MONGODB_EXPERIMENTAL_GROUP_COMMIT === 'true' ||
    process.env.MONGODB_UNSAFE_ENABLE_SCAVENGE === 'true' ||
    infrastructureClient.call(infrastructure) !== nativeWrite.client ||
    infrastructureDatabase.call(infrastructure) !== nativeWrite.database ||
    infrastructure.getClient() !== nativeWrite.client ||
    infrastructure.getDatabaseName() !== nativeWrite.database
  ) {
    throw new Error('Invalid or incompatible native Mongo write dependency');
  }

  return infrastructure;
}
