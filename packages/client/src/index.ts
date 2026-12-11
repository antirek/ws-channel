export {WsChannel} from './channel';
export type {WsChannelOptions, TransportMode} from './channel';
export {LevelController} from './levels';
export {SharedSocketOwner, SharedOwnerRegistry} from './shared-owner';
export type {TabPort, SharedOwnerOptions} from './shared-owner';
export {
  NotReadyError,
  TimeoutError,
  ConnectionClosedError,
  ProtocolError,
} from './errors';
