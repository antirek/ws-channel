import {Levels, LevelState, isReady} from '@mobilon/ws-channel-protocol';

export type LevelsListener = (levels: Levels, ready: boolean) => void;

export class LevelController {
  private levels: Levels = {
    transport: 'down',
    protocol: 'down',
    service: 'down',
  };
  private listeners = new Set<LevelsListener>();

  getSnapshot(): Levels {
    return {...this.levels};
  }

  get ready(): boolean {
    return isReady(this.levels);
  }

  onChange(fn: LevelsListener): () => void {
    this.listeners.add(fn);
    return () => this.listeners.delete(fn);
  }

  set(partial: Partial<Levels>): void {
    const next = {...this.levels, ...partial};

    // Cascade rules
    if (next.transport === 'down') {
      next.protocol = 'down';
      next.service = 'down';
    } else if (next.protocol === 'down') {
      next.service = 'down';
    }

    const changed =
      next.transport !== this.levels.transport ||
      next.protocol !== this.levels.protocol ||
      next.service !== this.levels.service;

    this.levels = next;
    if (changed) {
      const ready = isReady(this.levels);
      for (const fn of this.listeners) {
        fn(this.getSnapshot(), ready);
      }
    }
  }

  setOne(key: keyof Levels, value: LevelState): void {
    this.set({[key]: value});
  }
}
