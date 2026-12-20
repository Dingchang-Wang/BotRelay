import { randomInt } from 'node:crypto';

export const PAIRING_TTL_MS = 60 * 60 * 1000;
const MAX_CODES = 3;
const MAX_SENDER_ATTEMPTS = 5;
const MAX_CODE_ATTEMPTS = 10;

export function newPairingCode() {
  return String(randomInt(100000, 1000000));
}

// Match Orca's private pairing flow. A process restart always invalidates the code.
export class Pairing {
  #issued = [];
  #attempts = new Map();
  #remaining = 0;
  #code = '';
  #expiresAt = 0;

  constructor(now) {
    this.now = now;
  }

  #prune() {
    const cutoff = this.now() - PAIRING_TTL_MS;
    this.#issued = this.#issued.filter((ts) => ts > cutoff);
    for (const [id, times] of this.#attempts) {
      const active = times.filter((ts) => ts > cutoff);
      if (active.length) this.#attempts.set(id, active);
      else this.#attempts.delete(id);
    }
    if (this.#expiresAt <= this.now()) this.invalidate();
  }

  issue() {
    this.#prune();
    if (this.#issued.length >= MAX_CODES) return false;
    let code;
    do { code = newPairingCode(); } while (code === this.#code);
    this.#code = code;
    this.#remaining = MAX_CODE_ATTEMPTS;
    this.#expiresAt = this.now() + PAIRING_TTL_MS;
    this.#issued.push(this.now());
    return true;
  }

  invalidate() {
    this.#code = '';
    this.#remaining = 0;
    this.#expiresAt = 0;
  }

  verify(userId, code) {
    this.#prune();
    const attempts = this.#attempts.get(userId) ?? [];
    if (!userId || !this.#code || attempts.length >= MAX_SENDER_ATTEMPTS) return false;
    if (code === this.#code) {
      this.invalidate();
      return true;
    }
    this.#attempts.set(userId, [...attempts, this.now()]);
    if (--this.#remaining <= 0) this.invalidate();
    return false;
  }

  snapshot() {
    this.#prune();
    return {
      pairingCode: this.#code,
      pairingExpiresAt: this.#expiresAt,
      pairingRetryAt: this.#issued.length >= MAX_CODES ? this.#issued[0] + PAIRING_TTL_MS : 0,
    };
  }
}
