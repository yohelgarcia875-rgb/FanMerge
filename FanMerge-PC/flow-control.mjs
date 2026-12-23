// FIFO for a single remote reader. Holding a SQL lease is not permission
// to start a request. Only the head of this queue can pass the host gate.
export class RemoteQueue {
  #tail = Promise.resolve();
  async acquire() {
    const previous = this.#tail;
    let release;
    this.#tail = new Promise(resolve => { release = resolve; });
    await previous;
    return release;
  }
}

export class LatencyControl {
  ema = 0;
  delay = 0;
  hold = 0;
  samples = 0;
  next = 0;

  interval(base) { return Math.max(300, base, this.delay); }

  observe(ms, base, pressure = false) {
    if (!pressure && (!Number.isFinite(ms) || ms < 1 || ms > 240000)) return;
    const spike = this.samples >= 3 && ms > 2.2 * this.ema;
    if (pressure || spike) {
      this.delay = Math.min(10000, Math.ceil(this.interval(base) * 2.5));
      this.hold = 15;
      this.next = Date.now() + this.delay;
    } else if (this.hold) {
      this.hold--;
    } else if (this.delay) {
      this.delay = Math.max(0, this.delay - 50);
      if (this.delay <= Math.max(300,base)) this.delay = 0;
    }
    if (!pressure) {
      // Clip spikes to limit distortion but adapt to a sustained change.
      this.ema = this.ema ? this.ema * 0.8 + Math.min(ms, this.ema * 3) * 0.2 : ms;
      this.samples++;
    }
  }
}

