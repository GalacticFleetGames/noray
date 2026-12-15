import { RelayEntry } from "./relay.entry.ts";
import { NetAddress } from "./net.address.ts";
import { UDPSocketPool } from "./udp.socket.pool.ts";
import { time } from "../utils.ts";
import { EventEmitter } from "node:events";
import logger from "../logger.ts";
import * as prometheus from "prom-client";
import { metricsRegistry } from "../metrics/metrics.registry.ts";

const log = logger.child({ name: "UDPRelayHandler" });

const relayDurationHistogram = new prometheus.Histogram({
  name: "noray_relay_duration",
  help: "Time it takes to relay a packet",
  registers: [metricsRegistry],
});

const relaySizeHistorgram = new prometheus.Histogram({
  name: "noray_relay_size",
  help: "Size of the packet being relayed",
  registers: [metricsRegistry],
});

const relayDropCounter = new prometheus.Counter({
  name: "noray_relay_drop_count",
  help: "Number of relay packets dropped",
  registers: [metricsRegistry],
});

const relayHeldCounter = new prometheus.Counter({
  name: "noray_relay_held_count",
  help: "Number of relay packets held back, because their target has not sent to the sender yet",
  registers: [metricsRegistry],
});

const activeRelayGauge = new prometheus.Gauge({
  name: "noray_relay_count",
  help: "Count of currently active relays",
  registers: [metricsRegistry],
});

export interface UDPRelayHandlerOptions {
  socketPool?: UDPSocketPool;
}

/**
 * Class implementing the actual relay logic.
 *
 * The relay handler keeps an internal table of relay entries and a socket pool.
 *
 * Whenever a new relay is added, the socket pool ensures that we have the
 * necessary local port allocated to listen for incoming traffic on that port.
 *
 * When traffic arrives on any of the listening ports, it is first checked in
 * the translation table. If there's an entry both for the sender AND target,
 * the traffic is forwarded as-is, through the port dedicated to the sender.
 *
 * Example: Port 1 is allocated for Host, port 2 is allocated for Client. When
 * we get a packet targeting port 1 from Client, we use port 2 to relay the data
 * to Host. This way, Client will always appear as Noray:2 to the Host.
 *
 * Traffic is only forwarded to a target that has already sent something to the
 * sender's port. Until then it is discarded. Some routers break the link for
 * good if a packet comes in from Noray:2 before Host has sent anything to
 * Noray:2, so each party's own packet has to pass its router first. Both
 * parties send repeatedly during their handshake, so this costs them a packet
 * or two.
 *
 * Dynamic relays are exempt, since nobody tells the target about their port.
 */
export class UDPRelayHandler extends EventEmitter {
  /**
   * Socket pool used for relays.
   */
  // TODO: Only public for testing, make `public readonly`
  public socketPool: UDPSocketPool;
  private _relayTable: RelayEntry[] = [];

  /**
   * The relays each relay has sent to. Keyed by entry and not by port, so that
   * a port's next owner starts from scratch.
   */
  private _sentTo = new WeakMap<RelayEntry, WeakSet<RelayEntry>>();

  /**
   * Relay table used for relaying.
   */
  public get relayTable(): RelayEntry[] {
    // HACK: Let's hope nobody modifies this; kinda don't want to copy it on
    // every return
    // TODO: Maybe return an interator?
    return this._relayTable;
  }

  constructor(options?: UDPRelayHandlerOptions) {
    super();

    this.socketPool = options?.socketPool ?? new UDPSocketPool();
  }

  /**
   * Create a relay entry.
   *
   * If there's already a relay for the address, returns that.
   * NOTE: This modifies the incoming relay and returns the same instance.
   *
   * @fires UDPRelayHandler#create
   */
  // TODO: Passing in a full relay object is confusing, accept only the relevant settings
  createRelay(relay: RelayEntry): RelayEntry {
    log.debug({ relay }, "Creating relay");
    if (this.hasRelay(relay)) {
      // We already have this relay entry
      log.trace({ relay }, "Relay already exists, ignoring");
      return this._relayTable.find((e) => e.equals(relay))!;
    }

    relay.port = this.socketPool.getPort();
    this.emit("create", relay);

    relay.lastReceived = time();
    relay.created = time();
    this._relayTable.push(relay);
    log.trace({ relay }, "Relay created");

    activeRelayGauge.inc();

    return relay;
  }

  /**
   * Check if relay already exists in the table.
   *
   * NOTE: This only compares the addresses, not the allocated port.
   */
  hasRelay(relay: RelayEntry): boolean {
    return this._relayTable.find((e) => e.equals(relay)) !== undefined;
  }

  /**
   * Free a relay entry, removing it from the table and freeing any associated resources.
   * @fires UDPRelayHandler#destroy
   */
  freeRelay(relay: RelayEntry): boolean {
    const idx = this._relayTable.findIndex((e) => e.equals(relay));
    if (idx < 0) {
      return false;
    }

    this.emit("destroy", relay);

    this.socketPool.returnPort(relay.port);
    this._relayTable = this.relayTable.filter((_, i) => i !== idx);

    activeRelayGauge.dec();

    return true;
  }

  /**
   * Free all relay entries.
   */
  clear() {
    this._relayTable.forEach((entry) => this.freeRelay(entry));

    activeRelayGauge.reset();
  }

  /**
   * Relay a message from a given sender to target.
   *
   * @returns true if the message was forwarded
   * @fires UDPRelayHandler#transmit
   * @fires UDPRelayHandler#hold
   * @fires UDPRelayHandler#drop
   */
  // TODO: Why was the return type documented as Promise<boolean>?
  relay(msg: Buffer, sender: NetAddress, target: number): boolean {
    const measure = relayDurationHistogram.startTimer();

    const senderRelay = this._relayTable.find(
      (r) =>
        r.address.port === sender.port && r.address.address === sender.address,
    );
    const targetRelay = this._relayTable.find((r) => r.port === target);

    if (!senderRelay || !targetRelay) {
      // We don't have a relay for the sender, target, or both
      this.emit("drop", senderRelay, targetRelay, sender, target, msg);

      relayDropCounter.inc();
      measure();

      return false;
    }

    this.markSent(senderRelay, targetRelay);

    if (!senderRelay.dynamic && !this.hasSent(targetRelay, senderRelay)) {
      // The target's router is not open for the sender yet
      this.emit("hold", senderRelay, targetRelay, msg);

      // Keep the sender's relay while it waits. The target's still expires if
      // it stays silent.
      senderRelay.lastReceived = time();

      relayHeldCounter.inc();
      measure();

      return false;
    }

    const socket = this.socketPool.getSocket(senderRelay.port);
    if (!socket) {
      // For some reason we don't have the socket
      return false;
    }

    this.emit("transmit", senderRelay, targetRelay, msg);

    socket.send(msg, targetRelay.address.port, targetRelay.address.address);

    // Keep track of traffic timings
    senderRelay.lastReceived = time();
    targetRelay.lastSent = time();

    relaySizeHistorgram.observe(msg?.byteLength ?? 0);
    measure();

    return true;
  }

  private markSent(from: RelayEntry, to: RelayEntry) {
    const targets = this._sentTo.get(from) ?? new WeakSet<RelayEntry>();
    targets.add(to);
    this._sentTo.set(from, targets);
  }

  private hasSent(from: RelayEntry, to: RelayEntry): boolean {
    return this._sentTo.get(from)?.has(to) ?? false;
  }
}

/**
 * Relay creation event.
 *
 * This is emitted *before* the relay is pushed, giving the handler a change to
 * reject by throwing.
 * @event UDPRelayHandler#create
 * @param {RelayEntry} relay Relay entry
 */

/**
 * Relay transmission event.
 *
 * This event is emitted *before* the packet is transmitted from the source
 * relay to the target relay.
 * @event UDPRelayHandler#transmit
 * @param {RelayEntry} sourceRelay Source relay
 * @param {RelayEntry} targetRelay Target relay
 * @param {Buffer} message Message
 */

/**
 * Relay hold event.
 *
 * This event is emitted when a packet is discarded because its target has not
 * sent anything to the source relay yet.
 * @event UDPRelayHandler#hold
 * @param {RelayEntry} sourceRelay Source relay
 * @param {RelayEntry} targetRelay Target relay
 * @param {Buffer} message Message
 */

/**
 * Relay destroy event.
 *
 * This event is emitted *before* a relay and its associated resources are
 * freed.
 * @event UDPRelayHandler#destroy
 * @param {RelayEntry} relay Relay being freed.
 */

/**
 * Relay drop event.
 *
 * This event is emitted when a packet arrives for relay that we can't transfer
 * - usually because of an unknown node ( either sender or target).
 * @event UDPRelayHandler#drop
 * @param {RelayEntry} sourceRelay Source relay
 * @param {RelayEntry} targetRelay Target relay
 * @param {NetAddress} sourceAddress Source address
 * @param {number} targetPort Target port
 * @param {Buffer} message Message
 */
