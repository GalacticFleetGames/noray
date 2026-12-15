import { describe, it } from "node:test";
import assert from "node:assert";
import sinon from "sinon";
import dgram from "node:dgram";
import { UDPSocketPool } from "../../../src/relay/udp.socket.pool.ts";
import { RelayEntry } from "../../../src/relay/relay.entry.ts";
import { NetAddress } from "../../../src/relay/net.address.ts";
import { UDPRelayHandler } from "../../../src/relay/udp.relay.handler.ts";

// TODO: Refactor the relay, so it only decides what and where to send, without
// actually sending it

describe("UDPRelayHandler", () => {
  describe("createRelay", () => {
    it("should create relay", async () => {
      // Given
      const handler = sinon.stub();
      const socket = sinon.createStubInstance(dgram.Socket);
      const socketPool = sinon.createStubInstance(UDPSocketPool);
      socketPool.getPort.returns(10001);
      socketPool.getSocket.returns(socket);
      socket.removeAllListeners.returnsThis();

      const relay = new RelayEntry({
        port: 57789,
        address: new NetAddress({
          address: "88.57.0.107",
          port: 32279,
        }),
      });

      const relayHandler = new UDPRelayHandler({
        socketPool,
      });

      relayHandler.on("create", handler);

      // When
      relayHandler.createRelay(relay);

      // Then
      assert.deepEqual(relayHandler.relayTable, [relay]);
      assert(relay.port, "No port assigned to relay!");
      assert(handler.calledWith(relay), "Create event not emitted!");
    });

    it("should ignore if relay exists", async () => {
      // Given
      const socket = sinon.createStubInstance(dgram.Socket);
      const socketPool = sinon.createStubInstance(UDPSocketPool);
      socketPool.getSocket.returns(socket);
      socket.removeAllListeners.returnsThis();

      const relay = new RelayEntry({
        port: 57789,
        address: new NetAddress({
          address: "88.57.0.107",
          port: 32279,
        }),
      });

      const relayHandler = new UDPRelayHandler({
        socketPool,
      });
      relayHandler.createRelay(relay);

      // When
      const result = relayHandler.createRelay(relay);

      // When
      assert.equal(result, relay);
      assert.deepEqual(relayHandler.relayTable, [relay]);
    });
  });

  describe("freeRelay", () => {
    it("should free relay", async () => {
      // Given
      const handler = sinon.stub();
      const socket = sinon.createStubInstance(dgram.Socket);
      const socketPool = sinon.createStubInstance(UDPSocketPool);
      socketPool.getPort.returns(10001);
      socketPool.getSocket.returns(socket);
      socket.removeAllListeners.returnsThis();

      const relay = new RelayEntry({
        port: 57789,
        address: new NetAddress({
          address: "88.57.0.107",
          port: 32279,
        }),
      });

      const relayHandler = new UDPRelayHandler({
        socketPool,
      });
      relayHandler.createRelay(relay);
      relayHandler.on("destroy", handler);

      // When
      const result = relayHandler.freeRelay(relay);

      // When
      assert.equal(result, true);
      assert(socketPool.returnPort.calledOnceWith(10001));
      assert.deepEqual(relayHandler.relayTable, []);
      assert(handler.calledWith(relay), "Destroy event not emitted!");
    });

    it("should ignore unknown", async () => {
      // Given
      const socket = sinon.createStubInstance(dgram.Socket);
      const socketPool = sinon.createStubInstance(UDPSocketPool);
      socketPool.getSocket.returns(socket);
      socket.removeAllListeners.returnsThis();

      const relay = new RelayEntry({
        port: 57789,
        address: new NetAddress({
          address: "88.57.0.107",
          port: 32279,
        }),
      });

      const unknownRelay = new RelayEntry({
        port: 56537,
        address: new NetAddress({
          address: "89.45.0.109",
          port: 32279,
        }),
      });

      const relayHandler = new UDPRelayHandler({
        socketPool,
      });
      relayHandler.createRelay(relay);

      // When
      const result = relayHandler.freeRelay(unknownRelay);

      // When
      assert.equal(result, false);
      assert(socketPool.deallocatePort.notCalled);
      assert.deepEqual(relayHandler.relayTable, [relay]);
    });
  });

  describe("relay", () => {
    it("should relay", async () => {
      // Given
      const message = Buffer.from("Hello!", "utf-8");
      const socket = sinon.createStubInstance(dgram.Socket);
      const socketPool = sinon.createStubInstance(UDPSocketPool);
      socketPool.getPort.onFirstCall().returns(10001);
      socketPool.getPort.onSecondCall().returns(10002);
      socketPool.getSocket.returns(socket);
      socket.removeAllListeners.returnsThis();
      const handler = sinon.stub();

      const relayHandler = new UDPRelayHandler({
        socketPool,
      });

      relayHandler.createRelay(
        new RelayEntry({
          port: 57789,
          address: new NetAddress({
            address: "88.57.0.17",
            port: 32279,
          }),
        }),
      );

      relayHandler.createRelay(
        new RelayEntry({
          port: 57789,
          address: new NetAddress({
            address: "88.59.62.107",
            port: 65227,
          }),
        }),
      );
      // The target has already sent to the sender
      relayHandler.relay(
        message,
        new NetAddress({ address: "88.57.0.17", port: 32279 }),
        10002,
      );
      relayHandler.on("transmit", handler);
      socketPool.getSocket.resetHistory();

      // When
      const success = relayHandler.relay(
        message,
        new NetAddress({
          address: "88.59.62.107",
          port: 65227,
        }),
        10001,
      );

      // Then
      assert(success, "Relay failed!");
      assert(socketPool.getSocket.calledOnceWith(10002), "Socket not queried!");
      assert(socket.send.calledWith(message), "Message not sent!");
      assert(handler.calledOnce, "Transmit event not emitted!");
    });

    it("should ignore unknown address", async () => {
      // Given
      const message = Buffer.from("Hello!", "utf-8");
      const socket = sinon.createStubInstance(dgram.Socket);
      const socketPool = sinon.createStubInstance(UDPSocketPool);
      socketPool.getPort.onFirstCall().returns(10001);
      socketPool.getSocket.returns(socket);
      socket.removeAllListeners.returnsThis();

      const dropHandler = sinon.spy();

      const relayHandler = new UDPRelayHandler({
        socketPool,
      });

      relayHandler.createRelay(
        new RelayEntry({
          port: 57789,
          address: new NetAddress({
            address: "88.57.0.17",
            port: 32279,
          }),
        }),
      );
      relayHandler.on("drop", dropHandler);
      socketPool.getSocket.resetHistory();

      // When
      const success = relayHandler.relay(
        message,
        new NetAddress({
          address: "88.59.62.107",
          port: 65227,
        }),
        10001,
      );

      // Then
      assert(!success, "Relay succeeded?");
      assert(socketPool.getSocket.notCalled, "Socket queried!");
      assert(socket.send.notCalled, "Message sent?");
      assert(dropHandler.calledOnce, "Drop event not emitted!");
    });
    it("should ignore on missing socket", async () => {
      // Given
      const message = Buffer.from("Hello!", "utf-8");
      const socket = sinon.createStubInstance(dgram.Socket);
      const socketPool = sinon.createStubInstance(UDPSocketPool);
      socketPool.getPort.onFirstCall().returns(10001);
      socketPool.getPort.onSecondCall().returns(10002);
      socketPool.getSocket.returns(socket);
      socket.removeAllListeners.returnsThis();

      const relayHandler = new UDPRelayHandler({
        socketPool,
      });

      relayHandler.createRelay(
        new RelayEntry({
          port: 57789,
          address: new NetAddress({
            address: "88.57.0.17",
            port: 32279,
          }),
        }),
      );

      relayHandler.createRelay(
        new RelayEntry({
          port: 57789,
          address: new NetAddress({
            address: "88.59.62.107",
            port: 65227,
          }),
        }),
      );
      // The target has already sent to the sender
      relayHandler.relay(
        message,
        new NetAddress({ address: "88.57.0.17", port: 32279 }),
        10002,
      );
      socketPool.getSocket.resetHistory();
      socketPool.getSocket.returns(undefined);

      // When
      const success = relayHandler.relay(
        message,
        new NetAddress({
          address: "88.59.62.107",
          port: 65227,
        }),
        10001,
      );

      // Then
      assert(!success, "Relay succeeded?");
      assert(socketPool.getSocket.called, "Socket not queried!");
      assert(socket.send.notCalled, "Message sent?");
    });
  });
  describe("holding traffic", () => {
    const message = Buffer.from("Hello!", "utf-8");
    const host = new NetAddress({ address: "88.57.0.17", port: 32279 });
    const client = new NetAddress({ address: "88.59.62.107", port: 65227 });
    const other = new NetAddress({ address: "88.61.3.12", port: 40112 });

    // Ports are handed out from 10001, in order of creation
    function setup(...addresses: NetAddress[]) {
      const socket = sinon.createStubInstance(dgram.Socket);
      const socketPool = sinon.createStubInstance(UDPSocketPool);
      let port = 10001;
      socketPool.getPort.callsFake(() => port++);
      socketPool.getSocket.returns(socket);

      const relayHandler = new UDPRelayHandler({ socketPool });
      const relays = addresses.map((address) =>
        relayHandler.createRelay(new RelayEntry({ address, port: -1 })),
      );

      return { relayHandler, relays, socket };
    }

    it("should hold until target has sent", () => {
      // Given
      const { relayHandler, socket } = setup(host, client);
      const holdHandler = sinon.spy();
      const transmitHandler = sinon.spy();
      const dropHandler = sinon.spy();
      relayHandler.on("hold", holdHandler);
      relayHandler.on("transmit", transmitHandler);
      relayHandler.on("drop", dropHandler);

      // When + Then
      assert(!relayHandler.relay(message, client, 10001), "Wasn't held!");
      assert(!relayHandler.relay(message, client, 10001), "Wasn't held!");
      assert(socket.send.notCalled, "Message sent?");
      assert(holdHandler.calledTwice, "Hold event not emitted!");
      assert(transmitHandler.notCalled, "Transmit event emitted?");
      assert(dropHandler.notCalled, "Drop event emitted?");

      // The client has already sent, so the host's first packet goes through
      assert(relayHandler.relay(message, host, 10002), "Host was held!");
      assert(socket.send.calledOnceWith(message, client.port, client.address));

      // And from then on, the client's as well
      assert(relayHandler.relay(message, client, 10001), "Client was held!");
      assert(socket.send.calledWith(message, host.port, host.address));
    });

    it("should hold per sender", () => {
      // Given
      const { relayHandler } = setup(host, client, other);
      relayHandler.relay(message, host, 10002);

      // When + Then
      assert(relayHandler.relay(message, client, 10001), "Client was held!");
      assert(!relayHandler.relay(message, other, 10001), "Other wasn't held!");
    });

    it("should hold for the next owner of a port", () => {
      // Given
      const { relayHandler, relays } = setup(host, client);
      relayHandler.relay(message, host, 10002);
      relayHandler.freeRelay(relays[1]);

      const next = relayHandler.createRelay(
        new RelayEntry({ address: other, port: -1 }),
      );
      next.port = 10002;

      // When + Then
      assert(!relayHandler.relay(message, other, 10001), "Wasn't held!");
    });

    it("should keep a held sender, but not its silent target", () => {
      // Given
      const { relayHandler, relays } = setup(host, client);
      relays.forEach((relay) => (relay.lastReceived = 0));

      // When
      relayHandler.relay(message, client, 10001);

      // Then
      assert(relays[1].lastReceived > 0, "Sender would expire!");
      assert.equal(relays[0].lastSent, 0);
      assert.equal(relays[0].lastReceived, 0);
    });

    it("should not hold dynamic relays", () => {
      // Given
      const { relayHandler } = setup(host);
      relayHandler.createRelay(
        new RelayEntry({ address: client, port: -1, dynamic: true }),
      );

      // When + Then
      assert(relayHandler.relay(message, client, 10001), "Was held!");
      assert(relayHandler.relay(message, host, 10002), "Reply was held!");
    });
  });
  describe("hasRelay", () => {
    it("should not have relay", async () => {
      // Given
      const socket = sinon.createStubInstance(dgram.Socket);
      const socketPool = sinon.createStubInstance(UDPSocketPool);
      socketPool.getPort.returns(10001);
      socketPool.getPort.returns(10002);
      socketPool.getSocket.returns(socket);
      socket.removeAllListeners.returnsThis();

      const createdRelay = new RelayEntry({
        port: 57789,
        address: new NetAddress({
          address: "88.57.0.107",
          port: 32279,
        }),
      });

      const testRelay = new RelayEntry({
        port: 57789,
        address: new NetAddress({
          address: "88.57.0.107",
          port: 49152,
        }),
      });

      const relayHandler = new UDPRelayHandler({
        socketPool,
      });

      relayHandler.createRelay(createdRelay);

      // When + Then
      assert(!relayHandler.hasRelay(testRelay));
    });
    it("should have relay", async () => {
      // Given
      const socket = sinon.createStubInstance(dgram.Socket);
      const socketPool = sinon.createStubInstance(UDPSocketPool);
      socketPool.getPort.onFirstCall().returns(10001);
      socketPool.getPort.onSecondCall().returns(10002);
      socketPool.getSocket.returns(socket);
      socket.removeAllListeners.returnsThis();

      const createdRelay = new RelayEntry({
        port: 57789,
        address: new NetAddress({
          address: "88.57.0.107",
          port: 32279,
        }),
      });

      const testRelay = new RelayEntry({
        port: 57789,
        address: new NetAddress({
          address: "88.57.0.107",
          port: 32279,
        }),
      });
      const relayHandler = new UDPRelayHandler({
        socketPool,
      });

      relayHandler.createRelay(createdRelay);

      // When + Then
      assert(relayHandler.hasRelay(testRelay));
    });
  });
});
