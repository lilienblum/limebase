import { once } from "node:events";
import { connect, createServer, type Socket } from "node:net";
import type { RaftFixture } from "./ha";

// Keep separate peer connections independent so a held append does not
// prevent the control connection from carrying heartbeats.
export async function relayPeers(lab: RaftFixture, delayMs = 0) {
  const sockets = new Set<Socket>();
  const servers = lab.ids.map((id) =>
    createServer((incoming) => {
      const upstream = connect({
        host: "127.0.0.1",
        port: Number(lab.addresses[id - 1].split(":")[1]),
      });
      const close = () => {
        incoming.destroy();
        upstream.destroy();
        sockets.delete(incoming);
        sockets.delete(upstream);
      };
      for (const socket of [incoming, upstream]) {
        sockets.add(socket);
        socket.on("error", close);
        socket.on("close", close);
        socket.setNoDelay(true);
      }
      function pipe(from: Socket, to: Socket, forward: boolean) {
        from.on("data", (chunk) => {
          // Raft appends travel in requests. Only the rebuild sends a
          // large response, so cut it after the first few KiB.
          if (
            !forward &&
            interrupt &&
            typeof chunk !== "string" &&
            chunk.length > 4096
          ) {
            interrupt = false;
            from.pause();
            to.write(chunk.subarray(0, 4096), close);
            return;
          }
          if (forward && gate && id !== 1 && chunk.length > 4096) {
            from.pause();
            blocked.add(id);
            void gate.promise.then(() => {
              if (!to.destroyed) to.write(chunk);
              from.resume();
            });
            return;
          }
          const send = () => {
            if (!to.destroyed && !to.write(chunk)) {
              from.pause();
              to.once("drain", () => from.resume());
            }
          };
          if (delayMs) setTimeout(send, delayMs);
          else send();
        });
      }
      pipe(incoming, upstream, true);
      pipe(upstream, incoming, false);
    }),
  );
  const blocked = new Set<number>();
  let interrupt = false;
  let gate: ReturnType<typeof Promise.withResolvers<void>> | undefined;
  const release = () => {
    gate?.resolve();
    gate = undefined;
  };
  const close = async () => {
    release();
    for (const socket of sockets) socket.destroy();
    await Promise.all(
      servers
        .filter((s) => s.listening)
        .map((s) => new Promise<void>((done) => s.close(() => done()))),
    );
  };
  try {
    for (const [i, server] of servers.entries()) {
      server.listen(0, "127.0.0.1");
      await once(server, "listening");
      const addr = server.address();
      if (!addr || typeof addr === "string")
        throw Error("Invalid relay address");
      lab.peers[i] = "http://127.0.0.1:" + addr.port;
    }
  } catch (error) {
    await close();
    throw error;
  }
  return {
    interruptRebuild() {
      interrupt = true;
    },
    get interrupted() {
      return !interrupt;
    },
    blocked,
    hold: () => {
      gate = Promise.withResolvers<void>();
    },
    release,
    [Symbol.asyncDispose]: close,
  };
}
