import { GenericContainer } from "testcontainers";

export class RustFSContainer extends GenericContainer {
  constructor() {
    super("rustfs/rustfs:1.0.7");
    this.withExposedPorts(9000);
    // Keep the loopback endpoint stable across a container restart.
    const socket = Bun.listen({
      hostname: "127.0.0.1",
      port: 0,
      socket: { data() {} },
    });
    this.hostConfig.PortBindings = {
      "9000/tcp": [{ HostIp: socket.hostname, HostPort: String(socket.port) }],
    };
    socket.stop(true);
  }
}
