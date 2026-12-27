import assert from "node:assert/strict";
import { join } from "node:path";
import {
  readFileSync,
  readdirSync,
  renameSync,
  unlinkSync,
  writeFileSync,
} from "node:fs";
import type { RaftFixture } from "./ha";

type Marker = {
  sequence: number;
  checkpoint: number;
  size: number;
  after?: unknown;
  packed_v1?: { codec: string } | null;
  point: { index: number; micros: number; delta?: { len: number } };
};

export const key = (sequence: number) => String(sequence).padStart(20, "0");
export const archiveRoot = (lab: RaftFixture) =>
  join(lab.archive, "sql/shop/archive/v1");

// Decode loose test records solely to inspect boundaries and choose fault targets.
// Actual recovery always goes through the authenticated server command.
export function markers(lab: RaftFixture): Marker[] {
  const through = join(archiveRoot(lab), "through");
  return readdirSync(through)
    .filter((name) => /^\d+$/.test(name))
    .sort()
    .map((name) => {
      const data = readFileSync(join(through, name));
      const header = data.subarray(34, 2 + data.readUInt16LE());
      if (header.toString("ascii", 0, 4) !== "LBP3")
        return JSON.parse(header.toString()) as Marker;
      let offset = 4;
      function field() {
        let n = 0;
        for (let i = 0; i < 64; i += 7) {
          const b = header.readUInt8(offset++);
          n += (b & 127) * 2 ** i;
          if (b < 128) {
            assert(Number.isSafeInteger(n));
            return n;
          }
        }
        throw Error("Invalid unsigned varint");
      }
      const [sequence, checkpoint, index, micros, size, len] = Array.from(
        { length: 6 },
        field,
      );
      return {
        sequence,
        checkpoint,
        size,
        point: { index, micros, delta: { len } },
      };
    });
}
export async function outage(lab: RaftFixture, run: () => Promise<void>) {
  const parked = join(lab.root, "paused");
  renameSync(lab.archive, parked);
  try {
    writeFileSync(lab.archive, "");
    await run();
  } finally {
    unlinkSync(lab.archive);
    renameSync(parked, lab.archive);
  }
}
export function flipped(data: Buffer, index = data.length - 1) {
  const copy = Buffer.from(data);
  copy[index] ^= 1;
  return copy;
}
export const retentionFlags = [
  "--full-backup-interval",
  "1",
  "--prune-backups",
];
