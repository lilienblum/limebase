// Fetch the pinned Turso shell so the snapshot test always exercises a real CLI.
import { createHash } from "node:crypto";
import { chmod, mkdir, mkdtemp, rename, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";

const VERSION = "0.8.4";
const RELEASE = `https://github.com/tursodatabase/turso/releases/download/v${VERSION}`;

function target(): string {
  const arch = process.arch;
  if (process.platform === "darwin" && arch === "arm64")
    return "aarch64-apple-darwin";
  if (process.platform === "darwin" && arch === "x64")
    return "x86_64-apple-darwin";
  if (process.platform === "linux" && arch === "arm64")
    return "aarch64-unknown-linux-gnu";
  if (process.platform === "linux" && arch === "x64")
    return "x86_64-unknown-linux-gnu";
  throw new Error(
    `no pinned tursodb asset for ${process.platform}/${process.arch}`,
  );
}

let installed: Promise<string> | undefined;

export function tursodbBinary(): Promise<string> {
  return (installed ??= install());
}

async function install(): Promise<string> {
  const triple = target();
  const root = join(import.meta.dir, "..", "node_modules", ".cache", "tursodb");
  const directory = join(root, `${VERSION}-${triple}`);
  const binary = join(directory, "tursodb");
  if (await Bun.file(binary).exists()) return binary;

  await mkdir(directory, { recursive: true });
  const asset = `turso_cli-${triple}.tar.xz`;
  const [response, checksums] = await Promise.all([
    fetch(`${RELEASE}/${asset}`),
    fetch(`${RELEASE}/${asset}.sha256`),
  ]);
  if (!response.ok || !checksums.ok)
    throw new Error(`tursodb download failed: ${response.status}`);
  const bytes = new Uint8Array(await response.arrayBuffer());
  const expected = (await checksums.text()).trim().split(/\s+/)[0];
  const actual = createHash("sha256").update(bytes).digest("hex");
  if (actual !== expected)
    throw new Error(`tursodb checksum mismatch: ${actual} != ${expected}`);

  const staging = await mkdtemp(join(directory, ".download-"));
  try {
    const archive = join(staging, asset);
    await writeFile(archive, bytes);
    await Bun.$`tar -xJf ${archive} -C ${staging}`.quiet();
    const extracted = join(staging, `turso_cli-${triple}`, "tursodb");
    await chmod(extracted, 0o755);
    await rename(extracted, binary);
  } finally {
    await rm(staging, { recursive: true, force: true });
  }
  return binary;
}
