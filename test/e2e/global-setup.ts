import { execFileSync, spawn, type ChildProcess } from 'node:child_process';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';

import type { TestProject } from 'vitest/node';

declare module 'vitest' {
  export interface ProvidedContext {
    fakeGatewayUrl: string;
  }
}

/** Builds the fake gateway with Go (GO_BINARY or `go` on PATH), starts it, and gives the tests its address. */
export default async function setup(project: TestProject): Promise<() => void> {
  const source = fileURLToPath(new URL('./fake-gateway', import.meta.url));
  const binary = join(tmpdir(), `weegloo-realtime-fake-gateway${process.platform === 'win32' ? '.exe' : ''}`);
  execFileSync(process.env.GO_BINARY ?? 'go', ['build', '-o', binary, '.'], { cwd: source, stdio: 'inherit' });
  const server = spawn(binary, [], { stdio: ['ignore', 'pipe', 'inherit'] });
  const port = await portOf(server);
  project.provide('fakeGatewayUrl', `http://127.0.0.1:${port}`);
  return () => {
    server.kill();
  };
}

function portOf(server: ChildProcess): Promise<number> {
  return new Promise((resolve, reject) => {
    server.once('exit', (code) => reject(new Error(`the fake gateway exited with ${code}`)));
    createInterface({ input: server.stdout! }).once('line', (line) => resolve((JSON.parse(line) as { port: number }).port));
  });
}
