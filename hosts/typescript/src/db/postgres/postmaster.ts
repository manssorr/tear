/** The postmaster's parent is a guard. Only the guard signals the process it spawned. */
import {
  closeSync,
  existsSync,
  lstatSync,
  openSync,
  readdirSync,
  readFileSync,
  rmSync,
  watch,
  writeFileSync,
  writeSync,
} from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { raw } from "../../system/raw.ts";

const GUARD_START_MS = 30_000;
const FAST_STOP_MS = 5_000;
const EXIT_REQUEST = "exit-request";
const EXITED = "postmaster-exited";

export class Postmaster {
  private readonly guard: Bun.Subprocess<"pipe", "pipe", "inherit">;
  private readonly directory: string;
  private childPid: number | undefined;
  private stopping: Promise<void> | undefined;

  constructor(directory: string, cmd: string[], env: Record<string, string>) {
    this.directory = directory;
    writeFileSync(path.join(directory, EXIT_REQUEST), "");
    this.guard = Bun.spawn({
      cmd: [process.execPath, fileURLToPath(import.meta.url), directory, ...cmd],
      cwd: directory,
      env,
      // Keep the guard outside the host's process group, so host signals cannot kill it too.
      detached: true,
      stdin: "pipe",
      stdout: "pipe",
      stderr: "inherit",
    });
  }

  async pid(): Promise<number> {
    const reader = this.guard.stdout.getReader();
    let reply = "";
    const timer = raw.setTimeout(() => void reader.cancel().catch(() => {}), GUARD_START_MS);
    try {
      while (!reply.includes("\n")) {
        const { value, done } = await reader.read();
        if (done) break;
        reply += Buffer.from(value).toString("ascii");
      }
    } finally {
      raw.clearTimeout(timer);
      void reader.cancel().catch(() => {});
    }
    const pid = reply.trim();
    if (!/^[1-9]\d*$/.test(pid)) throw new Error("PostgreSQL server: the postmaster guard did not start postgres");
    this.guard.unref();
    return this.childPid = Number(pid);
  }

  get running(): boolean {
    return this.guard.exitCode === null && this.guard.signalCode === null && !this.exited;
  }

  /** A failed guard alone does not prove its postmaster exited. */
  get exited(): boolean {
    return existsSync(path.join(this.directory, EXITED)) ||
      (this.childPid !== undefined && pidGone(this.childPid));
  }

  stop(): Promise<void> {
    return this.stopping ??= this.stopGuard();
  }

  private async stopGuard(): Promise<void> {
    this.guard.ref();
    this.guard.stdin.end();
    const code = await this.guard.exited;
    if (code !== 0) throw new Error("PostgreSQL server: the postmaster guard exited with " + code);
  }

  /** The exit event cannot await EOF handling. Notify the guard and wait for the directory. */
  stopOnExit(): void {
    if (!existsSync(this.directory)) return;
    writeFileSync(path.join(this.directory, EXIT_REQUEST), "exit");
    const deadline = raw.performanceNow() + FAST_STOP_MS + 1_000;
    while (existsSync(this.directory) && raw.performanceNow() < deadline) Bun.sleepSync(10);
  }
}

/** Removes only abandoned directories of this per-user root. Failure to check keeps the run. */
export function sweepRuns(root: string): void {
  const lsof = ["/usr/sbin/lsof", "/usr/bin/lsof"].find(existsSync) ?? Bun.which("lsof");
  if (lsof === null) return;
  for (const run of readdirSync(root, { withFileTypes: true })) {
    if (!run.name.startsWith("run-") || !run.isDirectory()) continue;
    const owner = /^run-([1-9]\d*)-/.exec(run.name)?.[1];
    if (owner !== undefined && !pidGone(Number(owner))) continue;
    const directory = path.join(root, run.name);
    try {
      const datadir = path.join(directory, "data");
      if (existsSync(datadir) && !lstatSync(datadir).isDirectory()) continue;
      const pidFile = path.join(datadir, "postmaster.pid");
      let postmasterPid: number | undefined;
      if (existsSync(pidFile)) {
        if (!lstatSync(pidFile).isFile()) continue;
        const pid = readFileSync(pidFile, "utf8").split("\n")[0]!;
        if (!/^[1-9]\d*$/.test(pid) || !pidGone(Number(pid))) continue;
        postmasterPid = Number(pid);
      }
      // Also covers an initdb that was still running when its host died before postmaster.pid.
      const open = Bun.spawnSync([lsof, "-t", "+D", directory], { timeout: 2_000 });
      if (open.exitCode !== 1 || open.stdout.length > 0 || open.stderr.length > 0) continue;
      if (postmasterPid !== undefined) removeSharedMemory(directory, postmasterPid);
      rmSync(directory, { recursive: true, force: true });
    } catch {
      // A guard or another sweep can remove a run while this sweep is looking at it.
    }
  }
}

function pidGone(pid: number): boolean {
  try {
    raw.kill(pid, 0);
    return false;
  } catch (error) {
    return (error as NodeJS.ErrnoException).code === "ESRCH";
  }
}

/** Removes only the System V segment named for this exact postmaster in its own pid file. */
function removeSharedMemory(directory: string, pid: number): void {
  const file = path.join(directory, "data", "postmaster.pid");
  let lines: string[];
  try {
    lines = readFileSync(file, "utf8").split("\n");
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") return;
    throw error;
  }
  if (lines[0] !== String(pid) || lines[1] !== path.join(directory, "data")) return;
  const [key, id] = (lines[6] ?? "").trim().split(/\s+/);
  if (!/^\d+$/.test(id ?? "") || !/^-?\d+$/.test(key ?? "")) return;
  const mac = process.platform === "darwin";
  const args = mac ? ["-m", "-p"] : ["-m", "-i", id!];
  const snapshot = Bun.spawnSync(["/usr/bin/ipcs", ...args], { timeout: 1_000 });
  if (snapshot.exitCode !== 0) return;
  const listing = snapshot.stdout.toString();
  const ownsSegment = mac
    ? listing.split("\n").some((line) => {
      const fields = line.trim().split(/\s+/);
      return fields[0] === "m" && fields[1] === id && /^0x[\da-f]+$/i.test(fields[2] ?? "") &&
        BigInt(fields[2]!) === BigInt.asUintN(32, BigInt(key!)) && fields[6] === String(pid);
    })
    : new RegExp("\\bcpid=" + pid + "\\b").test(listing);
  if (ownsSegment) Bun.spawnSync(["/usr/bin/ipcrm", "-m", id!], { timeout: 1_000 });
}

async function guardPostmaster(directory: string, cmd: string[]): Promise<void> {
  const request = path.join(directory, EXIT_REQUEST);
  let stop!: () => void;
  const stopping = new Promise<void>((resolve) => { stop = resolve; });
  const checkRequest = () => {
    try {
      if (readFileSync(request, "utf8") !== "") stop();
    } catch {
      // The watched path can disappear while the postmaster is still running.
      stop();
    }
  };
  const watcher = watch(request, checkRequest);
  process.stdin.once("end", stop);
  process.stdin.once("error", stop);
  process.stdin.resume();
  checkRequest();

  const log = openSync(path.join(directory, "postgres.log"), "w", 0o600);
  try {
    const child = Bun.spawn({ cmd, stdin: "ignore", stdout: log, stderr: log });
    const exited = child.exited.then(() => {
      removeSharedMemory(directory, child.pid);
      if (existsSync(directory)) writeFileSync(path.join(directory, EXITED), "");
    });
    // The host can stay alive after an unexpected postmaster exit. Report any cleanup error at stop.
    void exited.catch(() => {});
    try {
      writeSync(1, String(child.pid) + "\n");
      await stopping;
    } finally {
      if (child.exitCode === null && child.signalCode === null) {
        child.kill("SIGINT");
        let timer: ReturnType<typeof setTimeout> | undefined;
        await Promise.race([child.exited, new Promise<void>((resolve) => { timer = setTimeout(resolve, FAST_STOP_MS); })]);
        clearTimeout(timer);
        if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
      }
      await exited;
    }
  } finally {
    closeSync(log);
    watcher.close();
    process.stdin.pause();
    rmSync(directory, { recursive: true, force: true });
  }
}

if (import.meta.main) await guardPostmaster(Bun.argv[2]!, Bun.argv.slice(3));
