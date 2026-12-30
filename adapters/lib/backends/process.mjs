// Shared bounded subprocess runner for Swarmit CLI agent backends.
import { spawn } from "node:child_process";

const MAX_DIAG_BYTES = 16384;

export function appendBounded(current, chunk) {
  const next = current + chunk.toString("utf8");
  if (next.length <= MAX_DIAG_BYTES) return next;
  return next.slice(next.length - MAX_DIAG_BYTES);
}

export function summarizeDiagnostic(stderr, stdout) {
  const text = (stderr.trim() || stdout.trim()).replace(/\s+/g, " ");
  if (!text) return "";
  return text.length > 800 ? `${text.slice(0, 797)}...` : text;
}

export function fullDiagnostic(stderr, stdout) {
  const parts = [];
  if (stderr && stderr.trim()) parts.push(`stderr:\n${stderr.trim()}`);
  if (stdout && stdout.trim()) parts.push(`stdout:\n${stdout.trim()}`);
  const combined = parts.join("\n\n");
  if (!combined) return undefined;
  return combined.length > MAX_DIAG_BYTES
    ? combined.slice(combined.length - MAX_DIAG_BYTES)
    : combined;
}

export function runProcess(bin, args, { cwd, prompt, env, signal, captureFullStdout = false }) {
  return new Promise((resolve, reject) => {
    const child = spawn(bin, args, {
      cwd,
      env,
      stdio: ["pipe", "pipe", "pipe"],
    });

    const stdoutChunks = captureFullStdout ? [] : null;
    let stdout = "";
    let stderr = "";
    let settled = false;
    let killTimer = null;

    const cleanup = () => {
      if (killTimer) {
        clearTimeout(killTimer);
        killTimer = null;
      }
      if (signal) {
        signal.removeEventListener("abort", onAbort);
      }
    };

    const onAbort = () => {
      child.kill("SIGTERM");
      killTimer = setTimeout(() => {
        child.kill("SIGKILL");
      }, 2000);
      killTimer.unref();
    };

    if (signal) {
      if (signal.aborted) {
        onAbort();
      } else {
        signal.addEventListener("abort", onAbort, { once: true });
      }
    }

    child.stdout.on("data", (chunk) => {
      if (stdoutChunks) {
        stdoutChunks.push(chunk);
      } else {
        stdout = appendBounded(stdout, chunk);
      }
    });
    child.stderr.on("data", (chunk) => {
      stderr = appendBounded(stderr, chunk);
    });
    child.stdin.on("error", (error) => {
      if (error.code !== "EPIPE") {
        stderr = appendBounded(stderr, Buffer.from(`stdin error: ${error.message}\n`));
      }
    });

    child.on("error", (error) => {
      if (settled) return;
      settled = true;
      cleanup();
      reject(new Error(`Failed to launch ${bin}: ${error.message}`));
    });

    child.on("close", (code, termSignal) => {
      if (settled) return;
      settled = true;
      cleanup();
      const finalStdout = stdoutChunks
        ? Buffer.concat(stdoutChunks).toString("utf8")
        : stdout;
      resolve({ code, termSignal, stdout: finalStdout, stderr });
    });

    if (prompt !== undefined) {
      child.stdin.end(prompt, "utf8");
    } else {
      child.stdin.end();
    }
  });
}
