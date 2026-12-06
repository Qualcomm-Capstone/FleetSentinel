import { spawn } from "node:child_process";
import { constants } from "node:os";
import { loadEnvFile } from "node:process";

const file = process.env.FLEET_ENV_FILE || ".env";
try {
  loadEnvFile(file);
} catch (error) {
  if (error.code !== "ENOENT" || process.env.FLEET_ENV_FILE) throw error;
}

const args = process.argv.slice(2);
const separator = args.indexOf("--");
const command = args[separator + 1];
if (separator < 0 || !command) throw new Error("Usage: with-local-env.mjs [NAME=default ...] -- command [args ...]");
for (const entry of args.slice(0, separator)) {
  const index = entry.indexOf("=");
  if (index < 1) throw new Error("Expected NAME=default");
  process.env[entry.slice(0, index)] ||= entry.slice(index + 1);
}

const child = spawn(command, args.slice(separator + 2), { stdio: "inherit" });
const signals = ["SIGINT", "SIGTERM"];
for (const signal of signals) process.on(signal, () => child.kill(signal));
child.on("error", (error) => {
  console.error(error.message);
  process.exitCode = 1;
});
child.on("exit", (code, signal) => {
  process.exitCode = code ?? 128 + (constants.signals[signal] ?? 0);
});
