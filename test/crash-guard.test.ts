import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { EventEmitter } from "node:events";
import { resolve } from "node:path";
import { describe, it } from "node:test";
import { pathToFileURL } from "node:url";
import {
	createSocketCrashGuard,
	isTransientSocketCrashError,
} from "../src/crash-guard.ts";

const CRASH_GUARD_MODULE_URL = pathToFileURL(resolve(import.meta.dirname, "../src/crash-guard.ts")).href;

describe("isTransientSocketCrashError", () => {
	it("matches socket hang up, Socket hung up, and Socket is closed errors including cause chains", () => {
		const httpClientHangUp = Object.assign(new Error("socket hang up"), { code: "ECONNRESET" });
		assert.equal(isTransientSocketCrashError(httpClientHangUp), true);
		assert.equal(isTransientSocketCrashError(new Error("Socket hung up")), true);
		assert.equal(isTransientSocketCrashError(new Error("Error: Socket is closed")), true);
		assert.equal(isTransientSocketCrashError(new Error("Socket is closed")), true);
		assert.equal(isTransientSocketCrashError("socket hang up"), true);
		assert.equal(
			isTransientSocketCrashError(new Error("Request failed", { cause: httpClientHangUp })),
			true,
		);
	});

	it("rejects programming errors, dead-terminal errors, and unrelated exceptions", () => {
		assert.equal(isTransientSocketCrashError(new Error("boom")), false);
		assert.equal(isTransientSocketCrashError(new TypeError("socket hang up")), false);
		assert.equal(isTransientSocketCrashError(new ReferenceError("socket hang up")), false);
		assert.equal(
			isTransientSocketCrashError(Object.assign(new Error("socket hang up"), { code: "EIO" })),
			false,
		);
		assert.equal(
			isTransientSocketCrashError(Object.assign(new Error("socket hang up"), { code: "ENOTTY" })),
			false,
		);
		assert.equal(isTransientSocketCrashError(null), false);
		assert.equal(isTransientSocketCrashError(undefined), false);
		assert.equal(isTransientSocketCrashError(42), false);
	});
});

describe("createSocketCrashGuard (isolated EventEmitter)", () => {
	it("intercepts socket hang up before listeners registered before and after install (including prependListener)", () => {
		const emitter = new EventEmitter();
		const preExistingCalls: unknown[] = [];
		const postPrependedCalls: unknown[] = [];
		const suppressedEvents: Array<{ error: unknown; event: string }> = [];

		const preExisting = (err: unknown) => preExistingCalls.push(err);
		emitter.prependListener("uncaughtException", preExisting);

		const guard = createSocketCrashGuard(emitter);
		const release = guard.registerOwner({
			isEnabled: () => true,
			onSuppressed: (error, event) => suppressedEvents.push({ error, event }),
		});

		const postPrepended = (err: unknown) => postPrependedCalls.push(err);
		emitter.prependListener("uncaughtException", postPrepended);

		const hangUp = Object.assign(new Error("socket hang up"), { code: "ECONNRESET" });
		emitter.emit("uncaughtException", hangUp);

		assert.equal(preExistingCalls.length, 0);
		assert.equal(postPrependedCalls.length, 0);
		assert.equal(guard.getSuppressedCount(), 1);
		assert.equal(suppressedEvents.length, 1);
		assert.equal(suppressedEvents[0]?.event, "uncaughtException");

		// Real fatal errors still reach both host crash handlers in order!
		const fatal = new Error("real fatal bug");
		emitter.emit("uncaughtException", fatal);
		assert.deepEqual(postPrependedCalls, [fatal]);
		assert.deepEqual(preExistingCalls, [fatal]);

		// Original listener references work with off() / removeListener()
		emitter.off("uncaughtException", postPrepended);
		emitter.removeListener("uncaughtException", preExisting);
		// Only fallback remains until uninstalled
		assert.equal(emitter.rawListeners("uncaughtException").length, 1);

		release();
		assert.equal(guard.isInstalled(), false);
		assert.equal(emitter.rawListeners("uncaughtException").length, 0);
	});

	it("does not consume once() listeners when suppressing a socket hang up, and unwraps cleanly on uninstall", () => {
		const emitter = new EventEmitter();
		const guard = createSocketCrashGuard(emitter);
		const release = guard.registerOwner({ isEnabled: () => true });

		const seen: unknown[] = [];
		const onOnce = (err: unknown) => seen.push(err);
		emitter.once("uncaughtException", onOnce);

		emitter.emit("uncaughtException", new Error("Socket hung up"));
		assert.equal(seen.length, 0);

		const fatal = new Error("fatal after hang up");
		emitter.emit("uncaughtException", fatal);
		assert.deepEqual(seen, [fatal]);

		// Now consumed — a second fatal error does not re-invoke onOnce (and re-throws because fallback is alone)
		assert.throws(() => {
			emitter.emit("uncaughtException", new Error("second fatal"));
		}, /second fatal/);
		assert.equal(seen.length, 1);

		release();
		assert.equal(guard.isInstalled(), false);
	});

	it("passes socket hang up through when disabled, and unwraps host listeners on release", () => {
		const emitter = new EventEmitter();
		let enabled = false;
		const hostCalls: unknown[] = [];
		const hostHandler = (err: unknown) => hostCalls.push(err);

		const guard = createSocketCrashGuard(emitter);
		const release = guard.registerOwner({ isEnabled: () => enabled });
		emitter.prependListener("uncaughtException", hostHandler);

		const hangUp = new Error("socket hang up");
		emitter.emit("uncaughtException", hangUp);
		assert.deepEqual(hostCalls, [hangUp]);

		enabled = true;
		emitter.emit("uncaughtException", new Error("socket hang up"));
		assert.equal(hostCalls.length, 1);

		release();
		// After release, hostHandler is still attached (unwrapped) and receives events directly
		assert.deepEqual(emitter.rawListeners("uncaughtException"), [hostHandler]);
		const afterRelease = new Error("socket hang up");
		emitter.emit("uncaughtException", afterRelease);
		assert.equal(hostCalls.length, 2);
		assert.equal(hostCalls[1], afterRelease);
	});

	it("guards unhandledRejection for transient socket hang up while forwarding real rejections", () => {
		const emitter = new EventEmitter();
		const hostRejections: unknown[] = [];
		const guard = createSocketCrashGuard(emitter);
		const release = guard.registerOwner({ isEnabled: () => true });

		emitter.on("unhandledRejection", (reason) => hostRejections.push(reason));
		emitter.emit("unhandledRejection", Object.assign(new Error("socket hang up"), { code: "ECONNRESET" }));
		assert.equal(hostRejections.length, 0);
		assert.equal(guard.getSuppressedCount(), 1);

		const realRejection = new Error("real rejection");
		emitter.emit("unhandledRejection", realRejection);
		assert.deepEqual(hostRejections, [realRejection]);

		release();
	});
});

describe("process-level socket hang up crash guard (real subprocess)", () => {
	function runSubprocess(script: string) {
		return spawnSync(process.execPath, ["--eval", script], {
			encoding: "utf8",
			timeout: 15_000,
		});
	}

	it("prevents Pi InteractiveMode crash on real node:_http_client socketOnEndInner socket hang up", () => {
		const script = `
			import http from "node:http";
			import net from "node:net";
			import { registerSocketCrashGuardOwner } from ${JSON.stringify(CRASH_GUARD_MODULE_URL)};

			let suppressed = 0;
			const release = registerSocketCrashGuardOwner({
				isEnabled: () => true,
				onSuppressed: () => { suppressed++; },
			});

			// Simulate Pi InteractiveMode.registerSignalHandlers() called AFTER extension load
			const piCrashHandler = (error) => {
				console.error("PI_CRASHED:", error?.message);
				process.exit(42);
			};
			process.prependListener("uncaughtException", piCrashHandler);

			const server = net.createServer((socket) => {
				socket.once("data", () => socket.end());
			});
			await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
			const { port } = server.address();

			// Trigger real node:_http_client socketOnEndInner 'socket hang up' without req error listener
			const req = http.request({ host: "127.0.0.1", port, path: "/" });
			req.end();

			await new Promise((resolve) => setTimeout(resolve, 150));
			req.destroy();
			server.close();
			process.off("uncaughtException", piCrashHandler);
			release();
			console.log("SURVIVED:" + suppressed);
			process.exit(0);
		`;

		const result = runSubprocess(script);
		assert.equal(result.status, 0, `Subprocess exited ${result.status}\nstdout:\n${result.stdout}\nstderr:\n${result.stderr}`);
		assert.match(result.stdout, /SURVIVED:1/);
	});

	it("also protects pre-existing Pi InteractiveMode crash handler (e.g. after /reload)", () => {
		const script = `
			import http from "node:http";
			import net from "node:net";
			import { registerSocketCrashGuardOwner } from ${JSON.stringify(CRASH_GUARD_MODULE_URL)};

			// Simulate InteractiveMode already running before realtry reloads
			const piCrashHandler = (error) => {
				console.error("PI_CRASHED:", error?.message);
				process.exit(42);
			};
			process.prependListener("uncaughtException", piCrashHandler);

			let suppressed = 0;
			const release = registerSocketCrashGuardOwner({
				isEnabled: () => true,
				onSuppressed: () => { suppressed++; },
			});

			const server = net.createServer((socket) => {
				socket.once("data", () => socket.end());
			});
			await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
			const { port } = server.address();

			const req = http.request({ host: "127.0.0.1", port, path: "/" });
			req.end();

			await new Promise((resolve) => setTimeout(resolve, 150));
			req.destroy();
			server.close();
			release();
			process.off("uncaughtException", piCrashHandler);
			console.log("SURVIVED_RELOAD:" + suppressed + ":LEFT=" + process.rawListeners("uncaughtException").length);
			process.exit(0);
		`;

		const result = runSubprocess(script);
		assert.equal(result.status, 0, `Subprocess exited ${result.status}\nstdout:\n${result.stdout}\nstderr:\n${result.stderr}`);
		assert.match(result.stdout, /SURVIVED_RELOAD:1:LEFT=0/);
	});

	it("prevents unhandledRejection crash for transient socket hang up", () => {
		const script = `
			import { registerSocketCrashGuardOwner } from ${JSON.stringify(CRASH_GUARD_MODULE_URL)};

			let suppressed = 0;
			const release = registerSocketCrashGuardOwner({
				isEnabled: () => true,
				onSuppressed: (_err, event) => {
					if (event === "unhandledRejection") suppressed++;
				},
			});

			Promise.reject(Object.assign(new Error("socket hang up"), { code: "ECONNRESET" }));

			await new Promise((resolve) => setTimeout(resolve, 50));
			release();
			console.log("SURVIVED_REJECTION:" + suppressed);
			process.exit(0);
		`;

		const result = runSubprocess(script);
		assert.equal(result.status, 0, `Subprocess exited ${result.status}\nstdout:\n${result.stdout}\nstderr:\n${result.stderr}`);
		assert.match(result.stdout, /SURVIVED_REJECTION:1/);
	});

	it("still lets real fatal uncaught exceptions reach Pi InteractiveMode crash handler", () => {
		const script = `
			import { registerSocketCrashGuardOwner } from ${JSON.stringify(CRASH_GUARD_MODULE_URL)};

			registerSocketCrashGuardOwner({ isEnabled: () => true });

			const piCrashHandler = (error) => {
				console.error("PI_CRASHED:" + error?.message);
				process.exit(42);
			};
			process.prependListener("uncaughtException", piCrashHandler);

			setTimeout(() => {
				throw new Error("genuine fatal bug");
			}, 10);
		`;

		const result = runSubprocess(script);
		assert.equal(result.status, 42, `Expected Pi crash exit code 42, got ${result.status}\nstderr:\n${result.stderr}`);
		assert.match(result.stderr, /PI_CRASHED:genuine fatal bug/);
	});

	it("prevents non-interactive socket hang up crash while still crashing on real fatal error", () => {
		const script = `
			import { registerSocketCrashGuardOwner } from ${JSON.stringify(CRASH_GUARD_MODULE_URL)};

			let suppressed = 0;
			registerSocketCrashGuardOwner({
				isEnabled: () => true,
				onSuppressed: () => { suppressed++; },
			});

			setTimeout(() => {
				const err = new Error("Socket hung up");
				err.code = "ECONNRESET";
				throw err;
			}, 10);

			setTimeout(() => {
				console.log("AFTER_HANG_UP:" + suppressed);
				throw new Error("non-interactive fatal error");
			}, 50);
		`;

		const result = runSubprocess(script);
		assert.notEqual(result.status, 0, "Real fatal error must still terminate the process");
		assert.match(result.stdout, /AFTER_HANG_UP:1/);
		assert.match(result.stderr, /non-interactive fatal error/);
	});
});
