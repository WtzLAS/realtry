import type { EventEmitter } from "node:events";

export type GuardedProcessEvent = "uncaughtException" | "unhandledRejection";

const GUARDED_EVENTS: readonly GuardedProcessEvent[] = ["uncaughtException", "unhandledRejection"];
const PROCESS_CRASH_GUARD_SYMBOL = Symbol.for("realtry.crashGuard.v1");

const TRANSIENT_SOCKET_CRASH_PATTERN =
	/\b(?:socket[\s_-]*h(?:a|u)ng[\s_-]*up|socket(?:[\s_-]+(?:is|was))?[\s_-]*closed)\b/i;

const DEAD_TERMINAL_ERROR_CODES = new Set(["EIO", "ENOTTY", "EBADF"]);

type AnyListener = (...args: any[]) => unknown;

type EmitterMethodName =
	| "on"
	| "addListener"
	| "once"
	| "prependListener"
	| "prependOnceListener"
	| "off"
	| "removeListener"
	| "removeAllListeners";

interface SavedMethod {
	hadOwn: boolean;
	descriptor: PropertyDescriptor | undefined;
	fn: AnyListener;
}

interface WrappedListenerEntry {
	original: AnyListener;
	wrapper: AnyListener;
	once: boolean;
}

interface EventTracking {
	wrapperByOriginal: Map<AnyListener, WrappedListenerEntry[]>;
	entryByWrapper: Map<AnyListener, WrappedListenerEntry>;
	fallbackListener: AnyListener;
}

export interface SocketCrashGuardOwner {
	isEnabled: () => boolean;
	onSuppressed?: (error: unknown, event: GuardedProcessEvent) => void;
}

export interface SocketCrashGuard {
	registerOwner(owner: SocketCrashGuardOwner): () => void;
	isInstalled(): boolean;
	getSuppressedCount(): number;
	resetSuppressedCount(): void;
}

function isGuardedEvent(event: string | symbol): event is GuardedProcessEvent {
	return event === "uncaughtException" || event === "unhandledRejection";
}

function isProgrammingError(value: unknown): boolean {
	return (
		value instanceof TypeError ||
		value instanceof ReferenceError ||
		value instanceof SyntaxError ||
		value instanceof RangeError ||
		value instanceof URIError ||
		value instanceof EvalError
	);
}

function readErrorCode(value: unknown): string | undefined {
	if (!value || typeof value !== "object") return undefined;
	const code = (value as { code?: unknown }).code;
	return typeof code === "string" ? code : undefined;
}

function readErrorMessage(value: unknown): string | undefined {
	if (typeof value === "string") return value;
	if (!value || typeof value !== "object") return undefined;
	const message = (value as { message?: unknown }).message;
	return typeof message === "string" ? message : undefined;
}

/**
 * True when an uncaught exception or unhandled rejection represents a transient socket
 * hang-up / closed-socket teardown error (e.g. Node/Bun `node:_http_client` `socketOnEndInner`
 * emitting `Error: socket hang up` / `code: "ECONNRESET"`, `Socket hung up`, or `Error: Socket is closed`)
 * rather than a programming bug or dead-terminal (`EIO`/`ENOTTY`) condition.
 */
export function isTransientSocketCrashError(error: unknown): boolean {
	if (error === null || error === undefined) return false;
	if (isProgrammingError(error)) return false;

	const visited = new Set<unknown>();
	let current: unknown = error;
	let depth = 0;

	while (current !== null && current !== undefined && depth < 4) {
		if (typeof current === "object") {
			if (visited.has(current)) break;
			visited.add(current);
		}
		if (isProgrammingError(current)) return false;

		const code = readErrorCode(current);
		if (code && DEAD_TERMINAL_ERROR_CODES.has(code)) {
			return false;
		}

		const message = readErrorMessage(current);
		if (message && TRANSIENT_SOCKET_CRASH_PATTERN.test(message)) {
			return true;
		}

		if (typeof current === "object" && "cause" in current) {
			current = (current as { cause?: unknown }).cause;
			depth++;
		} else {
			break;
		}
	}

	return false;
}

export function formatTransientSocketError(error: unknown): string {
	const visited = new Set<unknown>();
	let current: unknown = error;
	let depth = 0;

	while (current !== null && current !== undefined && depth < 4) {
		if (typeof current === "object") {
			if (visited.has(current)) break;
			visited.add(current);
		}
		const message = readErrorMessage(current)?.trim();
		if (message && TRANSIENT_SOCKET_CRASH_PATTERN.test(message)) {
			return message;
		}
		if (typeof current === "object" && "cause" in current) {
			current = (current as { cause?: unknown }).cause;
			depth++;
		} else {
			break;
		}
	}

	const fallback = readErrorMessage(error)?.trim();
	return fallback || "socket hang up";
}

function saveEmitterMethod(target: EventEmitter, name: EmitterMethodName): SavedMethod {
	const record = target as unknown as Record<string, unknown>;
	const hadOwn = Object.prototype.hasOwnProperty.call(target, name);
	const descriptor = hadOwn ? Object.getOwnPropertyDescriptor(target, name) : undefined;
	const fn = record[name] as AnyListener;
	return { hadOwn, descriptor, fn };
}

function restoreEmitterMethod(target: EventEmitter, name: EmitterMethodName, saved: SavedMethod): void {
	const record = target as unknown as Record<string, unknown>;
	if (saved.hadOwn && saved.descriptor) {
		Object.defineProperty(target, name, saved.descriptor);
	} else {
		delete record[name];
	}
}

/**
 * Create a process-level (or isolated EventEmitter-level) guard that intercepts
 * transient `socket hang up` / `Socket hung up` / `Socket is closed` uncaught errors
 * before host crash handlers (such as Pi's `InteractiveMode.uncaughtCrash`) terminate
 * the process, while letting all real fatal errors proceed unchanged.
 */
export function createSocketCrashGuard(target: EventEmitter): SocketCrashGuard {
	const owners = new Set<SocketCrashGuardOwner>();
	let installed = false;
	let suppressedCount = 0;
	const recordedErrorObjects = new WeakSet<object>();
	let lastRecordedPrimitive: { value: unknown; at: number } | undefined;

	let savedMethods: Record<EmitterMethodName, SavedMethod> | undefined;
	let origRawListeners: ((event: string | symbol) => AnyListener[]) | undefined;
	let trackingByEvent: Record<GuardedProcessEvent, EventTracking> | undefined;

	const hasEnabledOwner = (): boolean => {
		for (const owner of owners) {
			try {
				if (owner.isEnabled()) return true;
			} catch {
				// Ignore faulty owner checks so crash handling never throws recursively.
			}
		}
		return false;
	};

	const recordSuppressedOnce = (error: unknown, event: GuardedProcessEvent): void => {
		if (error && typeof error === "object") {
			if (recordedErrorObjects.has(error)) return;
			recordedErrorObjects.add(error);
		} else {
			const now = Date.now();
			if (lastRecordedPrimitive && lastRecordedPrimitive.value === error && now - lastRecordedPrimitive.at < 10) {
				return;
			}
			lastRecordedPrimitive = { value: error, at: now };
		}

		suppressedCount++;
		for (const owner of [...owners]) {
			try {
				if (owner.isEnabled()) {
					owner.onSuppressed?.(error, event);
				}
			} catch {
				// Never throw from inside an uncaughtException / unhandledRejection handler.
			}
		}
	};

	const shouldSuppress = (error: unknown, event: GuardedProcessEvent): boolean => {
		if (!hasEnabledOwner()) return false;
		if (!isTransientSocketCrashError(error)) return false;
		recordSuppressedOnce(error, event);
		return true;
	};

	const removeTrackedEntry = (tracking: EventTracking, entry: WrappedListenerEntry): void => {
		tracking.entryByWrapper.delete(entry.wrapper);
		const list = tracking.wrapperByOriginal.get(entry.original);
		if (!list) return;
		const idx = list.indexOf(entry);
		if (idx !== -1) {
			list.splice(idx, 1);
		}
		if (list.length === 0) {
			tracking.wrapperByOriginal.delete(entry.original);
		}
	};

	const wrapListener = (
		event: GuardedProcessEvent,
		listener: AnyListener,
		once: boolean,
		prepend: boolean,
	): AnyListener => {
		if (typeof listener !== "function") return listener;
		const tracking = trackingByEvent?.[event];
		if (!tracking || listener === tracking.fallbackListener || tracking.entryByWrapper.has(listener)) {
			return listener;
		}

		const entry: WrappedListenerEntry = {
			original: listener,
			wrapper: listener,
			once,
		};

		const wrapper: AnyListener = function wrappedProcessErrorListener(
			this: unknown,
			error: unknown,
			...rest: unknown[]
		): unknown {
			if (shouldSuppress(error, event)) {
				return undefined;
			}
			if (once && savedMethods) {
				removeTrackedEntry(tracking, entry);
				savedMethods.removeListener.fn.call(target, event, wrapper);
			}
			return listener.call(this, error, ...rest);
		};

		entry.wrapper = wrapper;
		tracking.entryByWrapper.set(wrapper, entry);
		let list = tracking.wrapperByOriginal.get(listener);
		if (!list) {
			list = [];
			tracking.wrapperByOriginal.set(listener, list);
		}
		if (prepend) {
			list.unshift(entry);
		} else {
			list.push(entry);
		}
		return wrapper;
	};

	const popTrackedWrapper = (event: GuardedProcessEvent, listener: AnyListener): AnyListener => {
		const tracking = trackingByEvent?.[event];
		if (!tracking) return listener;

		const existingEntry = tracking.entryByWrapper.get(listener);
		if (existingEntry) {
			removeTrackedEntry(tracking, existingEntry);
			return existingEntry.wrapper;
		}

		const list = tracking.wrapperByOriginal.get(listener);
		if (!list || list.length === 0) {
			return listener;
		}
		const entry = list.pop()!;
		if (list.length === 0) {
			tracking.wrapperByOriginal.delete(listener);
		}
		tracking.entryByWrapper.delete(entry.wrapper);
		return entry.wrapper;
	};

	const createFallbackListener = (event: GuardedProcessEvent): AnyListener => {
		const fallback: AnyListener = function realtrySocketCrashFallback(error: unknown): void {
			if (shouldSuppress(error, event)) {
				return;
			}
			// If any other listener exists (e.g. Pi's InteractiveMode crash handler or a test harness),
			// let that listener handle the real error untouched.
			const current = origRawListeners ? origRawListeners.call(target, event) : target.rawListeners(event);
			const hasOtherListeners = current.some((fn) => fn !== fallback);
			if (hasOtherListeners) {
				return;
			}
			// No other listener is present: restore default fatal behavior for real errors.
			if (savedMethods) {
				savedMethods.removeListener.fn.call(target, event, fallback);
			} else {
				target.removeListener(event, fallback);
			}
			throw error;
		};
		return fallback;
	};

	const install = (): void => {
		if (installed) return;
		installed = true;

		const methods: Record<EmitterMethodName, SavedMethod> = {
			on: saveEmitterMethod(target, "on"),
			addListener: saveEmitterMethod(target, "addListener"),
			once: saveEmitterMethod(target, "once"),
			prependListener: saveEmitterMethod(target, "prependListener"),
			prependOnceListener: saveEmitterMethod(target, "prependOnceListener"),
			off: saveEmitterMethod(target, "off"),
			removeListener: saveEmitterMethod(target, "removeListener"),
			removeAllListeners: saveEmitterMethod(target, "removeAllListeners"),
		};
		savedMethods = methods;
		origRawListeners = target.rawListeners as (event: string | symbol) => AnyListener[];

		trackingByEvent = {
			uncaughtException: {
				wrapperByOriginal: new Map(),
				entryByWrapper: new Map(),
				fallbackListener: createFallbackListener("uncaughtException"),
			},
			unhandledRejection: {
				wrapperByOriginal: new Map(),
				entryByWrapper: new Map(),
				fallbackListener: createFallbackListener("unhandledRejection"),
			},
		};

		// Wrap any listeners already registered before realtry loaded (e.g. after `/reload` in Pi).
		for (const event of GUARDED_EVENTS) {
			const tracking = trackingByEvent[event];
			const existing = origRawListeners.call(target, event).slice();
			for (const entry of existing) {
				methods.removeListener.fn.call(target, event, entry);
			}
			for (const entry of existing) {
				const underlying =
					typeof (entry as unknown as { listener?: unknown }).listener === "function"
						? (entry as unknown as { listener: AnyListener }).listener
						: entry;
				const isOnce = underlying !== entry;
				const wrapped = wrapListener(event, underlying, isOnce, false);
				methods.addListener.fn.call(target, event, wrapped);
			}
			methods.addListener.fn.call(target, event, tracking.fallbackListener);
		}

		const record = target as unknown as Record<EmitterMethodName, AnyListener>;

		record.on = function patchedOn(this: EventEmitter, event: string | symbol, listener: AnyListener) {
			if (this === target && isGuardedEvent(event)) {
				return methods.on.fn.call(this, event, wrapListener(event, listener, false, false));
			}
			return methods.on.fn.call(this, event, listener);
		};

		record.addListener = function patchedAddListener(this: EventEmitter, event: string | symbol, listener: AnyListener) {
			if (this === target && isGuardedEvent(event)) {
				return methods.addListener.fn.call(this, event, wrapListener(event, listener, false, false));
			}
			return methods.addListener.fn.call(this, event, listener);
		};

		record.once = function patchedOnce(this: EventEmitter, event: string | symbol, listener: AnyListener) {
			if (this === target && isGuardedEvent(event)) {
				// Use origOn + manual removal on non-suppressed errors so a swallowed socket hang up
				// never consumes a `once` listener.
				return methods.on.fn.call(this, event, wrapListener(event, listener, true, false));
			}
			return methods.once.fn.call(this, event, listener);
		};

		record.prependListener = function patchedPrependListener(
			this: EventEmitter,
			event: string | symbol,
			listener: AnyListener,
		) {
			if (this === target && isGuardedEvent(event)) {
				return methods.prependListener.fn.call(this, event, wrapListener(event, listener, false, true));
			}
			return methods.prependListener.fn.call(this, event, listener);
		};

		record.prependOnceListener = function patchedPrependOnceListener(
			this: EventEmitter,
			event: string | symbol,
			listener: AnyListener,
		) {
			if (this === target && isGuardedEvent(event)) {
				return methods.prependListener.fn.call(this, event, wrapListener(event, listener, true, true));
			}
			return methods.prependOnceListener.fn.call(this, event, listener);
		};

		record.off = function patchedOff(this: EventEmitter, event: string | symbol, listener: AnyListener) {
			if (this === target && isGuardedEvent(event)) {
				return methods.off.fn.call(this, event, popTrackedWrapper(event, listener));
			}
			return methods.off.fn.call(this, event, listener);
		};

		record.removeListener = function patchedRemoveListener(
			this: EventEmitter,
			event: string | symbol,
			listener: AnyListener,
		) {
			if (this === target && isGuardedEvent(event)) {
				return methods.removeListener.fn.call(this, event, popTrackedWrapper(event, listener));
			}
			return methods.removeListener.fn.call(this, event, listener);
		};

		record.removeAllListeners = function patchedRemoveAllListeners(this: EventEmitter, event?: string | symbol) {
			if (this === target && trackingByEvent) {
				if (event === undefined) {
					for (const guarded of GUARDED_EVENTS) {
						trackingByEvent[guarded].wrapperByOriginal.clear();
						trackingByEvent[guarded].entryByWrapper.clear();
					}
				} else if (isGuardedEvent(event)) {
					trackingByEvent[event].wrapperByOriginal.clear();
					trackingByEvent[event].entryByWrapper.clear();
				}
			}
			return methods.removeAllListeners.fn.call(this, event);
		};
	};

	const uninstall = (): void => {
		if (!installed || !savedMethods || !trackingByEvent || !origRawListeners) return;
		installed = false;

		const methods = savedMethods;
		const trackingMap = trackingByEvent;
		const rawListenersFn = origRawListeners;

		// Restore original listeners in exact order, unwrapping every tracked wrapper.
		for (const event of GUARDED_EVENTS) {
			const tracking = trackingMap[event];
			const current = rawListenersFn.call(target, event).slice();
			for (const fn of current) {
				methods.removeListener.fn.call(target, event, fn);
			}
			for (const fn of current) {
				if (fn === tracking.fallbackListener) continue;
				const entry = tracking.entryByWrapper.get(fn);
				if (entry) {
					if (entry.once) {
						methods.once.fn.call(target, event, entry.original);
					} else {
						methods.addListener.fn.call(target, event, entry.original);
					}
				} else {
					methods.addListener.fn.call(target, event, fn);
				}
			}
			tracking.wrapperByOriginal.clear();
			tracking.entryByWrapper.clear();
		}

		for (const name of Object.keys(methods) as EmitterMethodName[]) {
			restoreEmitterMethod(target, name, methods[name]);
		}

		savedMethods = undefined;
		origRawListeners = undefined;
		trackingByEvent = undefined;
	};

	return {
		registerOwner(owner: SocketCrashGuardOwner): () => void {
			owners.add(owner);
			install();
			let released = false;
			return () => {
				if (released) return;
				released = true;
				owners.delete(owner);
				if (owners.size === 0) {
					uninstall();
				}
			};
		},
		isInstalled(): boolean {
			return installed;
		},
		getSuppressedCount(): number {
			return suppressedCount;
		},
		resetSuppressedCount(): void {
			suppressedCount = 0;
		},
	};
}

export function getProcessSocketCrashGuard(): SocketCrashGuard {
	const holder = globalThis as unknown as Record<symbol, SocketCrashGuard | undefined>;
	let guard = holder[PROCESS_CRASH_GUARD_SYMBOL];
	if (!guard) {
		guard = createSocketCrashGuard(process);
		holder[PROCESS_CRASH_GUARD_SYMBOL] = guard;
	}
	return guard;
}

export function registerSocketCrashGuardOwner(owner: SocketCrashGuardOwner): () => void {
	return getProcessSocketCrashGuard().registerOwner(owner);
}
