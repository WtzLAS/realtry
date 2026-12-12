import {
	createAssistantMessageEventStream,
	type Api,
	type AssistantMessage,
	type AssistantMessageEventStream,
	type Context,
	type Model,
	type ModelsSimpleStreamOptions,
} from "@earendil-works/pi-ai";
import { formatDurationMs } from "./settings.ts";

const EMPTY_USAGE = {
	input: 0,
	output: 0,
	cacheRead: 0,
	cacheWrite: 0,
	totalTokens: 0,
	cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 },
};

export interface StreamWatchdogOptions {
	/** Inactivity timeout in milliseconds; <= 0 disables stall detection. */
	stallTimeoutMs: number;
	/** Suppress built-in provider SDK retry loops so realtry owns backoff and Escape cancellation. */
	suppressProviderRetries?: boolean;
	/** Notified whenever the live stall deadline moves (`Date.now() + stallTimeoutMs`) or clears (`undefined`). */
	onDeadlineChange?: (deadlineAt: number | undefined) => void;
}

function buildStreamError(
	model: Model<Api>,
	partial: AssistantMessage | undefined,
	stopReason: "error" | "aborted",
	errorMessage: string,
): AssistantMessage {
	if (partial) {
		// Pi's partial is live. A late provider update must not change a settled attempt.
		return { ...structuredClone(partial), stopReason, errorMessage };
	}
	return {
		role: "assistant",
		content: [],
		api: model.api,
		provider: model.provider,
		model: model.id,
		usage: {
			...EMPTY_USAGE,
			cost: { ...EMPTY_USAGE.cost },
		},
		stopReason,
		errorMessage,
		timestamp: Date.now(),
	};
}

/**
 * Wrap a single `streamSimple` invocation with:
 * 1. `maxRetries: 0` (when `suppressProviderRetries !== false`) so provider SDKs do not hide
 *    retries inside unmonitored internal loops.
 * 2. An inactivity stall timer (`stallTimeoutMs`) reset on every HTTP header, raw SSE frame,
 *    and parsed `AssistantMessageEvent`. When it fires while the caller's `signal` has NOT been
 *    aborted by the user, only the child request signal is aborted and the stream resolves
 *    immediately with `stopReason: "error"` so `realtry` can omit and retry cleanly.
 */
export function invokeStreamWithWatchdog<TContext extends Context>(
	invoke: (
		model: Model<Api>,
		context: TContext,
		options?: ModelsSimpleStreamOptions,
	) => AssistantMessageEventStream | Promise<AssistantMessageEventStream>,
	model: Model<Api>,
	context: TContext,
	options: ModelsSimpleStreamOptions | undefined,
	watchdog: StreamWatchdogOptions,
): AssistantMessageEventStream {
	const callerSignal = options?.signal;
	const { stallTimeoutMs, onDeadlineChange } = watchdog;
	const outerStream = createAssistantMessageEventStream();
	const wrappedOptions: ModelsSimpleStreamOptions = {
		...options,
		...(watchdog.suppressProviderRetries !== false ? { maxRetries: 0 } : {}),
	};

	let settled = false;
	let latestPartial: AssistantMessage | undefined;
	let timer: ReturnType<typeof setTimeout> | undefined;

	// Clean up at the first terminal event, even if the provider never returns.
	// A late event from this attempt must not clear the next attempt's deadline.
	const settle = () => {
		if (settled) return false;
		settled = true;
		callerSignal?.removeEventListener("abort", onCallerAbort);
		if (timer) {
			clearTimeout(timer);
			timer = undefined;
			onDeadlineChange?.(undefined);
		}
		return true;
	};

	const fail = (reason: "error" | "aborted", message: string) => {
		if (!settle()) return;
		const error = buildStreamError(model, latestPartial, reason, message);
		outerStream.push({ type: "error", reason, error });
		outerStream.end(error);
	};

	const onCallerAbort = () => fail("aborted", "Operation aborted");
	if (callerSignal?.aborted) {
		onCallerAbort();
		return outerStream;
	}
	callerSignal?.addEventListener("abort", onCallerAbort, { once: true });

	const touchActivity = () => {
		if (!timer) return;
		timer.refresh();
		onDeadlineChange?.(Date.now() + stallTimeoutMs);
	};

	if (stallTimeoutMs > 0) {
		const stallController = new AbortController();
		wrappedOptions.signal = callerSignal
			? AbortSignal.any([callerSignal, stallController.signal])
			: stallController.signal;
		wrappedOptions.onResponse = async (response, responseModel) => {
			touchActivity();
			await options?.onResponse?.(response, responseModel);
		};
		wrappedOptions.onProviderStreamEvent = async (data, eventModel) => {
			touchActivity();
			await options?.onProviderStreamEvent?.(data, eventModel);
		};
		// A hung provider may leave this as the only handle keeping a headless run alive.
		timer = setTimeout(() => {
			const label = formatDurationMs(stallTimeoutMs, "0ms");
			const message = `Stream stalled: no response activity for ${label} (realtry timeout)`;
			fail("error", message);
			stallController.abort(new Error(message));
		}, stallTimeoutMs);
		onDeadlineChange?.(Date.now() + stallTimeoutMs);
	} else {
		onDeadlineChange?.(undefined);
	}

	void (async () => {
		try {
			const innerStream = await invoke(model, context, wrappedOptions);
			if (settled) return;
			for await (const event of innerStream) {
				if (settled) return;
				if (event.type === "done" || event.type === "error") {
					settle();
					outerStream.push(event);
					outerStream.end();
					return;
				}
				latestPartial = event.partial;
				touchActivity();
				outerStream.push(event);
			}
			if (settled) return;
			const result = await innerStream.result();
			if (settle()) outerStream.end(result);
		} catch (error) {
			fail("error", error instanceof Error ? error.message : String(error));
		}
	})();

	return outerStream;
}
