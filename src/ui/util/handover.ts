import {
	HANDOVER_CHANNEL,
	type HandoverMessage,
} from "../../common/handover.ts";
import { safeLocalStorage } from "./safeLocalStorage.ts";

// The page's side of it: see common/handover.ts.

// (Kept on the device: every tab goes to the same worker.)
const NAME_KEY = "sharedWorkerName";
export const sharedWorkerName = (): string =>
	safeLocalStorage.getItem(NAME_KEY) ?? "";

// (No word from it for this long, asked whether it is there; there, and still no
// word this long after: out of reach.)
const ASK_MS = 4000;
const REACH_MS = 1500;

// Until `heard`: whether the worker is there but out of reach, and then, once it
// has saved and shut down, `onGone` - the next one has its new name by then.
export const watchForStuckWorker = ({
	path,
	name,
	heard,
	log,
	onGone,
}: {
	path: string;
	name: string;
	heard: AbortSignal;
	log: (text: string) => void;
	onGone: () => void;
}) => {
	if (typeof BroadcastChannel === "undefined") {
		return;
	}
	const channel = new BroadcastChannel(HANDOVER_CHANNEL);
	const say = (type: HandoverMessage["type"]) => {
		channel.postMessage({ type, path, name } satisfies HandoverMessage);
	};
	const asking = setInterval(() => {
		say("there");
	}, ASK_MS);
	let leaving: ReturnType<typeof setTimeout> | undefined;
	const stop = () => {
		clearInterval(asking);
		clearTimeout(leaving);
		channel.close();
	};
	heard.addEventListener("abort", stop, { once: true });
	channel.onmessage = ({ data }: MessageEvent<HandoverMessage>) => {
		if (data.path !== path || data.name !== name) {
			return;
		}
		if (data.type === "here") {
			leaving ??= setTimeout(() => {
				clearInterval(asking);
				log("backend out of reach (another tab of the game is stuck)");
				say("leave");
			}, REACH_MS);
		} else if (data.type === "gone") {
			stop();
			safeLocalStorage.setItem(NAME_KEY, data.next!);
			log("it saved and shut down");
			onGone();
		}
	};
};
