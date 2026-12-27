import {
	HANDOVER_CHANNEL,
	type HandoverMessage,
} from "../../common/handover.ts";

// The worker's side of it: see common/handover.ts.

// (Saved by then or not - something it waits on may be the stuck page's to answer -
// it goes: no worse than the browser closed on it.)
const SAVE_MS = 15_000;

export const listenForHandover = ({
	path,
	name,
	save,
	shutDown,
}: {
	path: string;
	name: string;
	save: () => Promise<void>;
	shutDown: () => void;
}) => {
	if (typeof BroadcastChannel === "undefined") {
		return;
	}
	const channel = new BroadcastChannel(HANDOVER_CHANNEL);
	const say = (type: HandoverMessage["type"], next?: string) => {
		channel.postMessage({ type, path, name, next } satisfies HandoverMessage);
	};
	let leaving = false;
	channel.onmessage = async ({ data }: MessageEvent<HandoverMessage>) => {
		if (data.path !== path || data.name !== name) {
			return;
		}
		if (data.type === "there") {
			say("here");
		} else if (data.type === "leave" && !leaving) {
			leaving = true;
			await Promise.race([
				save().catch((error: unknown) => {
					console.error(error);
				}),
				new Promise((resolve) => {
					setTimeout(resolve, SAVE_MS);
				}),
			]);
			say("gone", String(Date.now()));
			shutDown();
		}
	};
	return channel;
};
