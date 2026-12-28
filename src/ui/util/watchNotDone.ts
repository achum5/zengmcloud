import { NotDone } from "../../common/notDone.ts";
import { showNotification } from "./showNotification.ts";

// The same one twice within this long is one tap's (it made two calls).
const ONE_TAP_MS = 1000;

// What an online league turned away and no page had anything to say about
// (common/notDone.ts): said here, every time.
export const watchNotDone = () => {
	let last: { text: string; at: number } | undefined;
	window.addEventListener("unhandledrejection", (event) => {
		const { reason } = event;
		if (!(reason instanceof NotDone)) {
			return;
		}
		event.preventDefault();
		const now = Date.now();
		if (last?.text === reason.message && now - last.at < ONE_TAP_MS) {
			return;
		}
		last = { text: reason.message, at: now };
		showNotification({
			type: "error",
			text: reason.message,
			persistent: true,
		});
	});
};
