import { workerReport, type WorkerHeld } from "./held.ts";
import type { HeadDeep } from "./headGeo.ts";
import { headOf } from "./headMake.ts";
import type { Ask, Told } from "./headWorker.ts";

// The buffers under the arrays in it, each once (to be handed over, not
// copied).
const buffersIn = (o: object, into = new Set<ArrayBuffer>()) => {
	for (const v of Object.values(o)) {
		if (ArrayBuffer.isView(v)) {
			if (v.buffer instanceof ArrayBuffer) {
				into.add(v.buffer);
			}
		} else if (v && typeof v === "object") {
			buffersIn(v, into);
		}
	}
	return into;
};

// THE WORKER'S SIDE (see src/heads): each head built as it is asked for, and
// handed back - to the page, or to whoever it is handed a channel to by
// the page (the court on a thread of its own - see courtThread.ts).
type HeadsEnd = {
	postMessage: (
		m: Told & { held?: WorkerHeld },
		how: { transfer: ArrayBuffer[] },
	) => void;
	onmessage: ((e: MessageEvent) => unknown) | null;
};
export const serveHeads = (end: HeadsEnd = self as unknown as HeadsEnd) => {
	const post = (told: Told, transfer: ArrayBuffer[] = []) => {
		// (And what it holds of its own, for the page's log: see held.ts.)
		end.postMessage({ ...told, held: workerReport() }, { transfer });
	};
	end.onmessage = async (e: MessageEvent<Ask | { port: MessagePort }>) => {
		if ("port" in e.data) {
			serveHeads(e.data.port as unknown as HeadsEnd);
			return;
		}
		const { n, ask } = e.data;
		let deep: HeadDeep | undefined;
		try {
			deep = await headOf(ask);
		} catch {
			deep = undefined;
		}
		post({ n, deep }, deep ? [...buffersIn(deep)] : []);
	};
	post({ ready: true });
};
