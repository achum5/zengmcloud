import { holdSize } from "../held.ts";
import { setNet } from "./men.ts";
import { readNet, sumsSoon } from "./net.ts";

// THE NETWORK MEN MOVE BY (public/img/moves/mover.bin - see net.ts), fetched
// once, where the picture is made. Not in yet, or not to be had: the game's own
// men.
const MOVER_URL = "/img/moves/mover.bin?v=37";
let loading: Promise<void> | undefined;
// (`url`: another sport's.)
export const loadMover = (url = MOVER_URL): Promise<void> => {
	loading ??= fetch(url)
		.then((r) => {
			if (!r.ok) {
				throw new Error(`mover: ${r.status}`);
			}
			// (Gzipped.)
			return new Response(
				r.body!.pipeThrough(new DecompressionStream("gzip")),
			).arrayBuffer();
		})
		.then(async (bytes) => {
			const net = readNet(new Uint8Array(bytes), await sumsSoon());
			setNet(net);
			// (Counted while it is held: see held.ts.)
			holdSize("data", net, net.bytes);
		})
		.catch((error: unknown) => {
			// (Tried again the next time it is asked for.)
			loading = undefined;
			throw error;
		});
	return loading;
};
