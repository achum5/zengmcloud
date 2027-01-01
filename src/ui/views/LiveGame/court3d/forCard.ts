import { readNow, shelvesHere } from "./shelf.ts";

// WHAT IS KEPT FOR ANOTHER CARD, PUT BY. A building's points and faces, the
// men's: gone to the graphics card once, and looked at here next to never after
// that - a place for a camera found in its stands, a card made again when one
// is lost - and held open all game for it, 7 MB of a phone's memory
// (2027-01-01). So once they are on the card they go into a Blob, which the
// browser keeps outside what the page holds (see shelf.ts), and are read back
// the moment they are asked for (`toHand`) - to be put by again after.
type Numbers =
	| Uint8Array
	| Uint16Array
	| Int16Array
	| Uint32Array
	| Float32Array;
type Kept = {
	of: { [name: string]: unknown };
	// (Each of its lists: none of it, of the same kind, and how long it is.)
	lists: { name: string; none: Numbers; n: number }[];
	store?: Blob;
	// (Since when it is to hand, none: put by.)
	since: number | undefined;
};
// (Let be this long once they were looked at, ms.)
const LET_BE_MS = 8_000;
const all = new WeakMap<object, Kept>();
// (Those to hand.)
const open = new Set<Kept>();
const WIDE = 4;
const roomFor = ({ none, n }: Kept["lists"][number]) =>
	Math.ceil((n * none.BYTES_PER_ELEMENT) / WIDE) * WIDE;

// On the card now, these of `of`'s lists.
export const onTheCard = <T extends object>(
	of: T,
	names: readonly (keyof T & string)[],
): void => {
	if (!shelvesHere() || all.has(of)) {
		return;
	}
	const kept: Kept = {
		of: of as Kept["of"],
		lists: names.flatMap((name) => {
			const list = of[name] as Numbers | undefined;
			return list ? [{ name, none: list.slice(0, 0), n: list.length }] : [];
		}),
		since: performance.now(),
	};
	all.set(of, kept);
	open.add(kept);
};
// `of`, its lists there to be read.
export const toHand = <T extends object>(of: T): T => {
	const kept = all.get(of);
	if (!kept) {
		return of;
	}
	if (kept.since === undefined) {
		const read = readNow(kept.store!);
		let at = 0;
		for (const list of kept.lists) {
			const { name, none, n } = list;
			kept.of[name] = new (none.constructor as new (
				b: ArrayBuffer,
				at: number,
				n: number,
			) => Numbers)(read, at, n);
			at += roomFor(list);
		}
		open.add(kept);
	}
	kept.since = performance.now();
	return of;
};
// ONCE A FRAME, BETWEEN FRAMES (see courtFrames.ts): one of them at a time.
export const putByOnCard = (): void => {
	const now = performance.now();
	for (const kept of open) {
		if (now - kept.since! < LET_BE_MS) {
			continue;
		}
		const { of, lists } = kept;
		if (!kept.store) {
			kept.store = new Blob(
				lists.flatMap((list) => {
					const has = of[list.name] as Numbers;
					return [
						has as Uint8Array<ArrayBuffer>,
						new Uint8Array(roomFor(list) - has.byteLength),
					];
				}),
			);
		}
		for (const { name, none } of lists) {
			of[name] = none;
		}
		kept.since = undefined;
		open.delete(kept);
		return;
	}
};
