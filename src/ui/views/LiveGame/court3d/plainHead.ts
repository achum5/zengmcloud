import { CAST, CAST_POINTS } from "./castLook.ts";
import type { HeadCast } from "./headCast.ts";
import { HEAD_SMALL, type HeadDeep } from "./headGeo.ts";

// A HEAD TO STAND IN FOR HIS OWN, there from a man's first frame till his own
// is made (see faces.ts loadHead): nobody's face, in his skin and with his
// hair's color - or none - drawn as every head seen small is (see
// gpu/headCasts.ts). Two of them (tools/heads/plain.ts), his colors put on: a
// few hundredths of a millisecond. (It was his face's drawing, flat, 9 ms of
// the page each, and a man flat one moment and with depth the next.)

export const PLAIN_MAGIC = 0x314e4c50;
export const PLAIN_URL = "/img/heads/plain.bin?v=1";
// (Each pixel: how much of his skin's color, how much of his hair's, a
// hundred to 1 - then what is its own, his eyes and his lips.)
export const PLAIN_CELL = 6;
export const PLAIN_ONE = 100;
type Plain = {
	points: Int16Array<ArrayBuffer>;
	px: Uint8Array;
	reach: number;
};
// (With hair, and without.)
type Plains = readonly [Plain, Plain];

export const parsePlain = (b: ArrayBuffer): Plains | undefined => {
	const v = new DataView(b);
	if (b.byteLength < 4 || v.getUint32(0, true) !== PLAIN_MAGIC) {
		return undefined;
	}
	const pixels = CAST.pic.w * CAST.pic.h * PLAIN_CELL;
	const size = 4 + CAST_POINTS * 8 + pixels;
	const one = (o: number): Plain => ({
		reach: v.getFloat32(o, true),
		points: Int16Array.from({ length: CAST_POINTS * 4 }, (_, i) =>
			v.getInt16(o + 4 + i * 2, true),
		),
		px: new Uint8Array(b, o + 4 + CAST_POINTS * 8, pixels),
	});
	return [one(4), one(4 + size)];
};

let plains: Plains | undefined;
let loading: Promise<unknown> | undefined;
export const loadPlain = async (): Promise<void> => {
	if (!plains) {
		loading ??= fetch(PLAIN_URL)
			.then((r) => (r.ok ? r.arrayBuffer() : undefined))
			.then(
				(b) => {
					plains = b && parsePlain(b);
				},
				() => undefined,
			)
			.finally(() => {
				loading = undefined;
			});
		await loading;
	}
};

const bytesOf = (color: string): number[] => {
	const hex = /^#([\da-f]{6})$/i.exec(color)?.[1];
	return hex
		? [0, 2, 4].map((k) => Number.parseInt(hex.slice(k, k + 2), 16))
		: (/^rgba?\(([^)]*)\)$/i.exec(color)?.[1]?.split(",").map(Number) ?? [
				128, 128, 128,
			]);
};
const none = async () => undefined;
// (One for all in the same colors: a page of the card for each of those, not
// for each of the men.)
const KEPT = 64;
const made = new Map<string, HeadDeep>();
// (`hair`: none on a bald head. Undefined till they are loaded.)
export const plainHead = (
	skin: string,
	hair: string | undefined,
): HeadDeep | undefined => {
	if (!plains) {
		return undefined;
	}
	const key = `${skin}|${hair ?? ""}`;
	let out = made.get(key);
	if (!out) {
		const { points, px, reach } = plains[hair ? 0 : 1];
		const s = bytesOf(skin);
		const h = bytesOf(hair ?? skin);
		const { w, h: tall } = CAST.pic;
		const pic = new Uint8Array(w * tall * 4);
		for (let p = 0; p < w * tall; p++) {
			const o = p * PLAIN_CELL;
			for (let k = 0; k < 3; k++) {
				pic[p * 4 + k] = Math.min(
					255,
					(s[k]! * px[o]! + h[k]! * px[o + 1]!) / PLAIN_ONE + px[o + 2 + k]!,
				);
			}
			pic[p * 4 + 3] = px[o + 5]!;
		}
		const cast: HeadCast = { points, pic, reach };
		out = {
			pic: { w: 0, h: 0, data: new Uint8ClampedArray(0) },
			bump: { w: 0, h: 0, data: new Uint8Array(0) },
			meshes: [],
			reach,
			first: HEAD_SMALL.first,
			cast,
			close: none,
		};
		if (made.size >= KEPT) {
			made.clear();
		}
		made.set(key, out);
	}
	return out;
};
