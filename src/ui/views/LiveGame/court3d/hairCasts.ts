import { CAST, FINE, INK, S, type Seen, sm, some, WAYS } from "./castLook.ts";
import {
	CARD_FILES,
	cardsCombed,
	cardsThin,
	EDGE,
	fullAt,
	fullOf,
	cardsAtlas,
	ROOT,
	scalpUnder,
	THIN,
} from "./hairCards.ts";
import {
	CUTS as GROWN,
	FACE_FRONT,
	grownFront,
	grownSide,
	picGrown,
} from "./hairGrown.ts";
import { earOf, MASS_Y } from "./hairMass.ts";
import { HEAD_MID, HEAD_POINT, type HeadField } from "./headGeo.ts";
import { hairUnder } from "./headStrap.ts";

// HIS HAIR ON HIS HEAD SEEN SMALL (see headCast.ts), READY MADE: a light head
// was given his cut's cards, all of them, laid on his own skull one by one,
// only to be looked at from the middle of him a pixel at a time - a third of
// the work of making it, and nearly all of what it had to wait for: each
// cut's cards some hundreds of KB, a dozen or more cuts a game. So each cut
// is laid once, on a usual head, and looked at there (tools/hair/
// castCuts.ts): every way out from the middle of him how far off his skin
// the last of it is, how lit, how much of it there is. All of the cuts in one
// file smaller than two of them were. On each man's head it stands that far
// off his own skin - as full as he is drawn, only where his own hair grows,
// his hairline his own (see hairCards.ts cardsLod, whose rules these are).

// (Its pixels: as a cast's picture's. Each: how far off his skin, how lit, how
// much of it in fours - and whether it hangs off his head, and whether his
// scalp may be seen there, in among it.)
export const CUT_PIC = CAST.pic;
export const CUT_CELL = 3;
export const CUT_HANGS = 8;
export const CUT_SCALP = 16;
export const CUT_MAGIC = 0x31545543;

export type CutCast = {
	id: string;
	// (How far off his skin a pixel's number is, each.)
	unit: number;
	// (How many times as lit fair hair is, and coiled.)
	fair: number;
	coil: number;
	// (How far off his skull it was groomed to, each way - see hairCards.ts
	// fullGroomed.)
	groomed?: Float32Array;
	px: Uint8Array;
};
export const CASTS_URL = "/img/hair/casts.bin?v=1";
export const parseCuts = (b: ArrayBuffer): Map<string, CutCast> => {
	const out = new Map<string, CutCast>();
	const v = new DataView(b);
	if (b.byteLength < 8 || v.getUint32(0, true) !== CUT_MAGIC) {
		return out;
	}
	const size = CUT_PIC.w * CUT_PIC.h * CUT_CELL;
	let o = 8;
	for (let n = v.getUint32(4, true); n > 0; n--) {
		let id = "";
		for (let k = 0; k < 20 && v.getUint8(o + k) !== 0; k++) {
			id += String.fromCodePoint(v.getUint8(o + k));
		}
		const many = v.getUint32(o + 20, true);
		o += 24;
		const head = Float32Array.from({ length: many }, (_, i) =>
			v.getFloat32(o + i * 4, true),
		);
		o += many * 4;
		out.set(id, {
			id,
			unit: head[0]!,
			fair: head[1]!,
			coil: head[2]!,
			...(many > 3 && { groomed: head.slice(3) }),
			px: new Uint8Array(b, o, size),
		});
		o += size;
	}
	return out;
};
let cuts: Promise<Map<string, CutCast> | undefined> | undefined;
export const loadCuts = () => {
	cuts ??= fetch(CASTS_URL)
		.then((r) => (r.ok ? r.arrayBuffer() : Promise.reject(new Error())))
		.then(parseCuts)
		.catch(() => {
			cuts = undefined;
			return undefined;
		});
	return cuts;
};

// (His hairline drawn over so much of how thick it grows, either side of
// where it starts.)
const SOFT = 0.15;

// HIS HAIR SEEN, all round him: laid over what is seen of him so far - `skin`
// and `faces` his skin's alone, how far out and how much it faces ahead.
// (How much of it is at each look, its color and the way it faces; how much
// of his skin there is scalp, dark with its roots, and the color of that.)
export const cutLook = (
	seen: Seen,
	C: readonly [number, number, number],
	skin: Float32Array,
	faces: Float32Array,
	cut: CutCast,
	F: HeadField,
	ears: Float32Array,
):
	| {
			much: Float32Array;
			ink: Float32Array;
			scalp: Float32Array;
			under: number[];
	  }
	| undefined => {
	const grown = F.grow;
	const file = CARD_FILES[cut.id];
	if (!grown || !F.sil || !file) {
		return;
	}
	const { w, h } = CUT_PIC;
	const { px, unit } = cut;
	const { sil, sdf, zm } = F;
	// (A number of the field at a point of him, between its pixels.)
	const bil = (f: Float32Array, x: number, y: number, out: number) => {
		const fx = (x + HEAD_MID.x - F.x0) * F.scale - 0.5;
		const fy = (y + HEAD_MID.y - F.y0) * F.scale - 0.5;
		if (fx < 0 || fy < 0 || fx >= F.w - 1 || fy >= F.h - 1) {
			return out;
		}
		const x0 = Math.floor(fx);
		const y0 = Math.floor(fy);
		const tx = fx - x0;
		const ty = fy - y0;
		const o = y0 * F.w + x0;
		return (
			(f[o]! * (1 - tx) + f[o + 1]! * tx) * (1 - ty) +
			(f[o + F.w]! * (1 - tx) + f[o + F.w + 1]! * tx) * ty
		);
	};
	// (How much is drawn to grow at a point of the front of him.)
	const { data, w: pw, h: ph } = F.pic;
	const drawnAt = (x: number, y: number) => {
		const X = Math.floor((x + HEAD_MID.x - F.x0) * F.picScale);
		const Y = Math.floor((y + HEAD_MID.y - F.y0) * F.picScale);
		const o =
			Math.max(0, Math.min(ph - 1, Y)) * pw + Math.max(0, Math.min(pw - 1, X));
		return picGrown(data[o * 4 + 3]!);
	};
	const ear = earOf(ears, HEAD_POINT, GROWN[cut.id]?.over ?? 0);
	const { groomed } = cut;
	const full =
		groomed &&
		fullOf(
			{
				C: [0, MASS_Y, C[2]],
				silAt: (x, y) => bil(sil, x, y, -50),
				headAt: (x, y) => bil(sdf, x, y, -1),
			},
			grown.flip ? groomed.toReversed() : groomed,
			cut.id,
		);
	const thin = cardsThin(cut.id);
	const combed = cardsCombed(cut.id);
	const over = !!file.over;
	const { lift, whole, bare = 0 } = file;
	const edge = thin || whole ? THIN.edge : combed ? -1 : EDGE;

	const [hr, hg, hb] = grown.color;
	const lit = (hr * 0.3 + hg * 0.59 + hb * 0.11) / 255;
	const shade =
		(1 + (cut.fair - 1) * sm(0.25, 0.7, lit)) *
		(cardsAtlas(cut.id).both && grown.coil > 0.5 ? cut.coil : 1);
	const roots = scalpUnder(cut.id, [hr / 255, hg / 255, hb / 255]);

	const n = S.w * S.h;
	const much = new Float32Array(n);
	const scalp = new Float32Array(n);
	const ink = new Float32Array(n * INK);
	// (The point of his skin at a pixel of it, and the way out there.)
	const at = new Float32Array(6);
	const pointAt = (o: number) => {
		const e = o + S.w + 1;
		const r = (skin[o]! + skin[e]!) / 2;
		for (let k = 0; k < 3; k++) {
			at[k + 3] = (WAYS[o * 3 + k]! + WAYS[e * 3 + k]!) / 2;
			at[k] = C[k]! + at[k + 3]! * r;
		}
	};
	const inFile = (i: number, j: number) => j * w + (grown.flip ? w - 1 - i : i);
	// HOW MUCH GROWS AT EACH PIXEL (as hairMass.ts scalpOf has it).
	const grows = new Float32Array(w * h);
	for (let j = 0; j < h; j++) {
		for (let i = 0; i < w; i++) {
			const cell = px[w * h * 2 + inFile(i, j)]!;
			let d = cell === 0 ? 0 : 1;
			if (cell !== 0 && (cell & CUT_HANGS) === 0 && (thin || !over)) {
				const o = j * FINE * S.w + i * FINE;
				pointAt(o);
				const x = at[0]!;
				const y = at[1]!;
				const z = at[2]!;
				d = grownSide(x, y, z, grown, ear);
				const ahead = (faces[o]! + faces[o + S.w + 1]!) / 2;
				if (!grown.thin && ahead > FACE_FRONT[0] && z >= bil(zm, x, y, 0)) {
					d = grownFront(drawnAt(x, y), d, ahead, grown.crown);
				}
				if (lift) {
					d = sm(lift[0], lift[1], d);
				}
			}
			grows[j * w + i] = d;
		}
	}
	// (And between them, at each of a pixel's looks: a hairline is a line, not
	// the edges of pixels.)
	const looks = new Float32Array(FINE * FINE);
	for (let j = 0; j < h; j++) {
		for (let i = 0; i < w; i++) {
			const q = inFile(i, j);
			const cell = px[w * h * 2 + q]!;
			if (cell === 0) {
				continue;
			}
			const hangs = (cell & CUT_HANGS) > 0;
			const o = j * FINE * S.w + i * FINE;
			const d = grows[j * w + i]!;
			let most = 0;
			for (let e = 0; e < FINE * FINE; e++) {
				const i1 = (i + (e & 1 ? 1 : w - 1)) % w;
				const j1 = Math.max(0, Math.min(h - 1, j + (e >> 1 ? 1 : -1)));
				looks[e] = hangs
					? 1
					: (d * 9 +
							(grows[j * w + i1]! + grows[j1 * w + i]!) * 3 +
							grows[j1 * w + i1]!) /
						16;
				most = Math.max(most, looks[e]!);
				if (!hangs) {
					scalp[o + (e & 1) + (e >> 1) * S.w] = sm(0.03, 0.6, looks[e]!);
				}
			}
			if (most < edge - SOFT && !over) {
				continue;
			}
			pointAt(o);
			const x = at[0]!;
			const y = at[1]!;
			const z = at[2]!;
			const wx = at[3]!;
			const wy = at[4]!;
			const wz = at[5]!;
			// HOW FAR OUT IT STANDS (as hairCards.ts cardsLod lays it).
			let up =
				px[q]! *
				unit *
				(hangs
					? 1
					: thin
						? THIN.least + (1 - THIN.least) * sm(THIN.full[0], THIN.full[1], d)
						: whole || over
							? 1
							: 0.55 + 0.45 * sm(ROOT[0], ROOT[1], d));
			if (full) {
				const dy = y - MASS_Y;
				const l = Math.hypot(x, dy, z - C[2]) || 1;
				up *= fullAt(full, x / l, dy / l);
			}
			if (grown.under) {
				const free = up;
				for (let go = 0; go < 2; go++) {
					up = Math.min(
						free,
						hairUnder(grown.under, x + wx * up, y + wy * up, z + wz * up),
					);
				}
			}
			// (Hanging down past the middle of him: out of him level.)
			const ny = hangs && wy > 0 ? wy * 0.3 : wy;
			const nl = Math.hypot(wx, ny, wz) || 1;
			const k = (px[w * h + q]! / 255) * shade;
			for (let e = 0; e < FINE * FINE; e++) {
				const s = o + (e & 1) + (e >> 1) * S.w;
				const to = skin[s]! + up;
				const here =
					((cell & (CUT_HANGS - 1)) / 4) *
					(over ? 1 : sm(edge - SOFT, edge + SOFT, looks[e]!)) *
					(thin ? sm(0.06, 0.95, looks[e]!) : 1) *
					(combed ? sm(0.04, 0.35, looks[e]!) : 1);
				if (here === 0 || to <= seen.r[s]!) {
					continue;
				}
				much[s] = here;
				if (here > some(s)) {
					seen.r[s] = to;
				}
				const t = s * INK;
				ink[t] = hr * k;
				ink[t + 1] = hg * k;
				ink[t + 2] = hb * k;
				ink[t + 4] = wx / nl;
				ink[t + 5] = ny / nl;
				ink[t + 6] = wz / nl;
			}
		}
	}
	const skinIs = F.pic.data.subarray((pw - 1) * 4, pw * 4);
	return {
		much,
		ink,
		scalp,
		under: [hr, hg, hb].map(
			(c, k) => c * roots + (skinIs[k]! * 0.88 - c * roots) * bare,
		),
	};
};
