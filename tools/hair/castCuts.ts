// EACH CUT AS A HEAD SEEN SMALL HAS IT (public/img/hair/casts.bin - see
// court3d/hairCasts.ts): his hair's cards laid on one usual head by the
// game's own code, looked at from the middle of him, and each way out kept -
// how far off his skin the last of his hair is there, how lit, how much of
// it. A few KB a cut, where its cards are some hundreds.
// usage: node tools/hair/castCuts.ts
// (After any cut's cards, its picture of locks or how they are laid
// (hairCards.ts) change; then CASTS_URL's v in hairCasts.ts.)
import fs from "node:fs";
import { gzipSync } from "node:zlib";
import type { FaceConfig } from "facesjs";
import {
	headPlan,
	layersFrom,
	SMALL_TILE,
} from "../../src/ui/views/LiveGame/court3d/faceLayers.ts";
import {
	CARD_FILES,
	CARD_POINT,
	cardsAtlas,
	cardsLod,
	fullGroomed,
	HANGING,
	joinCards,
	parseCards,
	ROOT,
	ROPE_ROOT,
	scalpAt,
	THIN,
	cardsThin,
	type CardsKit,
	type CardsLod,
} from "../../src/ui/views/LiveGame/court3d/hairCards.ts";
import { scalpOf } from "../../src/ui/views/LiveGame/court3d/hairMass.ts";
import {
	CUT_CELL,
	CUT_HANGS,
	CUT_MAGIC,
	CUT_PIC,
	CUT_SCALP,
} from "../../src/ui/views/LiveGame/court3d/hairCasts.ts";
import {
	FINE,
	INK,
	look,
	reader,
	S,
	type Seen,
	sm,
	some,
} from "../../src/ui/views/LiveGame/court3d/castLook.ts";
import {
	filledIn,
	middleOf,
	xyzOf,
} from "../../src/ui/views/LiveGame/court3d/headCast.ts";
import {
	HEAD_POINT,
	HEAD_SMALL,
	headField,
	headMeshes,
} from "../../src/ui/views/LiveGame/court3d/headGeo.ts";
import { parseLocks } from "./locks.ts";

const PUBLIC = `${import.meta.dirname}/../../public`;
const read = (file: string) => {
	const b = fs.readFileSync(file);
	return b.buffer.slice(
		b.byteOffset,
		b.byteOffset + b.byteLength,
	) as ArrayBuffer;
};
// (The game's own loading, off the disk.)
globalThis.fetch = (async (url: string) => {
	const file = [PUBLIC, `${PUBLIC}/basketball`]
		.map((d) => d + url.split("?")[0])
		.find((f) => fs.existsSync(f));
	return file
		? new Response(read(file))
		: new Response(undefined, { status: 404 });
}) as typeof fetch;
const { loadMan } =
	await import("../../src/ui/views/LiveGame/court3d/manHead.ts");
const { svgPainter } =
	await import("../../src/ui/views/LiveGame/court3d/svgPaint.ts");
const locks = parseLocks(read(`${import.meta.dirname}/small.bin`));

// A USUAL HEAD: a plain face of faces.js's, neither lean nor full.
const FACE = {
	fatness: 0.45,
	teamColors: ["#89bfd3", "#7a1319", "#07364f"],
	hairBg: { id: "none" },
	body: { id: "body", color: "#c68642", size: 1 },
	jersey: { id: "jersey" },
	ear: { id: "ear1", size: 1 },
	head: { id: "head1", shave: "rgba(0,0,0,0)" },
	eyeLine: { id: "none" },
	smileLine: { id: "none", size: 1 },
	miscLine: { id: "none" },
	facialHair: { id: "none" },
	eye: { id: "eye1", angle: 0, size: 1 },
	eyebrow: { id: "eyebrow1", angle: 0, size: 1 },
	hair: { id: "short", color: "#272421", flip: false },
	mouth: { id: "straight", flip: false, size: 1 },
	nose: { id: "nose1", flip: false, size: 1 },
	glasses: { id: "none" },
	accessories: { id: "none" },
} as unknown as FaceConfig;

const kitOf = (id: string): CardsKit | undefined => {
	const { files, hang } = CARD_FILES[id]!;
	return files
		? joinCards(
				files.map(kitOf),
				files.slice(1).some((file) => CARD_FILES[file]?.hang),
			)
		: parseCards(read(`${PUBLIC}/img/hair/cards/${id}.bin`), !!hang);
};
// (Only the cards that grow on him: for a cut laid out past his hairline,
// where his own drawing of it grows them - see hairCards.ts cardsLod.)
const PER = 7;
const grownOnly = (
	L: CardsLod,
	id: string,
	scalp: NonNullable<ReturnType<typeof scalpOf>>,
): CardsLod => {
	const per = L.rows * L.across;
	const ropes = !!CARD_FILES[id]!.whole && !!CARD_FILES[id]!.hang;
	const least = cardsThin(id) || CARD_FILES[id]!.whole ? THIN.root : ROOT[0];
	const kept: number[] = [];
	let ropeD = 0;
	for (let c = 0; c < L.cards; c++) {
		const o = (c * per + Math.floor(L.across / 2)) * PER;
		let [, d] = scalpAt(scalp, L.pts[o]!, L.pts[o + 1]!, L.pts[o + 2]!);
		if (ropes) {
			if (L.pts[o + 6]! < ROPE_ROOT) {
				ropeD = d;
			}
			d = ropeD;
		}
		if (d >= least) {
			kept.push(c);
		}
	}
	const pts = new Float32Array(kept.length * per * PER);
	for (const [i, c] of kept.entries()) {
		pts.set(L.pts.subarray(c * per * PER, (c + 1) * per * PER), i * per * PER);
	}
	return { ...L, cards: kept.length, pts };
};

// (Where it might grow: all over where it does on him and so many of his
// scalp's points round it - where his hairline is, each man's own.)
const ROUND = 5;
const roundAbout = (scalp: NonNullable<ReturnType<typeof scalpOf>>) => {
	let on = scalp.dens.map((d) => (d >= THIN.edge ? 1 : 0));
	for (let k = 0; k < ROUND; k++) {
		const was = on;
		on = was.map((v, p) =>
			v === 1 || [...scalp.near[p]!].some((q) => was[q] === 1) ? 1 : 0,
		);
	}
	return on;
};

// (How lit a lock is, in dark hair and in fair, straight and coiled: as
// gpu/hairCards.ts FRAG has it.)
const litAt = (one: number, long: number, fair: number) => {
	const deep =
		long > 1.15
			? 0.55 + 0.2 * fair + (0.45 - 0.2 * fair) * sm(1.2, 1.9, long)
			: 0.7 + 0.15 * fair + (0.3 - 0.15 * fair) * sm(0.1, 1, long);
	const own = Math.min(1.6, one * 2.5);
	const k = Math.min(own, 1);
	const ao = deep * (0.45 + 0.55 * k);
	return (
		(0.4 + 0.4 * k) * (1 + Math.max(own - 1, 0) * 0.6) * (0.25 + 0.75 * ao)
	);
};

const man = await loadMan();
const { w, h } = CUT_PIC;
const cuts: { id: string; head: Float32Array; px: Uint8Array }[] = [];
for (const id of Object.keys(CARD_FILES)) {
	const file = CARD_FILES[id]!;
	const kit = kitOf(id);
	const plan = await headPlan({
		face: { ...FACE, hair: { ...FACE.hair, id } },
		colors: undefined,
		capOn: false,
		bare: false,
		grow: true,
		beards: true,
		drawn: true,
		sculpt: false,
		small: true,
	});
	if (!kit || !plan.tone.grow) {
		console.log(id, "not grown");
		continue;
	}
	const paint = svgPainter(SMALL_TILE.w, SMALL_TILE.h);
	const F = headField(
		layersFrom(
			plan.tiles.map((svg) => (svg ? paint(svg) : undefined)),
			SMALL_TILE,
		),
		plan.tone,
		undefined,
		man,
	)!;
	const m = headMeshes(F, HEAD_SMALL.cells, undefined, HEAD_SMALL.first, true)
		.meshes[0]!;
	const scalp = scalpOf(
		{ ...F, grow: F.grow!, sil: F.sil! },
		m,
		m.ears.points,
		HEAD_POINT,
	)!;
	const over = !!file.over;
	const L0 = kit.lods[1] ?? kit.lods[0]!;
	const L = over ? grownOnly(L0, id, scalp) : L0;
	const all = { ...scalp, dens: roundAbout(scalp) };
	const cards = cardsLod(all, L, id, false);

	const n = S.w * S.h;
	const C = middleOf(m.points);
	const skin: Seen = {
		r: new Float32Array(n),
		ink: new Float32Array(n * INK),
	};
	look(skin, C, xyzOf(m.points, HEAD_POINT), m.idx, () => true, 0, true);
	filledIn(skin);
	const seen: Seen = { r: new Float32Array(n), ink: new Float32Array(n * INK) };
	const per = CARD_POINT / 4;
	const f = new Float32Array(cards.points.buffer);
	const i16 = new Int16Array(cards.points.buffer);
	const atlas = cardsAtlas(id);
	const pic = locks.get(atlas.name)!;
	const at = reader(pic.w, pic.h, pic.px, 2);
	const t = new Float32Array(2);
	const t2 = new Float32Array(2);
	look(seen, C, xyzOf(f, per), cards.idx, (a, b, c, ba, bb, bc, ink, o) => {
		const get = (k: number) =>
			(i16[a * per * 2 + 12 + k]! * ba +
				i16[b * per * 2 + 12 + k]! * bb +
				i16[c * per * 2 + 12 + k]! * bc) /
			32767;
		const long = get(2) * 2;
		at(get(0), get(1), t);
		at(get(0) + (atlas.both ? 0.5 : 0), get(1), t2);
		if (sm(0.12, 0.7, Math.max(t[1]!, t2[1]!) / 255) <= some(o)) {
			return false;
		}
		ink[0] = litAt(t[0]! / 255, long, 0);
		ink[1] = litAt(t[0]! / 255, long, 1);
		ink[2] = litAt(t2[0]! / 255, long, 0);
		ink[3] = long > HANGING ? 1 : 0;
		return true;
	},
		0,
		true,
	);

	// (Each pixel of it: those of its looks with hair there.)
	const off = new Float32Array(w * h);
	const lit = new Float32Array(w * h);
	const much = new Float32Array(w * h);
	const hangs = new Uint8Array(w * h);
	let fair = 0;
	let coil = 0;
	let sum = 0;
	let most = 0;
	for (let j = 0; j < h; j++) {
		for (let i = 0; i < w; i++) {
			const p = j * w + i;
			let k = 0;
			let hang = 0;
			for (let y = 0; y < FINE; y++) {
				for (let x = 0; x < FINE; x++) {
					const o = (j * FINE + y) * S.w + i * FINE + x;
					const up = seen.r[o]! - skin.r[o]!;
					if (seen.r[o]! <= 0 || up <= 0) {
						continue;
					}
					k += 1;
					off[p]! += up;
					lit[p]! += seen.ink[o * INK]!;
					sum += seen.ink[o * INK]!;
					fair += seen.ink[o * INK + 1]!;
					coil += seen.ink[o * INK + 2]!;
					hang += seen.ink[o * INK + 3]!;
				}
			}
			if (k > 0) {
				off[p]! /= k;
				lit[p]! /= k;
				much[p] = k / FINE ** 2;
				hangs[p] = hang * 2 > k ? 1 : 0;
				most = Math.max(most, off[p]!);
			}
		}
	}
	// (Between two of its locks, but for a cut with a part between its rows:
	// as those round it - no hole in it down to his skin.)
	const near = (p: number, by: number) => {
		const j = Math.floor(p / w);
		const out: number[] = [];
		for (let y = Math.max(0, j - by); y <= Math.min(h - 1, j + by); y++) {
			for (let x = -by; x <= by; x++) {
				out.push(y * w + (((p % w) + x + w) % w));
			}
		}
		return out;
	};
	if (!file.bare) {
		for (let pass = 0; pass < 2; pass++) {
			const was = much.slice();
			for (let p = 0; p < w * h; p++) {
				const round = near(p, 1).filter((q) => q !== p && was[q]! >= 0.5);
				if (was[p]! < 0.5 && round.length >= 5) {
					const mean = (of: ArrayLike<number>) =>
						round.reduce((a, q) => a + of[q]!, 0) / round.length;
					off[p] = mean(off);
					lit[p] = mean(lit);
					much[p] = mean(was);
					hangs[p] = Math.round(mean(hangs));
				}
			}
		}
	}
	const px = new Uint8Array(w * h * CUT_CELL);
	for (let p = 0; p < w * h; p++) {
		const amid = near(p, 2).some((q) => much[q]! > 0 && !hangs[q]);
		px[p] = Math.round((off[p]! / most) * 255);
		px[w * h + p] = Math.round(Math.min(1, lit[p]!) * 255);
		px[w * h * 2 + p] =
			Math.round(much[p]! * 4) +
			hangs[p]! * CUT_HANGS +
			(amid && hangs[p] === 0 ? CUT_SCALP : 0);
	}
	const groomed = fullGroomed(scalp, L0, id, false);
	const head = Float32Array.from([
		most / 255,
		fair / sum,
		coil / sum,
		...(groomed ?? []),
	]);
	cuts.push({ id, head, px });
	console.log(
		id.padEnd(18),
		`off ${most.toFixed(0)} fair x${(fair / sum).toFixed(2)} coil x${(coil / sum).toFixed(2)}`,
		`${((much.reduce((a, b) => a + b, 0) / (w * h)) * 100).toFixed(0)}% ${gzipSync(px).length}`,
	);
}

// The file: "CUT1", how many; each cut's name (20 letters at most), how many
// numbers go with it, those, and its pixels - then all of them, one cut after
// another.
const parts: Buffer[] = [];
const first = Buffer.alloc(8);
first.writeUInt32LE(CUT_MAGIC, 0);
first.writeUInt32LE(cuts.length, 4);
parts.push(first);
for (const { id, head, px } of cuts) {
	const b = Buffer.alloc(24);
	b.write(id, 0, "latin1");
	b.writeUInt32LE(head.length, 20);
	parts.push(b, Buffer.from(head.buffer), Buffer.from(px));
}
const file = Buffer.concat(parts);
fs.writeFileSync(`${PUBLIC}/img/hair/casts.bin`, file);
console.log("casts.bin", file.length, "gzipped", gzipSync(file).length);
