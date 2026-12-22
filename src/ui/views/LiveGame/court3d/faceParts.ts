import type { FaceConfig } from "facesjs";

// EVERY FACES.JS PART AS A 3D OBJECT, for a head built round his drawing
// (see headGeo.ts HeadTone.drawn): each drawing of a part - each nose,
// mouth, eye... - traced from faces.js's SVG and sculpted in Blender
// (tools/heads/parts, README.md there), in three levels of detail (as fine
// as his head's meshes - see headGeo.ts HEAD_CELLS), in the drawing's own
// SVG coordinates; put on him with faces.js's own transform for it (see
// partPlacements: where faces.js puts it, turned, sized, mirrored, as fat
// as he is), standing out of his face's own shape there. A part is added
// by building its file and listing it in PART_FILES - nothing else.

// THE PARTS THERE ARE (public/img/heads/parts/<part>.bin): `v` bumped with
// each build of one.
export const PART_FILES: Record<string, { v: number }> = {
	nose: { v: 12 },
	ear: { v: 9 },
	eyeLine: { v: 2 },
	smileLine: { v: 2 },
	miscLine: { v: 2 },
};
export const partUrl = (part: string) =>
	`/img/heads/parts/${part}.bin?v=${PART_FILES[part]?.v ?? 0}`;

// A level of detail of one: each point where it is (the drawing's own SVG
// coordinates, faces.js units - z out of his face - `q` to a unit), which
// way it faces (127 to a unit), how dark it is there (0 - 255: a nostril);
// its triangles.
export type PartLod = {
	pos: Int16Array;
	nor: Int8Array;
	shade: Uint8Array;
	idx: Uint16Array;
};
// HIS SKIN'S OWN RELIEF where a line is drawn on him (a crease - see
// tools/heads/parts/relief.py), no object of its own: the height of it over
// his face's own shape every `res` units across a box from (x0, y0) in the
// drawing's own coordinates, `w` by `h` of them (a byte each, `lo` - `top`:
// down into his face in a crease, up out of it either side), row by row
// down it; and how shaded down in it (0 - 255).
export type PartRelief = {
	x0: number;
	y0: number;
	res: number;
	w: number;
	h: number;
	top: number;
	lo: number;
	z: Uint8Array;
	d: Uint8Array;
};
export type PartKit = {
	part: string;
	q: number;
	// Colored his skin, the lines drawn there on it where it faces ahead
	// ("skin" - a nose); or the drawing's own color there all over it
	// ("drawn" - lips, a brow).
	paint: "skin" | "drawn";
	// Standing out of his face's own shape there ("face"), or where it is
	// in his head ("free" - z from the middle of his face); or his ear, laid
	// on the side of his head by itself (see headGeo.ts earMeshes).
	rest: "face" | "free" | "ear";
	// What of his face's own relief it takes the place of (see headGeo.ts
	// reliefAt: "nose", "brow", "nasion", "eyes", "cheeks", "lips", "fold",
	// "chin").
	replaces: string[];
	// Each drawing: its box as faces.js's getBBox has it (x, y, w, h - what
	// faces.js places, turns and sizes it round), its levels of detail; a
	// nose's middle across, its root and its foot (see headGeo.ts noseOn).
	ids: Record<
		string,
		{
			bbox: [number, number, number, number];
			lods: PartLod[];
			relief?: PartRelief;
			pins?: [number, number, number];
		}
	>;
};

type Meta = Omit<PartKit, "ids"> & {
	ids: Record<
		string,
		{
			bbox: [number, number, number, number];
			lods: {
				nv: number;
				nt: number;
				pos: number;
				nor: number;
				shade: number;
				idx: number;
			}[];
			pins?: [number, number, number];
			relief?: Omit<PartRelief, "z" | "d" | "lo"> & {
				at: number;
				lo?: number;
			};
		}
	>;
};

export const parsePart = (buf: ArrayBuffer): PartKit => {
	const head = new Uint8Array(buf, 0, 8);
	if (String.fromCharCode(...head.subarray(0, 4)) !== "FPK1") {
		throw new Error("not a faces.js part");
	}
	const n = new DataView(buf).getUint32(4, true);
	const meta = JSON.parse(
		new TextDecoder().decode(new Uint8Array(buf, 8, n)),
	) as Meta;
	const at = 8 + n;
	const take = (o: number, bytes: number) => {
		const b = buf.slice(at + o, at + o + bytes);
		if (b.byteLength !== bytes) {
			throw new Error("faces.js part cut short");
		}
		return b;
	};
	const ids: PartKit["ids"] = {};
	for (const [id, m] of Object.entries(meta.ids)) {
		ids[id] = {
			bbox: m.bbox,
			...(m.pins && { pins: m.pins }),
			lods: m.lods.map((l) => ({
				pos: new Int16Array(take(l.pos, l.nv * 6)),
				nor: new Int8Array(take(l.nor, l.nv * 3)),
				shade: new Uint8Array(take(l.shade, l.nv)),
				idx: new Uint16Array(take(l.idx, l.nt * 6)),
			})),
		};
		const r = m.relief;
		if (r) {
			const n = r.w * r.h;
			const both = new Uint8Array(take(r.at, n * 2));
			ids[id]!.relief = {
				x0: r.x0,
				y0: r.y0,
				res: r.res,
				w: r.w,
				h: r.h,
				top: r.top,
				lo: r.lo ?? 0,
				z: both.subarray(0, n),
				d: both.subarray(n),
			};
		}
	}
	return { ...meta, ids };
};

const loading = new Map<string, Promise<PartKit | undefined>>();
export const loadPart = (part: string): Promise<PartKit | undefined> => {
	let got = loading.get(part);
	if (!got) {
		const mine = (async () => {
			try {
				const r = await fetch(partUrl(part));
				return r.ok ? parsePart(await r.arrayBuffer()) : undefined;
			} catch {
				return undefined;
			}
		})();
		got = mine;
		loading.set(part, mine);
		// (Not had: asked for again, next time.)
		void mine.then((kit) => {
			if (!kit && loading.get(part) === mine) {
				loading.delete(part);
			}
		});
	}
	return got;
};
// (Those his face has - see FaceParts.)
export type PartKits = Record<string, PartKit>;
export const loadParts = async (parts: FaceParts): Promise<PartKits> => {
	const names = [...new Set(parts.features.map((f) => f.part))];
	const kits = await Promise.all(names.map(loadPart));
	const out: PartKits = {};
	names.forEach((name, i) => {
		const kit = kits[i];
		if (kit) {
			out[name] = kit;
		}
	});
	return out;
};

// (Those whose drawing is left off his face where they are had in 3D: a
// nose, no lines round it - a real one there; the lines on his face, his
// skin creased there instead - not his blush or his freckles, none of
// them had in 3D: the color of his skin, drawn - see faces.ts.)
export const UNDRAWN = new Set(["nose", "eyeLine", "smileLine", "miscLine"]);
// (Those of his left off his drawing: had in 3D.)
export const undrawnOf = async (parts: FaceParts): Promise<Set<string>> => {
	const kits = await loadParts(parts);
	return new Set(
		parts.features
			.filter((f) => UNDRAWN.has(f.part) && kits[f.part]?.ids[f.id])
			.map((f) => f.part),
	);
};

// HIS FACE'S PARTS, as faces.js has them: which of each, how big, turned,
// mirrored - those there are 3D objects of (see PART_FILES) - and how fat
// he is.
export type PartFeature = {
	part: string;
	id: string;
	size?: number;
	angle?: number;
	flip?: boolean;
};
// (`woman`: drawn as one - faces.js's own eyes, brows or hair for one.)
export type FaceParts = {
	fatness: number;
	features: PartFeature[];
	woman?: true;
};
export const facePartsOf = (face: FaceConfig): FaceParts | undefined => {
	const features: PartFeature[] = [];
	for (const part of Object.keys(PART_FILES)) {
		const f = (face as unknown as Record<string, Record<string, unknown>>)[
			part
		];
		const id = f?.id;
		if (!f || typeof id !== "string" || id === "none") {
			continue;
		}
		features.push({
			part,
			id,
			...(typeof f.size === "number" && { size: f.size }),
			...(typeof f.angle === "number" && { angle: f.angle }),
			...(f.flip === true && { flip: true }),
		});
	}
	const woman = [face.eye, face.eyebrow, face.hair].some((f) =>
		f?.id?.startsWith("female"),
	);
	return features.length > 0
		? {
				fatness: typeof face.fatness === "number" ? face.fatness : 0.5,
				features,
				...(woman && { woman }),
			}
		: undefined;
};

// WHERE FACES.JS PUTS EACH PART (its display(): null, as drawn), and those
// it makes as wide as he is fat.
export const FACE_POSITIONS: Record<
	string,
	(readonly [number, number] | null)[]
> = {
	hairBg: [null],
	ear: [
		[55, 325],
		[345, 325],
	],
	head: [null],
	eyeLine: [null],
	smileLine: [
		[150, 435],
		[250, 435],
	],
	miscLine: [null],
	facialHair: [null],
	eye: [
		[140, 310],
		[260, 310],
	],
	eyebrow: [
		[140, 270],
		[260, 270],
	],
	mouth: [[200, 440]],
	nose: [[200, 370]],
	hair: [null],
	glasses: [null],
	accessories: [null],
};
const FATTENED = new Set([
	"hairBg",
	"ear",
	"head",
	"facialHair",
	"hair",
	"glasses",
	"accessories",
]);
// (x' = a x + c y + e, y' = b x + d y + f: SVG's matrix.)
export type Affine = readonly [number, number, number, number, number, number];
const times = (m: Affine, n: Affine): Affine => [
	m[0] * n[0] + m[2] * n[1],
	m[1] * n[0] + m[3] * n[1],
	m[0] * n[2] + m[2] * n[3],
	m[1] * n[2] + m[3] * n[3],
	m[0] * n[4] + m[2] * n[5] + m[4],
	m[1] * n[4] + m[3] * n[5] + m[5],
];
const move = (x: number, y: number): Affine => [1, 0, 0, 1, x, y];
// (Scaled round its box's middle, as faces.js's scaleCentered.)
const scaledAbout = (
	sx: number,
	sy: number,
	cx: number,
	cy: number,
): Affine => [sx, 0, 0, sy, cx * (1 - sx), cy * (1 - sy)];
const turnedAbout = (deg: number, cx: number, cy: number): Affine => {
	const t = (deg * Math.PI) / 180;
	const c = Math.cos(t);
	const s = Math.sin(t);
	return [c, s, -s, c, cx - c * cx + s * cy, cy - s * cx - c * cy];
};
// FACES.JS'S OWN TRANSFORM OF A PART, each place it is drawn (see its
// drawFeature): moved to its place (its box's middle there - a nose drawn
// from the side, its edge), turned (the second of two the other way),
// sized and mirrored round its box's middle (the second of two mirrored),
// an ear moved in as he is thin; a part drawn as it is, as wide as he is
// fat. Each op on its box as drawn (getBBox does not see the transform
// faces.js puts on the part), each after the last in its list - so the
// last first, on the drawing.
export const partPlacements = (
	f: PartFeature,
	bbox: readonly [number, number, number, number],
	fatness: number,
): Affine[] => {
	const [bx, by, bw, bh] = bbox;
	const cx = bx + bw / 2;
	const cy = by + bh / 2;
	const positions = FACE_POSITIONS[f.part] ?? [null];
	const fat = FATTENED.has(f.part);
	const out: Affine[] = [];
	positions.forEach((pos, i) => {
		const list: Affine[] = [];
		if (pos) {
			const edge =
				f.part === "nose" && (f.id === "nose4" || f.id === "pinocchio");
			const ax = edge ? (f.flip ? bx + bw : bx) : cx;
			list.push(move(pos[0] - ax, pos[1] - cy));
		}
		if (f.angle !== undefined) {
			list.push(turnedAbout((i === 0 ? 1 : -1) * f.angle, cx, cy));
		}
		const s = f.size ?? 1;
		if (f.flip || i === 1) {
			list.push(scaledAbout(-s, s, cx, cy));
		} else if (s !== 1) {
			list.push(scaledAbout(s, s, cx, cy));
		}
		if (fat && pos) {
			list.push(move(31 * (1 - fatness) - bx, -by));
		}
		if (fat && positions.length === 1 && !pos) {
			list.push(scaledAbout(0.8 + 0.2 * fatness, 1, cx, cy));
		}
		out.push(list.reduce<Affine>((m, n) => times(m, n), [1, 0, 0, 1, 0, 0]));
	});
	return out;
};
