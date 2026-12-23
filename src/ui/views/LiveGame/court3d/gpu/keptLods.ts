import { posedAs } from "../lodPoses.ts";
import { type Mesh, STREET_LOD_WEARS, STREET_WEAR } from "../meshBody.ts";
import { STREET_LODS, streetPair } from "../streetLods.ts";
import { coarserMadeHere } from "./men.ts";

// HIS COARSER BODIES AS THEY ARE KEPT in bodyLods.data.ts (see men.ts
// coarserWith): each outfit's as this code makes them from the mesh as it is
// baked - its lists one after another, as text. Written by
// tools/court3d-body/lods.ts, held to by bodyLods.test.ts; nothing of the
// game's own.
const b64 = (a: ArrayBufferView) => {
	const b = new Uint8Array(a.buffer, a.byteOffset, a.byteLength);
	let s = "";
	for (let i = 0; i < b.length; i += 0x8000) {
		s += String.fromCharCode(...b.subarray(i, i + 0x8000));
	}
	return btoa(s);
};

type Made = ReturnType<typeof coarserMadeHere>[number];
export const lodsMade = (m: Mesh, wears?: readonly number[]): Made[] =>
	coarserMadeHere(m, false, wears, posedAs);
export const asKept = ({ wear, key, made: lods }: Made) => {
	const faces = lods.reduce((s, l) => s + l.kind.length, 0);
	const wide = lods.some((l) => l.tris.some((v) => v > 0xffff));
	const tris = wide ? new Uint32Array(faces * 3) : new Uint16Array(faces * 3);
	const kind = new Uint8Array(faces);
	let at = 0;
	for (const l of lods) {
		tris.set(l.tris, at * 3);
		kind.set(l.kind, at);
		at += l.kind.length;
	}
	return {
		wear,
		key,
		counts: lods.map((l) => l.kind.length),
		wide,
		tris: b64(tris),
		kind: b64(kind),
	};
};
export const lodsToKeep = (m: Mesh, wears?: readonly number[]) =>
	lodsMade(m, wears).map(asKept);

// Whether those kept are the ones this mesh is drawn with: each outfit's
// made from just what it is made from here (see men.ts lodKeySteps).
export const lodsKept = (m: Mesh): boolean => {
	const kept = new Set(m.lods.map((l) => l.key));
	return coarserMadeHere(m, true).every(({ key }) => kept.has(key));
};

// The same of those in street clothes, a file each (see streetLods.ts): the
// pair a wear is, its file, and whether each is this mesh's.
export const streetPairOf = (wear: number) => streetPair(wear - STREET_WEAR);
export const streetLodsOf = (wear: number) =>
	STREET_LODS[streetPairOf(wear)]!();
export const streetLodsKept = async (m: Mesh): Promise<boolean[]> => {
	const out: boolean[] = [];
	for (const wear of STREET_LOD_WEARS) {
		const { LODS } = await streetLodsOf(wear);
		// (Told by all of what it was made from: the count a game goes by (see
		// men.ts coarserWith) is the same for clothes baked again, so it is not
		// to know whose these are.)
		const lods = [{ ...LODS, wear: -1 }];
		const [now] = coarserMadeHere({ ...m, lods }, true, [wear]);
		out.push(now?.key === LODS.key);
	}
	return out;
};
