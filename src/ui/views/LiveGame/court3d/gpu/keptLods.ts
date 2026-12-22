import type { Mesh } from "../meshBody.ts";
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

export const lodsToKeep = (m: Mesh) =>
	coarserMadeHere(m).map(({ wear, key, made: lods }) => {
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
	});

// Whether those kept are the ones this mesh is drawn with: each outfit's
// made from just what it is made from here (see men.ts lodKeySteps).
export const lodsKept = (m: Mesh): boolean => {
	const kept = new Set(m.lods.map((l) => l.key));
	return coarserMadeHere(m, true).every(({ key }) => kept.has(key));
};
