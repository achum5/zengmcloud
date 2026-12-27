import { GRIDIRON, type GridironFit } from "../field3d/gridironKit.ts";
import type { PicCanvas } from "./canvases.ts";
import type { HeadDrawn } from "./gpu/heads3d.ts";
import type { BODY_LODS } from "./bodyLods.data.ts";
import type { ClothData, STAFF_CLOTHS } from "./staffWear.ts";
import type { StreetBottom, StreetTop } from "./streetWear.ts";

// A SPORT'S OWN UNIFORM. One engine draws every sport's men: the same body,
// skin, head, hands and shoes, under the same lights. What another sport
// plays in is made as cloth of its own on that body, as the officials' and
// the coaches' clothes are (tools/court3d-body staffwear.py), and told here:
// its points and faces, how it is painted, how it is lettered. The court's
// own - the jersey and the shorts - is the body's (see meshBody.ts WEAR);
// a basketball build has none here, and its programs for the card, its
// mesh and what it fetches are word for word what they were.

// Which garment a point is in (see meshBody.ts GARB, staffWear.ts
// STAFF_GARB: 16 - 28; a player's street clothes from 32).
export const OWN_GARB = { top: 29, legs: 30 } as const;

export type OwnFit = GridironFit;
export type OwnKit = {
	// Its garments, baked as the officials' and the coaches' are: one
	// outfit, of all of them.
	mesh: () => Promise<ClothData>;
	// Who else is in its games, by what they wear: which of the officials' and
	// the coaches' clothes, which tops with which bottoms (see meshBody.ts
	// wearOf) - nobody in any other, none of those made ready.
	also: {
		staff: readonly (typeof STAFF_CLOTHS)[number][];
		street: readonly (readonly [StreetTop, StreetBottom])[];
	};
	// All of those men's coarser bodies, made once (see gpu/men.ts coarserWith):
	// from the mesh with this uniform on it, not a basketball build's.
	lods: () => Promise<typeof BODY_LODS>;
	// How it is painted: the body of `bool ownKit(int kind, vec3 q)` - `q` a
	// point of it as made, at rest (heights: f forward, s his left, u up),
	// `kind` which part of him (sculpt.ts kinds) - on its garments; false,
	// painted as any man is. (`arms`: which of him his upper arms are.) And
	// what of his trunk itself shows by them, `bool ownUnder(int part, vec3 q)`
	// (`part`: `trunk`, `neck`, `hips`) - false, his skin; and his hands, over them as
	// they are, `void ownHand(float palm, int side)` (`palm` how much of it is
	// the inside of his hand, 0 to 1; `side` 0 his right).
	glsl: (names: {
		f1: (n: number) => string;
		arms: readonly [number, number];
		trunk: number;
		neck: number;
		hips: number;
	}) => string;
	// What that is told for him: its colors (0 - 255, and a fourth number of
	// its own), each in a place of its own (sculptGl.ts names).
	params: (
		fit: OwnFit,
		set: (name: OwnParam, a: number, b: number, c: number, d: number) => void,
	) => void;
	// His lettering, laid out on a sheet: `ppf` pixels to a foot, of a man
	// `H` feet tall.
	letters: (
		fit: OwnFit,
		number: string,
		name: string,
		size: { w: number; h: number; ppf: number; H: number },
		canvas: (w: number, h: number) => PicCanvas,
	) => PicCanvas | undefined;
	// What goes on their heads, drawn once they are (see gpu/heads3d.ts):
	// whether it could be yet.
	onHeads: (
		gl: WebGL2RenderingContext,
		heads: readonly HeadDrawn[],
		view: Float32Array,
		tint: readonly number[],
		real: boolean,
		bones: WebGLTexture | null,
		// Whether the phone's coarse mode is on, so a sport can share a face
		// budget among what it draws on the heads (see field3d helmetCap.ts).
		coarse: boolean,
	) => boolean;
	// And so many faces that comes to on a phone: out of what is their heads'
	// (see PHONE_HEADS), most of a head in a helmet being under it.
	facesOnHeads: (heads: readonly HeadDrawn[]) => number;
};
// Where its paint keeps its numbers: those only a suit, a warm-up top or a
// uniform drawn from a picture have, none of them worn with it.
export type OwnParam =
	| "C_SHIRT"
	| "C_TIE"
	| "C_STRIPES"
	| "C_SIDES"
	| "C_LAPEL"
	| "WJ0"
	| "WJ1"
	| "WS0"
	| "WS1";

export const OWN_KIT: OwnKit | undefined =
	typeof __SPORT !== "undefined" && __SPORT === "football"
		? GRIDIRON
		: undefined;
