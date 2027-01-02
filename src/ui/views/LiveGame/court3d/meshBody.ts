import { apart as onItsOwn } from "./apart.ts";
import { BODY_META } from "./bodyMesh.meta.ts";
import type { Look } from "./dress.ts";
import type { BODY_LODS } from "./bodyLods.data.ts";
import {
	type ClothFit,
	clothFitOf,
	clothKey,
	clothOff,
	clothOn,
} from "./clothMoves.ts";
import type { ShoeCut } from "./gearEra.ts";
import { HAND_META } from "./handMesh.meta.ts";
import { newRounds, type Rounds, roundsInto } from "./mass.ts";
import { type FingersOn, fingersAtRest, poseFingers } from "./handRig.ts";
import { type Neck, neckOf, neckPieces, newNeck } from "./neck.ts";
import {
	BALL,
	type Body,
	bodyOf,
	footUnder,
	handBy,
	type Limb,
	MESH_BUILD,
	mirrorSkeleton,
	poseAt,
	type Skeleton,
	skeleton,
	type V3,
} from "./poses.ts";
import { HEM_TODAY, shortsPrintUp } from "./shortsEra.ts";
import {
	outfitFaces,
	STAFF_CLOTHS,
	STAFF_ON,
	STAFF_WEAR,
	staffOf,
} from "./staffWear.ts";
import { OWN_KIT, type OwnKit } from "./ownKit.ts";
import { STREET_LODS, streetPair } from "./streetLods.ts";
import {
	STREET_BOTTOMS,
	STREET_ON,
	STREET_KIT_TOPS,
	STREET_TOPS,
	type StreetFit,
	streetFaces,
	type StreetMesh,
	streetOf,
} from "./streetWear.ts";
import {
	armOnBlade,
	newArm,
	newTrunk,
	type Piece,
	SPINE,
	type Trunk,
	trunkOf,
} from "./trunk.ts";

// HIS BODY AS ONE SKIN - a mesh of him (the court's own player built in
// Blender: see tools/court3d-body), not masses laid along his bones.
//
// Every point of it is held in the frames of the bones that move it, as
// much in each as its weights say. Posed, each bone's frame is worked out
// from the court's own skeleton - his hips and shoulders square to the way
// they face, each limb swung from the one it hangs off (never twisted round
// itself: no wrung-out elbows or knees) - and stretched along it to his own
// bones' lengths, and round it to his own build; each point goes where its
// bones carry it. Then he is drawn a pixel at a time, nearest the camera
// winning, each pixel painted and lit as the sculptor would have it (see
// sculpt.ts): his kit painted onto him where it is, the light falling on
// him smoothly.

// ---- the mesh, unpacked once -------------------------------------------------

export const unpack = <T>(b64: string, make: (buf: ArrayBuffer) => T): T => {
	const bin = atob(b64);
	const buf = new ArrayBuffer(bin.length);
	const u8 = new Uint8Array(buf);
	for (let i = 0; i < bin.length; i++) {
		u8[i] = bin.charCodeAt(i);
	}
	return make(buf);
};
// HIS PIECES: his body's (as baked - see bodyMesh.meta.ts), then his right
// hand's fingers and thumb, then his left's (see handRig.ts) - and last,
// what a man has and the bake does not: his toes, bending on the ball of his
// foot, the far end of each upper arm and forearm, turned at his shoulder
// and by his palm, and his collarbones (see jointed).
const JOINTED = [
	"toesR",
	"toesL",
	"upperTurnR",
	"upperTurnL",
	"foreTurnR",
	"foreTurnL",
	"collarR",
	"collarL",
] as const;
export const MESH_BONES: readonly string[] = [
	...BODY_META.bones,
	...HAND_META.bones.map((b) => `${b}R`),
	...HAND_META.bones.map((b) => `${b}L`),
	...JOINTED,
];
// (The piece each of them is the end of - his toes his foot's, his forearm's
// turned end his forearm's, his collarbone his shoulder's - or itself: for
// whatever asks which of him a point is, not how it bends.)
export const PIECE_OF: readonly number[] = MESH_BONES.map((b, i) =>
	/^toes|^collar|Turn/.test(b)
		? MESH_BONES.indexOf(
				b
					.replace("toes", "foot")
					.replace("collar", "shoulder")
					.replace("Turn", ""),
			)
		: i,
);
// (Each shoulder's collarbone; none, any other's.)
const COLLAR_OF = MESH_BONES.map((b) =>
	b.startsWith("shoulder")
		? MESH_BONES.indexOf(b.replace("shoulder", "collar"))
		: -1,
);
// (Where each hand's fingers start among them.)
const FINGERS_AT = [
	BODY_META.bones.length,
	BODY_META.bones.length + HAND_META.bones.length,
] as const;
export type Mesh = {
	n: number;
	// The body's own points - his uniform's are after them (see WEAR): all
	// that is drawn of him on the page.
	nBare: number;
	start: Uint32Array;
	counts: Uint8Array;
	bone: Uint8Array;
	weight: Float32Array;
	local: Float32Array;
	// His faces out of his uniform, and what each is (see sculpt.ts kinds);
	// in it (see WEAR); and every face of the mesh once.
	tris: Uint16Array;
	kind: Uint8Array;
	uniform: { tris: Uint16Array; kind: Uint8Array };
	all: { tris: Uint16Array; kind: Uint8Array };
	// What each face of `all` is worn in (see WEAR).
	wear: Uint8Array;
	arm: Uint8Array;
	// How much each point stays with his trunk as his arm goes up (0 - 1),
	// and which arm's (0 his right, 1 his left) - see underArm.
	pit: Float32Array;
	pitSide: Uint8Array;
	face: Int16Array;
	// Where each point of his uniform was as made, before it hung as cloth
	// (heights, from where it hangs, at rest - three to a point, from nBare
	// on): what is printed on it is painted there (see gpu/men.ts aPaint).
	paint: Float32Array;
	// How much of the light round it each point keeps for the creases it is
	// in, whatever he does (0 - 255: two to a point - out of his uniform, in
	// it - see tools/court3d-body/shade.py, meshOcclude.ts).
	shade: Uint8Array;
	// How some of his skin lies at rest (its normals, a unit 127), told and
	// not worked out from its faces: his neck, made of few, and his jersey's
	// top edge over it, painted his skin (see tools/court3d-body/neck.py).
	// Which points, and three to a point.
	lies?: { at: Uint16Array; nrm: Int8Array };
	// His shoe cut lower and higher, and the old canvas shoe (see
	// ShoeShape): how far each of its points is from where it is, at rest
	// (heights, three to a point, from `shoeFrom` on) - none if the body was
	// baked without them.
	shoeFrom: number;
	shoeCuts?: Partial<Record<Exclude<ShoeShape, "mid">, Float32Array>>;
	// The officials' and the coaches' clothes (see staffWear.ts): their
	// points, from `staffFrom` on; and his faces in each of their outfits
	// (by STAFF_WEAR, from 2) - none if the body was baked again without
	// them.
	staffFrom: number;
	staff?: { tris: Uint16Array; kind: Uint8Array; shown: Uint8Array }[];
	// A player's street clothes (see streetWear.ts): their points, from
	// `streetFrom` on - after the officials' and the coaches' - and his
	// faces in each top with each bottom of them, put together the first
	// time a man wears them (see streetIn) - none if the body was baked
	// again without them.
	streetFrom: number;
	street?: StreetMesh;
	streetWorn: Map<number, ReturnType<typeof streetFaces>>;
	// A sport's own uniform (see ownKit.ts): its points, after all of those -
	// from `ownFrom` on (none: n): what is before them the same mesh in every
	// sport - and his faces in it.
	ownFrom: number;
	own?: { tris: Uint16Array; kind: Uint8Array; shown: Uint8Array };
	// Where the points of the T-shirt baked under his jersey start (see WEAR:
	// nobody in it) - after the rest of his uniform's (none: staffFrom).
	teeFrom: number;
	// His coarser bodies, made once from the mesh as it is baked (see
	// gpu/men.ts coarserWith, bodyLods.data.ts): not made again on each
	// device.
	lods: typeof BODY_LODS;
	// All that is made ready at the start of a game in a sport of its own
	// uniform (see ownKit.ts `also`; none: any of it).
	only?: readonly number[];
	// How his jersey and his shorts go as cloth as he moves (see
	// clothMoves.ts), and which point of them each point of the mesh is
	// (from nBare on; from 1, 0 none) - none if the body was baked again
	// without it learned again.
	cloth?: ClothFit;
	clothPoint: Uint16Array;
};
// (The mesh itself is fetched only when a man is to be drawn as one - see
// loadMesh: most never need it.)
let mesh: Mesh | undefined;
let loading: Promise<void> | undefined;
export const meshReady = () => mesh !== undefined;
export const loadMesh = (): Promise<void> =>
	(loading ??= Promise.all([
		import("./bodyMesh.data.ts"),
		import("./staffMesh.data.ts"),
		import("./handMesh.data.ts"),
		import("./streetMesh.data.ts"),
		OWN_KIT
			? OWN_KIT.lods()
			: import("./bodyLods.data.ts").then((L) => L.BODY_LODS),
		import("./clothMoves.data.ts"),
		OWN_KIT?.mesh(),
	]).then(async (got) => {
		const [{ BODY_DATA: D }, { STAFF_DATA }, { HAND_DATA: HD }, SD, L, CM, OD] =
			got;
		// (Made in a few pieces, the page's thread let go between them: on a
		// phone, all of it at once is a long moment of the page held up.)
		const breath = () =>
			new Promise<void>((resolve) => {
				setTimeout(resolve, 0);
			});
		const all0 = {
			tris: unpack(D.tris, (b) => new Uint16Array(b)),
			kind: unpack(D.kind, (b) => new Uint8Array(b)),
		};
		const bodyCounts = unpack(D.counts, (b) => new Uint8Array(b));
		const bodyLq = unpack(D.local, (b) => new Int16Array(b));
		const sm = STAFF_ON
			? staffOf(STAFF_DATA, {
					tris: all0.tris,
					local: bodyLq,
					counts: bodyCounts,
				})
			: undefined;
		const st = STREET_ON
			? streetOf(SD.STREET_DATA, {
					tris: all0.tris,
					local: bodyLq,
					counts: bodyCounts,
				})
			: undefined;
		const om = OD
			? staffOf(OD, {
					tris: all0.tris,
					local: bodyLq,
					counts: bodyCounts,
				})
			: undefined;
		await breath();
		// (The officials' and the coaches' clothes' points after the body's
		// and his uniform's; a player's street clothes' after theirs.)
		const bodyBone = unpack(D.bone, (b) => new Uint8Array(b));
		const bodyWq = unpack(D.weight, (b) => new Uint8Array(b));
		const body = {
			counts: joinedAll(bodyCounts, sm?.counts, st?.counts, om?.counts),
			bone: joinedAll(bodyBone, sm?.bone, st?.bone, om?.bone),
			weight: joinedAll(bodyWq, sm?.weightQ, st?.weightQ, om?.weightQ),
			local: joinedAll(bodyLq, sm?.localQ, st?.localQ, om?.localQ),
			step: BODY_META.localStep,
		};
		const worn: Record<string, string> = D;
		const wear0 = worn.wear
			? unpack(worn.wear, (b) => new Uint8Array(b))
			: new Uint8Array(all0.kind.length);
		// (A body baked again without its shade - see shade.py - has none;
		// their creases' shade in or out of his uniform alike: see gpu/men.ts
		// VERT.)
		const shade0 = new Uint8Array(body.counts.length * 2).fill(255);
		if (worn.shade) {
			const sq = unpack(worn.shade, (b) => new Uint8Array(b));
			if (sq.length === BODY_META.points * 2) {
				shade0.set(sq);
			}
		}
		for (let i = 0; i < (sm?.n ?? 0); i++) {
			shade0[(BODY_META.points + i) * 2] = sm!.shade[i]!;
			shade0[(BODY_META.points + i) * 2 + 1] = sm!.shade[i]!;
		}
		const smN = sm?.n ?? 0;
		for (let i = 0; i < (st?.n ?? 0); i++) {
			shade0[(BODY_META.points + smN + i) * 2] = st!.shade[i]!;
			shade0[(BODY_META.points + smN + i) * 2 + 1] = st!.shade[i]!;
		}
		const omAt = smN + (st?.n ?? 0);
		for (let i = 0; i < (om?.n ?? 0); i++) {
			shade0[(BODY_META.points + omAt + i) * 2] = om!.shade[i]!;
			shade0[(BODY_META.points + omAt + i) * 2 + 1] = om!.shade[i]!;
		}
		const bodyFace = unpack(D.face, (b) => new Int16Array(b));
		await breath();
		// (Which cloth it was learned on: his points as baked.)
		const worked: number[][] = CM.CLOTH_DATA.garments.map(() => []);
		for (let i = 0; i < bodyCounts.length; i++) {
			const garb = garbOf({ face: bodyFace }, i);
			worked[CM.CLOTH_DATA.garments.findIndex((g) => g.garb === garb)]?.push(i);
		}
		const cloth = clothFitOf(
			CM.CLOTH_DATA,
			clothKey(
				{
					counts: bodyCounts,
					bone: bodyBone,
					weight: bodyWq,
					local: bodyLq,
				},
				worked,
			),
			MESH_BONES,
		);
		// His hands put on him at his wrists (see withHands): his body's own
		// points, then his right hand's and his left's, then his uniform's,
		// then their clothes'.
		const hands = withHands(
			body,
			all0,
			wear0,
			joinedAll(bodyFace, sm?.face, st?.face, om?.face),
			shade0,
			{
				counts: unpack(HD.counts, (b) => new Uint8Array(b)),
				bone: unpack(HD.bone, (b) => new Uint8Array(b)),
				weight: unpack(HD.weight, (b) => new Uint8Array(b)),
				local: unpack(HD.local, (b) => new Int16Array(b)),
				step: HAND_META.localStep,
				tris: unpack(HD.tris, (b) => new Uint16Array(b)),
				face: unpack(HD.face, (b) => new Int16Array(b)),
				shade: unpack(HD.shade, (b) => new Uint8Array(b)),
			},
			[sm?.hide, st?.hide, om?.hide],
		);
		const { all, wear, face, shade } = hands;
		const { counts, start, bone, weight, local } = jointed(collared(hands));
		if (sm && hands.hides[0]) {
			sm.hide = hands.hides[0] as Uint8Array;
		}
		if (st && hands.hides[1]) {
			st.hide = hands.hides[1] as Uint32Array;
		}
		if (om && hands.hides[2]) {
			om.hide = hands.hides[2] as Uint8Array;
		}
		await breath();
		const n = counts.length;
		const arm = armOf(start, bone, weight);
		const pit = underArm(start, bone, weight, local, arm);
		const bare = wornIn(all, wear, SHOWN[0]!);
		let nBare = 0;
		for (const v of bare.tris) {
			nBare = Math.max(nBare, v + 1);
		}
		const paint = new Float32Array(n * 3);
		if (worn.paint) {
			const pq = unpack(worn.paint, (b) => new Int16Array(b));
			for (let i = 0; i < pq.length; i++) {
				paint[nBare * 3 + i] = pq[i]! * BODY_META.localStep;
			}
		}
		await breath();
		const staffFrom = BODY_META.points + hands.added;
		if (sm) {
			for (let i = 0; i < sm.paintQ.length; i++) {
				paint[staffFrom * 3 + i] = sm.paintQ[i]! * BODY_META.localStep;
			}
		}
		const streetFrom = staffFrom + smN;
		if (st) {
			for (let i = 0; i < st.paintQ.length; i++) {
				paint[streetFrom * 3 + i] = st.paintQ[i]! * BODY_META.localStep;
			}
		}
		const ownFrom = staffFrom + omAt;
		if (om) {
			for (let i = 0; i < om.paintQ.length; i++) {
				paint[ownFrom * 3 + i] = om.paintQ[i]! * BODY_META.localStep;
			}
		}
		// (Each of their outfits: the body's faces out of his uniform it
		// leaves showing, and its own.)
		const staff = sm
			? STAFF_CLOTHS.map((c) =>
					outfitFaces(
						sm,
						c,
						all,
						(t) => SHOWN[0]!.includes(wear[t]!),
						staffFrom,
					),
				)
			: undefined;
		const own =
			om &&
			outfitFaces(
				om,
				Object.keys(om.outfits)[0]!,
				all,
				(t) => SHOWN[0]!.includes(wear[t]!),
				ownFrom,
				st?.kind.length,
			);
		// (Their faces drawn among every face of the mesh, once - see
		// gpu/men.ts menOnto - a player's street clothes' last: see
		// streetWear.ts streetFaces.)
		all.tris = joinedAll(
			all.tris,
			sm?.tris.map((v) => v + staffFrom),
			st?.tris.map((v) => v + streetFrom),
			om?.tris.map((v) => v + ownFrom),
		);
		all.kind = joinedAll(all.kind, sm?.kind, st?.kind, om?.kind);
		const wearAll = joinedAll(
			wear,
			new Uint8Array(all.kind.length - wear.length).fill(WEAR.staff),
		);
		// (His shoes' other cuts - see tools/court3d-body/shoes.py.)
		const cutOf = (b64: string | undefined) => {
			if (!b64) {
				return undefined;
			}
			const q = unpack(b64, (b) => new Int16Array(b));
			const off = new Float32Array(q.length);
			for (let i = 0; i < q.length; i++) {
				off[i] = q[i]! * BODY_META.localStep;
			}
			return off;
		};
		const shoe: { from: number; count: number } | undefined = (
			BODY_META as { shoe?: { from: number; count: number } }
		).shoe;
		const shoeCuts: Mesh["shoeCuts"] = {};
		for (const [shape, name] of [
			["low", "shoeLow"],
			["high", "shoeHigh"],
			["canvas", "shoeCanvas"],
		] as const) {
			const off = cutOf(worn[name]);
			if (shoe && off && off.length === shoe.count * 3) {
				shoeCuts[shape] = off;
			}
		}
		// (His T-shirt's own: see WEAR.)
		let teeFrom: number = staffFrom;
		for (let t = 0; t < wear.length; t++) {
			if (wear[t] === WEAR.tee) {
				for (let j = 0; j < 3; j++) {
					teeFrom = Math.min(teeFrom, all.tris[t * 3 + j]!);
				}
			}
		}
		// (His points as cloth, numbered: his body's before them, his hands
		// put in after those.)
		const clothPoint = new Uint16Array(staffFrom - nBare);
		if (cloth) {
			let at = 0;
			for (const points of worked) {
				for (const i of points) {
					at += 1;
					clothPoint[i + hands.added - nBare] = at;
				}
			}
		}
		const lies =
			worn.nrmAt && worn.nrm
				? {
						at: unpack(worn.nrmAt, (b) => new Uint16Array(b)).map((i) =>
							i < hands.at ? i : i + hands.added,
						),
						nrm: unpack(worn.nrm, (b) => new Int8Array(b)),
					}
				: undefined;
		mesh = {
			n,
			nBare,
			lies,
			start,
			counts,
			bone,
			weight,
			local,
			tris: bare.tris,
			kind: bare.kind,
			uniform: wornIn(all, wear, SHOWN[1]!),
			teeFrom,
			all,
			wear: wearAll,
			arm,
			pit: pit.pit,
			pitSide: pit.side,
			face,
			paint,
			shade,
			shoeFrom:
				(shoe?.from ?? 0) + (shoe && shoe.from >= hands.at ? hands.added : 0),
			shoeCuts: Object.keys(shoeCuts).length > 0 ? shoeCuts : undefined,
			staffFrom,
			staff,
			streetFrom,
			street: st,
			streetWorn: new Map(),
			ownFrom,
			own,
			lods: L,
			...(OWN_KIT ? { only: wornBySport(OWN_KIT) } : {}),
			cloth,
			clothPoint,
		};
		rounded(mesh);
	}));
// (Two runs of numbers as one - or more, those there are.)
const joined = <T extends Uint8Array | Int16Array | Uint16Array>(
	a: T,
	b: ArrayLike<number>,
): T => {
	const out = new (a.constructor as new (n: number) => T)(a.length + b.length);
	out.set(a);
	out.set(b, a.length);
	return out;
};
const joinedAll = <T extends Uint8Array | Int16Array | Uint16Array>(
	a: T,
	...more: (ArrayLike<number> | undefined)[]
): T => {
	let out = a;
	for (const b of more) {
		if (b && b.length > 0) {
			out = joined(out, b);
		}
	}
	return out;
};
// WHAT HE WEARS: his uniform - his jersey and shorts, made in Blender as
// cloth of their own (tools/court3d-body clothes.py, garments.py), his
// thighs under them - is in the mesh with the body it goes over. Each face
// says what he wears it in: whatever he wears (0); not in his uniform (1:
// the body's own shorts, his trunk under his jersey); only in it (2). (A
// loose T-shirt baked under the jersey, 4, and his skin under that, 5: his
// undershirt is one fitted to him now, painted on him - see worn.ts - and
// nobody is in that one.) (And an official's or a coach's clothes made
// as cloth, each face of them in an outfit of its own: see staffWear.ts,
// Mesh.staff.)
export const WEAR = {
	always: 0,
	bare: 1,
	uniform: 2,
	staff: 3,
	tee: 4,
	untee: 5,
} as const;
// (Who wears it: a man in his team's uniform - not in an outfit of any
// other kind, nor his street clothes. Everybody since 2026-12-01: for the
// painted one again, to compare, localStorage court3dCloth "0".)
export const CLOTH_ON = (() => {
	try {
		return globalThis.localStorage?.getItem("court3dCloth") !== "0";
	} catch {
		return true;
	}
})();
export const inUniform = (look: Look) =>
	CLOTH_ON && !look.outfit && !look.street && !look.own;
// What he is drawn in (gpu/men.ts: 0 none of his own, 1 his uniform, from
// 2 an official's or a coach's clothes made as cloth - see staffWear.ts -
// and after those, a player's street clothes made as cloth, each top with
// each bottom - see streetWear.ts).
export const STREET_WEAR = 2 + STAFF_CLOTHS.length;
export const inStaffWear = (wear: number) => wear >= 2 && wear < STREET_WEAR;
// (And after those, each top made to be worn over his uniform: see
// Outfit.over, streetWear.ts STREET_KIT_TOPS.)
export const OVER_KIT_WEAR =
	STREET_WEAR + STREET_TOPS.length * STREET_BOTTOMS.length;
// (How many there are of what he is drawn in.)
export const WEARS = OVER_KIT_WEAR + STREET_KIT_TOPS.length;
export const inStreetWear = (wear: number) =>
	wear >= STREET_WEAR && wear < WEARS;
// (And a sport's own uniform: see ownKit.ts.)
export const OWN_WEAR = WEARS;
// (All that is worn in that sport's games: out of any of it, its officials' and
// its coaches', and its own.)
const wornBySport = ({ also }: OwnKit): number[] => [
	0,
	...also.staff.map((cloth) => 2 + STAFF_CLOTHS.indexOf(cloth)),
	OWN_WEAR,
];
const overKit = (wear: number) => wear >= OVER_KIT_WEAR && wear < WEARS;
// (Clothes of his own made as cloth on him as he is, not his uniform: an
// official's or a coach's, or his street clothes.)
// (Not a top over his uniform's shorts: those are his, as long as his
// season's.)
export const inOwnCloth = (wear: number) =>
	inStaffWear(wear) ||
	(inStreetWear(wear) && !overKit(wear)) ||
	wear === OWN_WEAR;
const streetWearOf = (fit: StreetFit) =>
	STREET_WEAR +
	STREET_TOPS.indexOf(fit.top) * STREET_BOTTOMS.length +
	STREET_BOTTOMS.indexOf(fit.bottom);
// His coarser bodies in them, if they were made once (see streetLods.ts):
// fetched the first time a man wears them, and among the mesh's from then
// on. (Nothing to wait for: none were, or they are here.)
const lodsAsked = new Map<number, Promise<void>>();
const lodsIn = new Set<number>();
export const streetLodsIn = (wear: number): Promise<void> | undefined => {
	const k = wear - STREET_WEAR;
	const get =
		inStreetWear(wear) && !overKit(wear)
			? STREET_LODS[streetPair(k)]
			: undefined;
	if (!get || lodsIn.has(wear)) {
		return undefined;
	}
	let p = lodsAsked.get(wear);
	if (!p) {
		p = Promise.all([get(), loadMesh()]).then(
			([{ LODS }]) => {
				mesh!.lods = [...mesh!.lods, LODS];
				lodsIn.add(wear);
			},
			() => {
				// (Not fetched: made here.)
				lodsIn.add(wear);
			},
		);
		lodsAsked.set(wear, p);
	}
	return p;
};
export const STREET_LOD_WEARS = Array.from(
	{ length: OVER_KIT_WEAR - STREET_WEAR },
	(_, k) => STREET_WEAR + k,
).filter((w) => STREET_LODS[streetPair(w - STREET_WEAR)]);
// His faces in a top and a bottom of his street clothes, and the points of
// the mesh he is drawn with in them (see streetWear.ts streetFaces): put
// together the first time a man wears them.
export const streetIn = (m: Mesh, wear: number) => {
	const s = m.street;
	if (!s || !inStreetWear(wear)) {
		return undefined;
	}
	let f = m.streetWorn.get(wear);
	if (!f && overKit(wear)) {
		// A top over his uniform: the faces he shows in his uniform, but
		// for those the top hides - all of his jersey but what is up under
		// its hem as he bends - and up top, by its collar, his skin under
		// his jersey in place of it (see tools/court3d-body streetwear.py
		// up_top).
		const kit = [...SHOWN[1]!, WEAR.bare];
		f = streetFaces(
			s,
			[STREET_KIT_TOPS[wear - OVER_KIT_WEAR]!],
			m.all,
			(t) => kit.includes(m.wear[t]!),
			m.streetFrom,
			s.hide.length,
		);
		m.streetWorn.set(wear, f);
	} else if (!f) {
		const k = wear - STREET_WEAR;
		const top = STREET_TOPS[Math.floor(k / STREET_BOTTOMS.length)]!;
		const bottom = STREET_BOTTOMS[k % STREET_BOTTOMS.length]!;
		const bare = SHOWN[0]!;
		f = streetFaces(
			s,
			[top, bottom],
			m.all,
			(t) => bare.includes(m.wear[t]!),
			m.streetFrom,
			s.hide.length,
		);
		m.streetWorn.set(wear, f);
	}
	return f;
};
// The faces each of those of his own shows, by what they are worn in (see
// WEAR): out of his uniform, in it.
const SHOWN: Record<number, readonly number[]> = {
	0: [WEAR.always, WEAR.bare, WEAR.untee],
	1: [WEAR.always, WEAR.uniform, WEAR.untee],
};
export const wearOf = (look: Look): number => {
	if (inUniform(look)) {
		return 1;
	}
	if (look.own && !look.outfit && !look.street) {
		return mesh?.own ? OWN_WEAR : 0;
	}
	// A top of his own over his uniform's shorts - his warm-up top - made
	// as cloth hanging on him, as a shirt does: not painted on his skin,
	// every bend of his back in it (see streetIn).
	const over = look.outfit?.over;
	const kitTop = over ? STREET_KIT_TOPS.indexOf(over.top) : -1;
	if (kitTop >= 0 && CLOTH_ON && mesh?.street && !look.street) {
		return OVER_KIT_WEAR + kitTop;
	}
	const fit = look.outfit?.street;
	if (fit && mesh?.street) {
		return streetWearOf(fit);
	}
	const cloth = look.outfit?.cloth;
	return cloth && mesh?.staff ? STAFF_WEAR[cloth] : 0;
};
// ... and his faces in it.
export const facesIn = (
	m: Mesh,
	wear: number,
): { tris: Uint16Array; kind: Uint8Array } =>
	wear === 1
		? m.uniform
		: inStaffWear(wear)
			? (m.staff?.[wear - 2] ?? m)
			: wear === OWN_WEAR
				? (m.own ?? m)
				: (streetIn(m, wear) ?? m);
// His faces worn in one of `shown`.
const wornIn = (
	all: { tris: Uint16Array; kind: Uint8Array },
	wear: Uint8Array,
	shown: readonly number[],
) => {
	let n = 0;
	for (let t = 0; t < wear.length; t++) {
		n += shown.includes(wear[t]!) ? 1 : 0;
	}
	const tris = new Uint16Array(n * 3);
	const kind = new Uint8Array(n);
	let k = 0;
	for (let t = 0; t < wear.length; t++) {
		if (shown.includes(wear[t]!)) {
			tris.set(all.tris.subarray(t * 3, t * 3 + 3), k * 3);
			kind[k] = all.kind[t]!;
			k += 1;
		}
	}
	return { tris, kind };
};
// Which garment of his uniform a point of the mesh is in (see garments.py:
// its part in Mesh.face, as a shoe's point has which part of the shoe it
// is): -1, none - his body. (A T-shirt under his jersey too, worn by some:
// see WEAR.)
export const GARB = { jersey: 16, shorts: 17, thigh: 18, tee: 19 } as const;
// (Its collar's rib, and its sleeves' hems: so far in from its edges -
// heights - and as much darker.)
export const TEE_HEM = { width: 0.011, line: 0.0016, tone: 0.05 } as const;
// HIS SHORTS AS HE SITS: the cloth of their legs over the top of his thigh
// lies on it, as cloth does - not stood off it as they hang when he stands,
// open at the front. Each point of them is so far off his thigh at rest
// (its Mesh.face fourth, heights x 100000 - see tools/court3d-body
// drape.py): so much of that taken in, down to so near it (heights), as his
// thigh lies flat (of the way from upright, from and to) and the point is
// on top of it (of the way round it, up from its side).
export const DRAPE = {
	keep: 0.85,
	gap: 0.003,
	flat: [0.35, 0.85],
	up: [0.0, 0.7],
} as const;
export const DRAPE_BONES = [
	MESH_BONES.indexOf("thighR"),
	MESH_BONES.indexOf("thighL"),
] as const;
const smoothIn = (a: number, b: number, x: number) => {
	const t = Math.min(1, Math.max(0, (x - a) / (b - a)));
	return t * t * (3 - 2 * t);
};
// (A point at p, so far off his thigh at rest (heights), so much his thigh's
// (w): how far in toward the thigh's middle it goes - see DRAPE.)
const drapeIn = (
	PF: Float64Array,
	bi: number,
	w: number,
	clear: number,
	H: number,
	pf: number,
	ps: number,
	pu: number,
) => {
	const o = bi * 14;
	let af = PF[o + 5]!;
	let as = PF[o + 6]!;
	let au = PF[o + 7]!;
	const al = Math.hypot(af, as, au) || 1;
	af /= al;
	as /= al;
	au /= al;
	const df = pf - PF[o + 2]!;
	const ds = ps - PF[o + 3]!;
	const du = pu - PF[o + 4]!;
	const along = df * af + ds * as + du * au;
	const rf = df - along * af;
	const rs = ds - along * as;
	const ru = du - along * au;
	const rl = Math.hypot(rf, rs, ru);
	if (rl < 1e-6) {
		return;
	}
	const k =
		w *
		smoothIn(DRAPE.flat[0], DRAPE.flat[1], 1 - Math.abs(au)) *
		smoothIn(DRAPE.up[0], DRAPE.up[1], ru / rl);
	const pull = Math.min(
		Math.max(0, clear * DRAPE.keep - DRAPE.gap) * H * k,
		rl * 0.5,
	);
	DRAPED[0] = pf - (rf / rl) * pull;
	DRAPED[1] = ps - (rs / rl) * pull;
	DRAPED[2] = pu - (ru / rl) * pull;
};
const DRAPED = new Float64Array(3);
export const garbOf = (m: Pick<Mesh, "face">, i: number) =>
	m.face[i * 4 + 1] === 0 && m.face[i * 4]! >= GARB.jersey * 8
		? m.face[i * 4]! / 8
		: -1;
// What of his trunk is under his uniform: each of its points has how far
// under the cloth it is as the cloth hangs (heights, in Mesh.face's third,
// x 100000; less than none, out from under it - see garments.py cover).
// From this far under it, not drawn in it: so none of him comes through
// his jersey as he moves, and all of him at its neck and armholes is there
// (seen in through them, too: his jersey this near its edges goes just as
// his skin does - garments.py EDGE_SKIN).
export const UNDER_IN = 0.01;

// How much each point goes with his arm, not his body (0 - 255): his
// jersey is cut where it does (see sculpt.ts). His upper arm, forearm and
// hand all his arm's; his shoulder - the top of his chest, the front of his
// armpit, his collarbone's end - only partly, so his jersey covers his chest
// out to his deltoid, and up over his shoulders, as a fitted one does.
// (Not the bake's own, which made more of his shoulder his arm's.)
const SHOULDER_ARM = 0.3;
const ARM_BONES = MESH_BONES.map((b) =>
	/^(upper|fore|hand|thumb|index|middle|ring|little)/.test(b)
		? 1
		: /^(shoulder|collar)/.test(b)
			? SHOULDER_ARM
			: 0,
);
const armOf = (start: Uint32Array, bone: Uint8Array, weight: Float32Array) => {
	const arm = new Uint8Array(start.length - 1);
	for (let i = 0; i < arm.length; i++) {
		let a = 0;
		for (let j = start[i]!; j < start[i + 1]!; j++) {
			a += weight[j]! * ARM_BONES[bone[j]!]!;
		}
		arm[i] = Math.round(Math.min(1, a) * 255);
	}
	return arm;
};
// HIS HANDS, made in Blender on their own (see tools/court3d-body/hand.py,
// handRig.ts) and put on him here: his right hand, and the same hand
// mirrored his left - each held by his forearm, his hand and his fingers'
// own bones (see MESH_BONES) - after his body's own points, before his
// uniform's. His forearm's faces past HAND_META.foreCut (along his hand)
// are cut off it, and each hand's open end - a ring round his forearm
// there, on its own faces (see hand.py) - joined to what is left of it face
// to face: one skin. (The body as baked has no hands: a cap over his wrist.)
// (Only his forearm's open end near his wrist is joined to his hand: along
// his hand from his wrist, heights.)
const JOIN_NEAR = -0.06;
// Which way round a face goes, seen from out of his forearm (points along
// his hand, out of its palm, toward his thumb): + or -.
const outward = (
	a: readonly number[],
	b: readonly number[],
	c: readonly number[],
) => {
	const u = [b[0]! - a[0]!, b[1]! - a[1]!, b[2]! - a[2]!];
	const v = [c[0]! - a[0]!, c[1]! - a[1]!, c[2]! - a[2]!];
	const n1 = u[2]! * v[0]! - u[0]! * v[2]!;
	const n2 = u[0]! * v[1]! - u[1]! * v[0]!;
	return n1 * (a[1]! + b[1]! + c[1]!) + n2 * (a[2]! + b[2]! + c[2]!);
};
type Held = {
	counts: Uint8Array;
	bone: Uint8Array;
	weight: Uint8Array;
	local: Int16Array;
	step: number;
};
const withHands = (
	body: Held,
	all0: { tris: Uint16Array; kind: Uint8Array },
	wear0: Uint8Array,
	face0: Int16Array,
	shade0: Uint8Array,
	hand: Held & { tris: Uint16Array; face: Int16Array; shade: Uint8Array },
	// (Which of the officials' and coaches' garments hide each face of the
	// body - see staffWear.ts - and which of a player's street clothes - see
	// streetWear.ts: for his faces as they are after this.)
	hides0: readonly (Uint8Array | Uint32Array | undefined)[] = [],
) => {
	const FORE_KINDS = [MESH_KIND_OF("foreR"), MESH_KIND_OF("foreL")];
	const N = body.counts.length;
	const hn = hand.counts.length;
	const added = hn * 2;
	// (His body's own points: those of his faces out of his uniform - and
	// out of the T-shirt some wear under it, whose own come after it.)
	let at = 0;
	for (let t = 0; t < wear0.length; t++) {
		if (wear0[t] !== WEAR.uniform && wear0[t] !== WEAR.tee) {
			for (let c = 0; c < 3; c++) {
				at = Math.max(at, all0.tris[t * 3 + c]! + 1);
			}
		}
	}
	const n = N + added;
	// Each point's pieces, in order: his body's to `at`, his hands', the rest.
	const counts = new Uint8Array(n);
	counts.set(body.counts.subarray(0, at), 0);
	counts.set(hand.counts, at);
	counts.set(hand.counts, at + hn);
	counts.set(body.counts.subarray(at), at + added);
	const start = new Uint32Array(n + 1);
	for (let i = 0; i < n; i++) {
		start[i + 1] = start[i]! + counts[i]!;
	}
	const bStart = new Uint32Array(N + 1);
	for (let i = 0; i < N; i++) {
		bStart[i + 1] = bStart[i]! + body.counts[i]!;
	}
	const J = start[n]!;
	const bone = new Uint8Array(J);
	const weight = new Float32Array(J);
	const local = new Float32Array(J * 3);
	const copy = (
		from: Held,
		fromStart: (i: number) => number,
		i0: number,
		count: number,
		to: number,
		boneOf: (b: number) => number,
		mz: number,
	) => {
		for (let i = 0; i < count; i++) {
			const j0 = fromStart(i0 + i);
			const k = from.counts[i0 + i]!;
			let sum = 0;
			for (let j = 0; j < k; j++) {
				sum += from.weight[j0 + j]!;
			}
			const o = start[to + i]!;
			for (let j = 0; j < k; j++) {
				bone[o + j] = boneOf(from.bone[j0 + j]!);
				// (Weights as bytes, each point's made whole again.)
				weight[o + j] = sum > 0 ? from.weight[j0 + j]! / sum : 1 / k;
				local[(o + j) * 3] = from.local[(j0 + j) * 3]! * from.step;
				local[(o + j) * 3 + 1] = from.local[(j0 + j) * 3 + 1]! * from.step;
				local[(o + j) * 3 + 2] = from.local[(j0 + j) * 3 + 2]! * from.step * mz;
			}
		}
	};
	const same = (b: number) => b;
	const hStart = new Uint32Array(hn + 1);
	for (let i = 0; i < hn; i++) {
		hStart[i + 1] = hStart[i]! + hand.counts[i]!;
	}
	copy(body, (i) => bStart[i]!, 0, at, 0, same, 1);
	for (const [side, s] of (["R", "L"] as const).entries()) {
		const fore = boneIndex(`fore${s}`);
		const palm = boneIndex(`hand${s}`);
		const fingers = HAND_META.bones.map((b) => boneIndex(`${b}${s}`));
		copy(
			hand,
			(i) => hStart[i]!,
			0,
			hn,
			at + side * hn,
			(b) => (b === 0 ? fore : b === 1 ? palm : fingers[b - 2]!),
			side ? -1 : 1,
		);
	}
	copy(body, (i) => bStart[i]!, at, N - at, at + added, same, 1);
	// His forearm's end: its faces past the cut (along his hand, as he
	// stands) gone, and the gap from what is left of it to each hand's open
	// end closed, a face at a time round him.
	const T0 = all0.kind.length;
	const ht = hand.tris.length / 3;
	const keep = new Uint8Array(T0).fill(1);
	const joins: number[][] = [];
	// (What hides the faces each side closes his forearm with: whatever hid
	// all of those it took the place of.)
	const allOf = (h: Uint8Array | Uint32Array) =>
		h instanceof Uint32Array ? 0xffffffff : 0xff;
	const joinHide = hides0.map(() => [0, 0]);
	for (const [side, s] of (["R", "L"] as const).entries()) {
		const R = REST[`hand${s}`]!;
		// (Each of his forearm's points where it is at rest, in his hand's
		// frame: along it, out of its palm, toward his thumb's side.)
		const at3 = new Map<number, [number, number, number]>();
		for (let t = 0; t < T0; t++) {
			if (all0.kind[t] !== FORE_KINDS[side]) {
				continue;
			}
			for (let c = 0; c < 3; c++) {
				const v = all0.tris[t * 3 + c]!;
				if (at3.has(v) || v >= at) {
					continue;
				}
				const q = [0, 0, 0];
				for (let j = bStart[v]!; j < bStart[v + 1]!; j++) {
					const B = REST_OF[body.bone[j]!]!;
					const l0 = body.local[j * 3]! * body.step;
					const l1 = body.local[j * 3 + 1]! * body.step;
					const l2 = body.local[j * 3 + 2]! * body.step;
					const w = body.weight[j]! / 255;
					const p = (k: "f" | "s" | "u") =>
						B.h[k] + B.a[k] * l0 + B.f[k] * l1 + B.s[k] * l2 - R.h[k];
					const pf = p("f");
					const ps = p("s");
					const pu = p("u");
					q[0]! += w * (pf * R.a.f + ps * R.a.s + pu * R.a.u);
					q[1]! += w * (pf * R.f.f + ps * R.f.s + pu * R.f.u);
					q[2]! += w * (pf * R.s.f + ps * R.s.s + pu * R.s.u);
				}
				at3.set(v, q as [number, number, number]);
			}
		}
		// Its faces with any corner past the cut, gone; of those left, the
		// edges no other face has (near his wrist: not where his forearm
		// meets his upper arm) - its open end, each edge as its face goes
		// round.
		const next = new Map<number, number>();
		const edges = new Set<number>();
		const left: number[] = [];
		const gone: number[] = [];
		for (let t = 0; t < T0; t++) {
			if (all0.kind[t] !== FORE_KINDS[side]) {
				continue;
			}
			const vs = [0, 1, 2].map((c) => all0.tris[t * 3 + c]!);
			if (vs.some((v) => at3.get(v)![0] > HAND_META.foreCut)) {
				gone.push(t);
				continue;
			}
			left.push(t);
			for (let c = 0; c < 3; c++) {
				edges.add(vs[c]! * N + vs[(c + 1) % 3]!);
			}
		}
		// (Which way out of him his faces go round - his forearm's next to
		// its open end, as made.)
		let way = 0;
		for (const t of left) {
			const vs = [0, 1, 2].map((c) => all0.tris[t * 3 + c]!);
			for (let c = 0; c < 3; c++) {
				const a = vs[c]!;
				const b = vs[(c + 1) % 3]!;
				if (
					!edges.has(b * N + a) &&
					at3.get(a)![0] > JOIN_NEAR &&
					at3.get(b)![0] > JOIN_NEAR
				) {
					next.set(a, b);
					way += outward(at3.get(vs[0]!)!, at3.get(vs[1]!)!, at3.get(vs[2]!)!);
				}
			}
		}
		// Round his forearm's open end, in turn, the way his hand's open end
		// goes round (see HAND_META.open).
		const v0 = next.keys().next().value;
		const ring: number[] = [];
		for (
			let v = v0;
			v !== undefined && ring.length <= next.size;
			v = next.get(v)
		) {
			ring.push(v);
			if (next.get(v) === v0) {
				break;
			}
		}
		if (v0 === undefined || ring.length !== next.size) {
			// (Never, with the body as baked - see meshBody.test.ts: his
			// forearm left whole, the hand over it.)
			continue;
		}
		for (const [i, h] of hides0.entries()) {
			let k = h && gone.length > 0 ? allOf(h) : 0;
			for (const t of gone) {
				k = (k & (h?.[t] ?? 0)) >>> 0;
			}
			joinHide[i]![side] = k;
		}
		for (const t of gone) {
			keep[t] = 0;
		}
		const turn = (q: readonly number[]) => Math.atan2(q[2]!, q[1]!);
		let spin = 0;
		for (let i = 0; i < ring.length; i++) {
			const d =
				turn(at3.get(ring[(i + 1) % ring.length]!)!) - turn(at3.get(ring[i]!)!);
			spin += d - 2 * Math.PI * Math.round(d / (2 * Math.PI));
		}
		if (spin < 0) {
			ring.reverse();
		}
		const mz = side ? -1 : 1;
		const handAt = (i: number): [number, number, number] => [
			hand.face[i * 4 + 1]! / 8000,
			hand.face[i * 4 + 2]! / 400000,
			(hand.face[i * 4 + 3]! / 400000) * mz,
		];
		const open = HAND_META.open.map((i) => ({
			v: at + side * hn + i,
			q: handAt(i),
		}));
		if (mz < 0) {
			open.reverse();
		}
		const arm = ring.map((v) => ({ v, q: at3.get(v)! }));
		// (Each from the one nearest the other's first, round.)
		const first = turn(arm[0]!.q);
		let o0 = 0;
		for (let i = 1; i < open.length; i++) {
			const d = (q: readonly number[]) =>
				Math.abs(Math.sin((turn(q) - first) / 2));
			if (d(open[i]!.q) < d(open[o0]!.q)) {
				o0 = i;
			}
		}
		const B = arm.length;
		const A = open.length;
		const angle = (q: readonly number[], from: number) => {
			const d = turn(q) - from;
			return d - 2 * Math.PI * Math.floor(d / (2 * Math.PI));
		};
		const from = Math.min(first, turn(open[o0]!.q)) - 1e-6;
		let i = 0;
		let j = 0;
		while (i < B || j < A) {
			const a0 = arm[i % B]!;
			const h0 = open[(o0 + j) % A]!;
			const nextArm =
				i < B
					? angle(arm[(i + 1) % B]!.q, from) + (i + 1 >= B ? 2 * Math.PI : 0)
					: Infinity;
			const nextOpen =
				j < A
					? angle(open[(o0 + j + 1) % A]!.q, from) +
						(j + 1 >= A ? 2 * Math.PI : 0)
					: Infinity;
			let f: { v: number; q: [number, number, number] }[];
			if (nextArm <= nextOpen) {
				f = [a0, arm[(i + 1) % B]!, h0];
				i += 1;
			} else {
				f = [a0, open[(o0 + j + 1) % A]!, h0];
				j += 1;
			}
			// (Round the way his forearm's own faces go.)
			if (outward(f[0]!.q, f[1]!.q, f[2]!.q) * way < 0) {
				f = [f[0]!, f[2]!, f[1]!];
			}
			joins.push([...f.map((p) => p.v), FORE_KINDS[side]!, side]);
		}
	}
	let kept = 0;
	for (let t = 0; t < T0; t++) {
		kept += keep[t]!;
	}
	const T = kept + ht * 2 + joins.length;
	const tris = new Uint16Array(T * 3);
	const kind = new Uint8Array(T);
	const wear = new Uint8Array(T);
	// (A face of the body baked after their clothes were made on it, hidden
	// in all of them - see outfitFaces; his hands in none.)
	const hides = hides0.map((h) =>
		h ? new (h.constructor as new (n: number) => typeof h)(T) : undefined,
	);
	let k = 0;
	for (let t = 0; t < T0; t++) {
		if (!keep[t]) {
			continue;
		}
		for (let c = 0; c < 3; c++) {
			const v = all0.tris[t * 3 + c]!;
			tris[k * 3 + c] = v < at ? v : v + added;
		}
		kind[k] = all0.kind[t]!;
		wear[k] = wear0[t]!;
		for (const [i, h] of hides.entries()) {
			if (h) {
				const h0 = hides0[i]!;
				h[k] = t < h0.length ? h0[t]! : allOf(h0);
			}
		}
		k += 1;
	}
	for (const side of [0, 1]) {
		const o = at + side * hn;
		const handKind = MESH_KIND_OF(side ? "handL" : "handR");
		for (let t = 0; t < ht; t++) {
			// (His left hand mirrored: each face round the other way.)
			const a = hand.tris[t * 3]!;
			const b = hand.tris[t * 3 + 1]!;
			const c = hand.tris[t * 3 + 2]!;
			tris[k * 3] = o + a;
			tris[k * 3 + 1] = o + (side ? c : b);
			tris[k * 3 + 2] = o + (side ? b : c);
			kind[k] = handKind;
			wear[k] = WEAR.always;
			k += 1;
		}
	}
	for (const [a, b, c, fk, side] of joins) {
		tris.set([a!, b!, c!], k * 3);
		kind[k] = fk!;
		wear[k] = WEAR.always;
		for (const [i, h] of hides.entries()) {
			if (h) {
				h[k] = joinHide[i]![side!]!;
			}
		}
		k += 1;
	}
	const face = new Int16Array(n * 4);
	face.set(face0.subarray(0, at * 4), 0);
	face.set(hand.face, at * 4);
	face.set(hand.face, (at + hn) * 4);
	face.set(face0.subarray(at * 4), (at + added) * 4);
	const shade = new Uint8Array(n * 2);
	shade.set(shade0.subarray(0, at * 2), 0);
	for (let i = 0; i < hn; i++) {
		for (const o of [at, at + hn]) {
			shade[(o + i) * 2] = hand.shade[i]!;
			shade[(o + i) * 2 + 1] = hand.shade[i]!;
		}
	}
	shade.set(shade0.subarray(at * 2), (at + added) * 2);
	return {
		counts,
		start,
		bone,
		weight,
		local,
		all: { tris, kind },
		wear,
		face,
		shade,
		hides,
		at,
		added,
	};
};
// HIS TOES, AND HIS ARMS TURNING. Baked, his shoe is one stiff piece, and
// all of his upper arm and all of his forearm are one each. A man's foot
// bends across the ball of it, his toes flat on the floor as his heel comes
// up; his palm is turned by his forearm, the one bone of it rolled over the
// other - none of it at his elbow, more and more of it down to his wrist, all
// of it there - and his upper arm turns in his shoulder, his skin going with
// it more and more from there down (see armTurns). So what his foot holds
// past its ball goes over to his toes, and what each of those of his arm
// holds to its turned end, as far as each point is along it: the same points,
// in the same places at rest.
// (Of the way from his ankle to his toe joint, from and to: as wide as his
// shoe is deep there, so its top creases and never folds into itself.)
const TOES_FROM = [BALL - 0.17, BALL + 0.17] as const;
// (And from his elbow to his wrist, and his shoulder to his elbow.)
const FORE_TURNS = [0.1, 1] as const;
const UPPER_TURNS = [0.1, 0.85] as const;
// (And what hangs at his hips and below them, a shirt's hem, is his pelvis's,
// not his back's bending over them: none of it from here up his trunk, all of
// it from there down - see trunk.ts SACRUM.)
const BACK_FROM = [0.17, 0] as const;
// (And what his shoulder holds between his neck and the top of his arm - his
// traps, his jersey's straps over them - is his collarbone's, not his arm's:
// of the way out along it from its inner end to his shoulder's joint, all of
// it to the first of these, none past the second; and that only up on top of
// him, from so far under it to so far over it, heights - his chest and his
// back beside his armpits go with his arm, as they were. No more of it than
// this, though: so much of the way his arm's as slopes his traps out to his
// shoulder as men's do.)
const COLLAR_SHARE = 0.75;
const COLLAR_ALONG = [0.45, 1.05] as const;
const COLLAR_OVER = [-0.028, 0.004] as const;
// (No more pieces to a point than the card has room for: see gpu/men.ts.)
const HELD_BY = 4;
// A REAL MAN'S ROUNDS. Across, the sculpted man is as tall, lean men measure.
// Front to back his trunk came out flat, his thighs a little thin, his arms,
// calves and ankles thick: on a man of 6'6" and 215 pounds a trunk 5 liters
// short of what it weighs. So each piece of him, and all he wears on it, is this
// much bigger round than it was made: along it (his trunk from his hips, 0, to
// the foot of his neck, 1; a limb from its joint to the next), front to back
// and side to side. At that height and weight he is then 10 inches through the
// chest, 8.7 through the waist and 9.8 through the hips, 14.5 round the upper
// arm, 25.3 round the thigh and 15.8 round the calf (the 4,082 men of the US
// Army's 2012 survey, ANSUR II, at a player's height and weight; players'
// waists are trimmer still) - and what he is made of weighs what he does (see
// mass.ts).
type Rounder = readonly (readonly [at: number, deep: number, wide: number])[];
const TRUNK_ROUNDER: Rounder = [
	[-0.3, 1.09, 0.965],
	[0, 1.11, 0.97],
	[0.1, 1.17, 0.985],
	[0.24, 1.33, 1.01],
	[0.42, 1.37, 1.01],
	[0.72, 1.26, 1],
	[0.88, 1.12, 1],
	[1, 1, 1],
];
const LIMB_ROUNDER: Record<string, Rounder> = {
	thigh: [
		[0, 1.085, 1.01],
		[0.35, 1.06, 1.05],
		[0.75, 1.05, 1.05],
		[1, 1, 1],
	],
	shin: [
		[0, 1, 1],
		[0.3, 0.975, 0.975],
		[0.75, 0.93, 0.93],
		[0.95, 0.96, 0.96],
		[1.05, 1, 1],
	],
	upper: [
		[0, 0.98, 0.98],
		[0.3, 0.945, 0.945],
		[0.8, 0.945, 0.945],
		[1, 0.97, 0.97],
	],
	fore: [
		[0, 0.97, 0.97],
		[0.8, 0.975, 0.975],
		[1, 1, 1],
	],
};
// (As far out as he is himself, heights: what he wears over that, a coat,
// stands as far off him as it did, no further.)
const HIS_OWN = 0.06;
// (What is printed on it painted where it was before: see Mesh.paint.)
const rounded = ({ n, start, bone, weight, local, paint }: Mesh) => {
	const by = MESH_BONES.map((name, k) => {
		if (TRUNK[k]) {
			return { table: TRUNK_ROUNDER, long: TORSO_REST, rest: REST_OF[k]! };
		}
		const limb = /^(thigh|shin|upper|fore)(?:Turn)?([LR])$/.exec(name);
		return limb
			? {
					table: LIMB_ROUNDER[limb[1]!]!,
					long: BONE_REST[limb[1]! + limb[2]!]!,
					rest: REST_OF[k]!,
				}
			: undefined;
	});
	for (let i = 0; i < n; i++) {
		for (let j = start[i]!; j < start[i + 1]!; j++) {
			const piece = by[bone[j]!];
			if (!piece) {
				continue;
			}
			const { table, long, rest } = piece;
			const t = local[j * 3]! / long;
			const last = table.length - 1;
			let k = 1;
			while (k < last && table[k]![0] < t) {
				k += 1;
			}
			const [t0, deep0, wide0] = table[k - 1]!;
			const [t1, deep1, wide1] = table[k]!;
			const x = Math.min(1, Math.max(0, (t - t0) / (t1 - t0)));
			const out = local[j * 3 + 1]!;
			const f =
				Math.min(HIS_OWN, Math.max(-HIS_OWN, out)) *
				(deep0 + (deep1 - deep0) * x - 1);
			const s = local[j * 3 + 2]! * (wide0 + (wide1 - wide0) * x - 1);
			local[j * 3 + 1]! += f;
			local[j * 3 + 2]! += s;
			const w = weight[j]!;
			paint[i * 3]! -= w * (rest.f.f * f + rest.s.f * s);
			paint[i * 3 + 1]! -= w * (rest.f.s * f + rest.s.s * s);
			paint[i * 3 + 2]! -= w * (rest.f.u * f + rest.s.u * s);
		}
	}
};
type HeldMesh = {
	counts: Uint8Array;
	start: Uint32Array;
	bone: Uint8Array;
	weight: Float32Array;
	local: Float32Array;
};
// (How far one piece is from another on him, in pieces: up his back to his
// chest, and from there up his neck or out along an arm - his collarbone the
// nearest of all to his chest, which carries it.)
const UP_HIM = [
	"pelvis",
	"spine1",
	"spine2",
	"spine3",
	"spine4",
	"chest",
	"neck1",
	"neck2",
	"head",
];
const OUT_HIM = ["collar", "shoulder", "upper", "fore", "hand"];
const COLLAR_OUT = 0.3;
const CHEST_UP = UP_HIM.indexOf("chest");
const PLACE_ON = MESH_BONES.map((b) => {
	const up = UP_HIM.indexOf(b);
	const out = OUT_HIM.indexOf(b.slice(0, -1));
	return {
		up: up < 0 ? CHEST_UP : up,
		out: out < 0 ? 0 : out + COLLAR_OUT,
		side: b.at(-1),
	};
});
const apartOn = (a: number, b: number) => {
	const p = PLACE_ON[a]!;
	const q = PLACE_ON[b]!;
	const arms =
		p.out > 0 && q.out > 0 && p.side !== q.side
			? p.out + q.out
			: Math.abs(p.out - q.out);
	return Math.abs(p.up - q.up) + arms;
};
const collared = (m: HeldMesh): HeldMesh => {
	const n = m.counts.length;
	const counts = m.counts.slice();
	const start = new Uint32Array(n + 1);
	const most = m.bone.length + n;
	const bone = new Uint8Array(most);
	const weight = new Float32Array(most);
	const local = new Float32Array(most * 3);
	let k = 0;
	const put = (b: number, w: number, x: number, y: number, z: number) => {
		bone[k] = b;
		weight[k] = w;
		local[k * 3] = x;
		local[k * 3 + 1] = y;
		local[k * 3 + 2] = z;
		k += 1;
	};
	for (let i = 0; i < n; i++) {
		const from = m.start[i]!;
		const to = m.start[i + 1]!;
		// (Which of them is his shoulder; how much of that is his collarbone's,
		// and where on it - out along it, forward, up.)
		let at = -1;
		let collar = -1;
		let share = 0;
		let on = m.local;
		for (let j = from; j < to; j++) {
			const c = COLLAR_OF[m.bone[j]!]!;
			if (c < 0) {
				continue;
			}
			const R = REST_OF[m.bone[j]!]!;
			const C = REST_OF[c]!;
			const l0 = m.local[j * 3]!;
			const l1 = m.local[j * 3 + 1]!;
			const l2 = m.local[j * 3 + 2]!;
			const d = v3(
				R.h.f + R.a.f * l0 + R.f.f * l1 + R.s.f * l2 - C.h.f,
				R.h.s + R.a.s * l0 + R.f.s * l1 + R.s.s * l2 - C.h.s,
				R.h.u + R.a.u * l0 + R.f.u * l1 + R.s.u * l2 - C.h.u,
			);
			const w =
				COLLAR_SHARE *
				(1 - smoothStep(COLLAR_ALONG, dot(d, C.a) / COLLAR_LONG)) *
				smoothStep(COLLAR_OVER, d.u);
			if (w >= 0.02) {
				at = j;
				collar = c;
				share = w;
				on = Float32Array.of(dot(d, C.a), dot(d, C.f), dot(d, C.s));
			}
		}
		// (Held by as many as it can be: the one it is least different without
		// lets go of it, to the one of the rest that is nearest it on him - so
		// that no point goes another way than the next one beside it does.)
		// (His collarbone itself, where that is the least of them.)
		let gone = -1;
		let heir = -1;
		let least = at < 0 ? 0 : m.weight[at]! * share;
		if (at >= 0 && to - from >= HELD_BY) {
			for (let j = from; j < to; j++) {
				if (j === at) {
					continue;
				}
				const mine = m.bone[j]!;
				let near = apartOn(mine, collar);
				let who = to;
				for (let q = from; q < to; q++) {
					const d = apartOn(mine, m.bone[q]!);
					if (q !== j && d < near) {
						near = d;
						who = q;
					}
				}
				if (m.weight[j]! * near < least) {
					least = m.weight[j]! * near;
					gone = j;
					heir = who;
				}
			}
			if (gone < 0) {
				at = -1;
				share = 0;
			}
		}
		const left = gone < 0 ? 0 : m.weight[gone]!;
		for (let j = from; j < to; j++) {
			if (j === gone) {
				continue;
			}
			const w = m.weight[j]!;
			put(
				m.bone[j]!,
				(j === at ? w * (1 - share) : w) + (j === heir ? left : 0),
				m.local[j * 3]!,
				m.local[j * 3 + 1]!,
				m.local[j * 3 + 2]!,
			);
		}
		if (at >= 0) {
			put(
				collar,
				m.weight[at]! * share + (heir === to ? left : 0),
				on[0]!,
				on[1]!,
				on[2]!,
			);
		}
		start[i + 1] = k;
		counts[i] = k - start[i]!;
	}
	return {
		counts,
		start,
		bone: bone.slice(0, k),
		weight: weight.slice(0, k),
		local: local.slice(0, k * 3),
	};
};
const jointed = (m: HeldMesh): HeldMesh => {
	const n = m.counts.length;
	const over = MESH_BONES.map((name, b) => {
		const to = PIECE_OF.findIndex(
			(piece, i) =>
				piece === b && i !== b && !MESH_BONES[i]!.startsWith("collar"),
		);
		if (name.startsWith("spine")) {
			return {
				to: MESH_BONES.indexOf("pelvis"),
				at: 0,
				span: BACK_FROM,
				long: TORSO_REST,
				smooth: true,
			};
		}
		if (to < 0) {
			return undefined;
		}
		const foot = name.startsWith("foot");
		const long = BONE_REST[name]!;
		return {
			to,
			// (How far along this one it starts: see REST.)
			at: foot ? BALL * long : 0,
			span: foot
				? TOES_FROM
				: name.startsWith("fore")
					? FORE_TURNS
					: UPPER_TURNS,
			long,
			smooth: foot,
		};
	});
	// (How much of each of a point's pieces goes over to its own next one.)
	const goes = new Float32Array(m.bone.length);
	const holds = (i: number, b: number) => {
		for (let j = m.start[i]!; j < m.start[i + 1]!; j++) {
			if (m.bone[j] === b) {
				return true;
			}
		}
		return false;
	};
	const counts = m.counts.slice();
	for (let i = 0; i < n; i++) {
		for (let j = m.start[i]!; j < m.start[i + 1]!; j++) {
			const o = over[m.bone[j]!];
			if (!o) {
				continue;
			}
			const x =
				(m.local[j * 3]! / o.long - o.span[0]) / (o.span[1] - o.span[0]);
			const c = Math.min(1, Math.max(0, x));
			let w = o.smooth ? c * c * (3 - 2 * c) : c;
			// (Hardly any of it, or all but all: one piece's.)
			w = w < 0.02 ? 0 : w > 0.98 ? 1 : w;
			// (Held by as many as it can be: one or the other.)
			const had = holds(i, o.to);
			if (w > 0 && w < 1 && !had && counts[i]! >= HELD_BY) {
				w = w < 0.5 ? 0 : 1;
			}
			goes[j] = w;
			if (had ? w === 1 : w > 0 && w < 1) {
				counts[i]! += had ? -1 : 1;
			}
		}
	}
	const start = new Uint32Array(n + 1);
	for (let i = 0; i < n; i++) {
		start[i + 1] = start[i]! + counts[i]!;
	}
	const bone = new Uint8Array(start[n]!);
	const weight = new Float32Array(start[n]!);
	const local = new Float32Array(start[n]! * 3);
	let k = 0;
	for (let i = 0; i < n; i++) {
		// (Over to one that holds it too: more of it that one's.)
		let more = 0;
		let onto = -1;
		for (let j = m.start[i]!; j < m.start[i + 1]!; j++) {
			const to = goes[j]! > 0 ? over[m.bone[j]!]!.to : -1;
			if (to >= 0 && holds(i, to)) {
				onto = to;
				more += m.weight[j]! * goes[j]!;
			}
		}
		for (let j = m.start[i]!; j < m.start[i + 1]!; j++) {
			const b = m.bone[j]!;
			const w = goes[j]!;
			const l0 = m.local[j * 3]!;
			const l1 = m.local[j * 3 + 1]!;
			const l2 = m.local[j * 3 + 2]!;
			if (w < 1) {
				bone[k] = b;
				weight[k] = m.weight[j]! * (1 - w) + (b === onto ? more : 0);
				local[k * 3] = l0;
				local[k * 3 + 1] = l1;
				local[k * 3 + 2] = l2;
				k += 1;
			}
			if (w > 0 && over[b]!.to !== onto) {
				// (Where it is at rest in that one's frame: the same, but from
				// where that one starts.)
				const o = over[b]!;
				bone[k] = o.to;
				weight[k] = m.weight[j]! * w;
				local[k * 3] = l0 - o.at;
				local[k * 3 + 1] = l1;
				local[k * 3 + 2] = l2;
				k += 1;
			}
		}
	}
	return { counts, start, bone, weight, local };
};
const meshOf = (): Mesh => {
	if (!mesh) {
		throw new Error("mesh not loaded");
	}
	return mesh;
};
// (The mesh as it is, for the card to be handed once - see meshGl.ts.)
export const meshData = (): Mesh | undefined => mesh;
// (His hands' after his body's: see withHands.)
export const MESH_KINDS: readonly string[] = [
	...BODY_META.kinds,
	"handR",
	"handL",
];
export type MeshKind = (typeof BODY_META.kinds)[number] | "handR" | "handL";
function MESH_KIND_OF(name: MeshKind): number {
	return MESH_KINDS.indexOf(name);
}
// The parts of his shoes (tools/court3d-body/shoe.py): each point of a shoe
// says which it is on, where a point of his head says where on his face it
// is (Mesh.face: the part, x 8) - and more of where it is on it (x 1000):
// on the sole how far above the outsole's top edge (below 0, the outsole),
// on a panel which one (SHOE_PANEL), on an eyelet 1 at its hole; and on the
// sole how far up it (0 its bottom, 1 its top: x 1000, the fourth).
export const SHOE_PARTS = [
	"upper",
	"sole",
	"lining",
	"tongue",
	"lace",
	"tab",
	"panel",
	"eyelet",
] as const;
export const SHOE_PART = Object.fromEntries(
	SHOE_PARTS.map((p, i) => [p, i]),
) as Record<(typeof SHOE_PARTS)[number], number>;
// The panels laid over a shoe's upper: round the toe (a leather shoe's
// mudguard, a canvas one's rubber toe cap), round the heel (its counter, or
// a canvas shoe's rubber heel patch), and down each side of the laces.
export const SHOE_PANEL = { toe: 1, heel: 2, stay: 3 } as const;
// Where a canvas shoe's stripe goes round its sole's rubber, of the way up it.
export const CANVAS_STRIPE = [0.6, 0.7] as const;
// How a shoe's panels and eyelets are painted (sculptGl.ts, sculpt.ts): a
// leather shoe's toe and heel panels a shade darker than its upper (the
// leather laid over it), down the laces a little - a canvas shoe's toe cap
// and heel patch its sole's rubber; its eyelets' rings so much of the way to
// dark (a canvas shoe's metal), their holes dark.
export const SHOE_TONE = { panel: 0.92, stay: 0.96 } as const;
export const EYELET = { dark: 40, ring: 0.55, metal: 176, hole: 16 } as const;
// The mesh's shoe from its heel to its toe, of the way from his ankle to his
// toe (shoe.py XH, XT over the toe joint's 0.108): what its paint and its
// picture are laid along.
export const SHOE_ALONG = [-0.435, 1.12] as const;

// ---- frames --------------------------------------------------------------------

export type F3 = { h: V3; a: V3; f: V3; s: V3 };
const v3 = (f: number, s: number, u: number): V3 => ({ f, s, u });
const sub = (a: V3, b: V3) => v3(a.f - b.f, a.s - b.s, a.u - b.u);
const dot = (a: V3, b: V3) => a.f * b.f + a.s * b.s + a.u * b.u;
const scale = (a: V3, k: number) => v3(a.f * k, a.s * k, a.u * k);
const len = (a: V3) => Math.sqrt(dot(a, a));
const unit = (a: V3, or: V3) => {
	const l = len(a);
	return l > 1e-9 ? scale(a, 1 / l) : or;
};
const crossV = (a: V3, b: V3) =>
	v3(a.s * b.u - a.u * b.s, a.u * b.f - a.f * b.u, a.f * b.s - a.s * b.f);
const ortho = (v: V3, a: V3) => sub(v, scale(a, dot(v, a)));
const addV = (a: V3, b: V3) => v3(a.f + b.f, a.s + b.s, a.u + b.u);
// How far apart two points are (len(sub(p, q)), without the throwaway).
const apart = (p: V3, q: V3) => {
	const f = p.f - q.f;
	const s = p.s - q.s;
	const u = p.u - q.u;
	return Math.sqrt(f * f + s * s + u * u);
};
const J = BODY_META.joints as Record<string, readonly number[]>;
const jt = (name: string) => v3(J[name]![0]!, J[name]![1]!, J[name]![2]!);
// A bone at rest: along it, his forward and his left square to that (as
// bake.py has them).
const restFrame = (from: string, to: string, foot = false): F3 => {
	const h = jt(from);
	const a = unit(sub(jt(to), h), v3(0, 0, 1));
	const f = unit(ortho(foot ? v3(0, 0, 1) : v3(1, 0, 0), a), v3(1, 0, 0));
	return { h, a, f, s: crossV(a, f) };
};
const REST: Record<string, F3> = {
	pelvis: restFrame("pelvis", "chest"),
	chest: restFrame("pelvis", "chest"),
	neck: restFrame("chest", "head"),
};
// (His hand: along it to his middle knuckle, his palm its "forward".)
const handFrame = (s: string): F3 => {
	const h = jt(`wrist${s}`);
	const a = unit(sub(jt(`handTip${s}`), h), v3(0, 0, -1));
	const f = unit(ortho(sub(jt(`palm${s}`), h), a), v3(1, 0, 0));
	return { h, a, f, s: crossV(a, f) };
};
// HIS COLLARBONE, from its inner end, by the top of his breastbone, out to
// his shoulder's joint. A man's traps lie between his neck and the end of it,
// and go up and down as it does: with his shoulder, whatever way his arm
// points. (Held half by his arm, as all his shoulder's skin was till
// 2026-12-23, they turned about the top of it: he was made with his arms held
// out, and as they came down to his sides the skin toward his neck tipped up
// like the far end of a see-saw - his traps 0.7 inch higher than twelve NBA
// men's are, next to no neck showing over them.)
const COLLAR_IN = 0.015;
const collarFrame = (s: string): F3 => {
	const to = jt(`shoulder${s}`);
	const h = v3(to.f, to.s < 0 ? -COLLAR_IN : COLLAR_IN, to.u);
	const a = unit(sub(to, h), v3(0, 1, 0));
	const f = unit(ortho(v3(1, 0, 0), a), v3(1, 0, 0));
	return { h, a, f, s: crossV(a, f) };
};
for (const s of ["R", "L"]) {
	REST[`hand${s}`] = handFrame(s);
	REST[`upper${s}`] = restFrame(`shoulder${s}`, `elbow${s}`);
	REST[`fore${s}`] = restFrame(`elbow${s}`, `wrist${s}`);
	REST[`thigh${s}`] = restFrame(`hip${s}`, `knee${s}`);
	REST[`shin${s}`] = restFrame(`knee${s}`, `ankle${s}`);
	REST[`foot${s}`] = restFrame(`ankle${s}`, `toe${s}`, true);
	// (His toes: from the ball of his foot on, the way his foot goes. And the
	// turned ends of his arm's: those, turned.)
	const foot = REST[`foot${s}`]!;
	const toe = jt(`toe${s}`);
	REST[`toes${s}`] = {
		...foot,
		h: addV(foot.h, scale(sub(toe, foot.h), BALL)),
	};
	REST[`upperTurn${s}`] = REST[`upper${s}`]!;
	REST[`foreTurn${s}`] = REST[`fore${s}`]!;
	REST[`collar${s}`] = collarFrame(s);
}
// HIS ANKLE. He was baked with a cartoon's, an inch over the inside of his
// shoe (BODY_META's `ankle`: the frames his shin and his foot are held in
// still). A man's ankle bends 4 inches up, where his leg goes into his foot -
// and where his skin does here, his shin handed over to his foot round
// ANKLE_UP of his height (weights.py). So his joint is there: on the line down
// his shin, his foot one piece under it as it was made - turned about it, and
// its own frame, lower down in it, carried round with it (see footUnderIt).
export const ANKLE_UP = 0.0549;
// (His foot, from there: along it to his toes' joint, as poses.ts has it.)
const ANKLE: Record<string, F3> = {};
// (Where the frame he was baked in is in that: along, up and across.)
const FOOT_FROM: Record<string, V3> = {};
for (const s of ["R", "L"]) {
	const knee = jt(`knee${s}`);
	const baked = jt(`ankle${s}`);
	const down = (knee.u - ANKLE_UP) / (knee.u - baked.u);
	const h = addV(knee, scale(sub(baked, knee), down));
	const toe = jt(`toe${s}`);
	const a = unit(sub(v3(toe.f, h.s, toe.u), h), v3(1, 0, 0));
	const f = unit(ortho(v3(0, 0, 1), a), v3(0, 0, 1));
	ANKLE[s] = { h, a, f, s: crossV(a, f) };
	const d = sub(baked, h);
	FOOT_FROM[s] = v3(dot(d, a), dot(d, f), dot(d, ANKLE[s]!.s));
}
// His foot's own frame, `k` feet for each foot of him at rest, on its ankle's
// posed so.
const footUnderIt = (out: F3, on: F3, s: "R" | "L", k: number): F3 => {
	const d = FOOT_FROM[s]!;
	setV(
		out.h,
		on.h.f + (on.a.f * d.f + on.f.f * d.s + on.s.f * d.u) * k,
		on.h.s + (on.a.s * d.f + on.f.s * d.s + on.s.s * d.u) * k,
		on.h.u + (on.a.u * d.f + on.f.u * d.s + on.s.u * d.u) * k,
	);
	const rest = REST[`foot${s}`]!;
	const was = ANKLE[s]!;
	const a = carryOn(rest.a, was, on);
	setV(out.a, a[0]!, a[1]!, a[2]!);
	const f = carryOn(rest.f, was, on);
	setV(out.f, f[0]!, f[1]!, f[2]!);
	const across = carryOn(rest.s, was, on);
	setV(out.s, across[0]!, across[1]!, across[2]!);
	return out;
};
// (How long a foot he was made with, a share of his height: his own is as much
// bigger or smaller all over as his body says. So is his hand: see handBy.)
const FOOT_MADE = 0.15;
const COLLAR_LONG = apart(jt("shoulderR"), REST.collarR!.h);
// (Up from the top of his back to it: it is under that.)
const COLLAR_DOWN = REST.collarR!.h.u - jt("chest").u;
const restLen = (from: string, to: string) => len(sub(jt(to), jt(from)));
export const TORSO_REST = restLen("pelvis", "chest");

// Where a parent's turn (rest frame -> posed frame) carries `v`: its f, s,
// u in CARRIED, to be read before the next.
const CARRIED = new Float64Array(3);
const carryOn = (v: V3, rest: F3, posed: F3): Float64Array => {
	const x = dot(v, rest.a);
	const y = dot(v, rest.f);
	const z = dot(v, rest.s);
	CARRIED[0] = posed.a.f * x + posed.f.f * y + posed.s.f * z;
	CARRIED[1] = posed.a.s * x + posed.f.s * y + posed.s.s * z;
	CARRIED[2] = posed.a.u * x + posed.f.u * y + posed.s.u * z;
	return CARRIED;
};
// A carried `v` swung by the rotation that takes unit a onto unit b, the
// short way: (xf, xs, xu) a x b, c a . b, s the length of a x b - into
// `out`.
const swungBy = (
	out: V3,
	v: Float64Array,
	xf: number,
	xs: number,
	xu: number,
	c: number,
	s: number,
): void => {
	const vf = v[0]!;
	const vs = v[1]!;
	const vu = v[2]!;
	if (s < 1e-9) {
		if (c > 0) {
			setV(out, vf, vs, vu);
		} else {
			setV(out, vf * -1, vs * -1, vu * -1);
		}
		return;
	}
	const k = 1 / s;
	const kf = xf * k;
	const ks = xs * k;
	const ku = xu * k;
	const kd = kf * vf + ks * vs + ku * vu;
	setV(
		out,
		vf * c + (ks * vu - ku * vs) * s + kf * kd * (1 - c),
		vs * c + (ku * vf - kf * vu) * s + ks * kd * (1 - c),
		vu * c + (kf * vs - ks * vf) * s + ku * kd * (1 - c),
	);
};

// ALL OF HIM POSED, IN PLACE. Each piece of him is worked out into frames
// made once and written over every time - his rig's (see sculpt.ts
// meshRig), each man's own on the page, so nothing of him is thrown away
// for the page to clear each frame (on a phone near its memory line every
// clearing stops the page: see gpu/men.ts readyMan). These write into
// `out` (never one of what they are worked out from) and give it back.
const setV = (o: V3, f: number, s: number, u: number): V3 => {
	o.f = f;
	o.s = s;
	o.u = u;
	return o;
};
const copyV = (o: V3, v: V3): V3 => setV(o, v.f, v.s, v.u);
// (Into `o` the unit of (f, s, u), if it has one: false, if too short.)
const unitInto = (o: V3, f: number, s: number, u: number): boolean => {
	const l = Math.sqrt(f * f + s * s + u * u);
	if (l > 1e-9) {
		const k = 1 / l;
		setV(o, f * k, s * k, u * k);
		return true;
	}
	return false;
};
const crossInto = (o: V3, a: V3, b: V3): V3 =>
	setV(o, a.s * b.u - a.u * b.s, a.u * b.f - a.f * b.u, a.f * b.s - a.s * b.f);
const newF3 = (): F3 => ({
	h: v3(0, 0, 0),
	a: v3(0, 0, 0),
	f: v3(0, 0, 0),
	s: v3(0, 0, 0),
});

// A bone posed off its parent: the parent's turn from rest carried onto it,
// then swung straight onto where the skeleton has it (no twist of its own).
const swungFrom = (
	out: F3,
	parentRest: F3,
	parentPosed: F3,
	rest: F3,
	h: V3,
	to: V3,
): F3 => {
	// The parent's turn: rest frame -> posed frame.
	const a0 = carryOn(rest.a, parentRest, parentPosed);
	const a0f = a0[0]!;
	const a0s = a0[1]!;
	const a0u = a0[2]!;
	const a = out.a;
	if (!unitInto(a, to.f - h.f, to.s - h.s, to.u - h.u)) {
		setV(a, a0f, a0s, a0u);
	}
	copyV(out.h, h);
	// Swung straight from where the parent's turn has it onto `a`.
	const c = a0f * a.f + a0s * a.s + a0u * a.u;
	const xf = a0s * a.u - a0u * a.s;
	const xs = a0u * a.f - a0f * a.u;
	const xu = a0f * a.s - a0s * a.f;
	const sn = Math.sqrt(xf * xf + xs * xs + xu * xu);
	swungBy(out.f, carryOn(rest.f, parentRest, parentPosed), xf, xs, xu, c, sn);
	swungBy(out.s, carryOn(rest.s, parentRest, parentPosed), xf, xs, xu, c, sn);
	return out;
};
// `from` with its way along (a) and its "forward" (f) turned by `by`
// radians from the one toward the other, into `out` - his toes, up off his
// foot.
const rolledInto = (out: F3, from: F3, by: number) => {
	const { a, f } = from;
	const c = Math.cos(by);
	const sn = Math.sin(by);
	const af = a.f * c + f.f * sn;
	const as = a.s * c + f.s * sn;
	const au = a.u * c + f.u * sn;
	setV(out.f, f.f * c - a.f * sn, f.s * c - a.s * sn, f.u * c - a.u * sn);
	setV(out.a, af, as, au);
	copyV(out.s, from.s);
};
// `from` turned `by` radians round the way it goes, into `out` (which may be
// it).
const turnedInto = (out: F3, from: F3, by: number) => {
	const c = Math.cos(by);
	const sn = Math.sin(by);
	const { f, s } = from;
	const ff = f.f * c + s.f * sn;
	const fs = f.s * c + s.s * sn;
	const fu = f.u * c + s.u * sn;
	setV(out.s, s.f * c - f.f * sn, s.s * c - f.s * sn, s.u * c - f.u * sn);
	setV(out.f, ff, fs, fu);
	copyV(out.a, from.a);
};
// HIS SOLE FLAT ON THE FLOOR. A foot swung straight off its shin goes over
// with it - stood on its outer edge, his legs straight down under him; on
// its inner, his feet wide. A man's ankle rolls side to side as well
// (inversion and eversion): his sole stays level, as far as it goes, his
// shin over it any way it is - as much as his foot is down (`sole`: see
// poses.ts Limb). (In by ROLLS_IN from square across his shin, out by
// ROLLS_OUT: about what is measured on people, 30 and 18 degrees. As he is
// made his feet are level under legs apart: ROLLED_IN already.)
const ROLLS_IN = (30 * Math.PI) / 180;
const ROLLS_OUT = (18 * Math.PI) / 180;
const ROLLED_IN = Math.atan2(
	J.kneeR![1]! - J.ankleR![1]!,
	J.kneeR![2]! - J.ankleR![2]!,
);
const levelled = (foot: F3, side: 1 | -1, by: number) => {
	if (by <= 0) {
		return;
	}
	// (Up, square to the way it points, against its own up.)
	const { a, f, s } = foot;
	const c = f.u;
	const sn = s.u;
	const n = Math.sqrt(c * c + sn * sn);
	if (n < 1e-6) {
		return;
	}
	// (`a` near straight up or down: nothing level about it.)
	const flat = Math.min(1, Math.max(0, (1 - Math.abs(a.u)) / 0.2));
	const roll = Math.atan2(sn, c);
	const most = side < 0 ? ROLLS_IN - ROLLED_IN : ROLLS_OUT + ROLLED_IN;
	const least = side < 0 ? -(ROLLS_OUT + ROLLED_IN) : ROLLED_IN - ROLLS_IN;
	turnedInto(foot, foot, Math.min(most, Math.max(least, roll)) * by * flat);
};
// HOW HIS ARM TURNS. An elbow is a hinge: it folds one way only, up toward
// the inside of his arm - so which way his forearm goes says how far his
// upper arm is turned in his shoulder; and how his palm faces past that, how
// far his forearm is (thumb up, its middle). Swung there straight from how
// his arm hangs, nothing turning, his elbow bent sideways and all the turn
// of his palm was wrung out of his wrist, up to half way round.
//
// (Nothing said by his elbow, his arm straight, his upper arm is turned as a
// man's is raised: half way between straight up from how it hangs, not
// turning, and by way of ARM_VIA - out in front of him, a little to its own
// side, the way his shoulder blade faces. One raised straight out to his
// side and up is turned half round from one raised in front of him, there
// overhead: a man's is between. Past ROUND_FAR it goes over to all of it,
// one way half way round being the other: never spun round as his arm goes
// over the top.)
const ARM_VIA = v3(Math.cos(Math.PI / 6), -Math.sin(Math.PI / 6), 0);
const VIA_SHARE = 0.5;
const ROUND_FAR = [(110 * Math.PI) / 180, Math.PI] as const;
const partRound = (by: number, share: number) =>
	by * (share + (1 - share) * smoothStep(ROUND_FAR, Math.abs(by)));
const UPPER_VIA: Record<string, F3> = {};
for (const s of ["R", "L"]) {
	const via = newF3();
	const rest = REST[`upper${s}`]!;
	swungFrom(via, REST.chest!, REST.chest!, rest, v3(0, 0, 0), {
		...ARM_VIA,
		s: s === "R" ? ARM_VIA.s : -ARM_VIA.s,
	});
	UPPER_VIA[s] = via;
}
// (His elbow near straight, a hinge says nothing: his palm's turn from his
// shoulder down is then half his shoulder's and half his forearm's - gone
// over to as his elbow's bend (its sine) goes from the first of these to the
// second.)
const HINGE = [Math.sin(Math.PI / 15), Math.sin(Math.PI / 3)] as const;
const PALM_SHARE = 0.5;
// (Past what a man's palm turns - half way round, one way is the other:
// nothing said, his shoulder left as it is.)
const PALM_FAR = [(120 * Math.PI) / 180, Math.PI] as const;
// (The skin over his shoulder is held by his shoulder blade: turned with his
// arm only this much there, from straight up from how it hangs - the rest of
// it down his arm to his elbow.)
const SHOULDER_SHARE = 0.2;
// HOW FAR HIS FOREARM IS TURNED: his palm's turn from the way his forearm
// alone would carry it, round his forearm (radians, round from his "forward"
// toward his left) - what is left of the way his hand goes is his wrist's
// bend. (Of the turn from the one to the other, the part round it.)
const turnOf = (fore: F3, foreRest: F3, hand: F3, handRest: F3): number => {
	let along = 0;
	let same = 1;
	for (let i = 0; i < 3; i++) {
		const p = i === 0 ? hand.a : i === 1 ? hand.f : hand.s;
		const q = i === 0 ? handRest.a : i === 1 ? handRest.f : handRest.s;
		const o = carryOn(q, foreRest, fore);
		same += o[0]! * p.f + o[1]! * p.s + o[2]! * p.u;
		along +=
			fore.a.f * (o[1]! * p.u - o[2]! * p.s) +
			fore.a.s * (o[2]! * p.f - o[0]! * p.u) +
			fore.a.u * (o[0]! * p.s - o[1]! * p.f);
	}
	return 2 * Math.atan2(along, Math.max(0, same));
};

// ---- posed ---------------------------------------------------------------------

// Half way between two frames at the same head: each way of it averaged,
// squared up again.
const between = (out: F3, a: F3, b: F3, w: number): F3 => {
	const ax = out.a;
	if (
		!unitInto(
			ax,
			a.a.f + (b.a.f - a.a.f) * w,
			a.a.s + (b.a.s - a.a.s) * w,
			a.a.u + (b.a.u - a.a.u) * w,
		)
	) {
		copyV(ax, a.a);
	}
	const mf = a.f.f + (b.f.f - a.f.f) * w;
	const ms = a.f.s + (b.f.s - a.f.s) * w;
	const mu = a.f.u + (b.f.u - a.f.u) * w;
	const d = mf * ax.f + ms * ax.s + mu * ax.u;
	const f = out.f;
	if (!unitInto(f, mf - ax.f * d, ms - ax.s * d, mu - ax.u * d)) {
		copyV(f, a.f);
	}
	setV(
		out.h,
		a.h.f + (b.h.f - a.h.f) * w,
		a.h.s + (b.h.s - a.h.s) * w,
		a.h.u + (b.h.u - a.h.u) * w,
	);
	crossInto(out.s, ax, f);
	return out;
};

// EACH PIECE OF HIM, POSED (the pieces Blender weights his skeleton
// to): its frame, and how far it is stretched along it and round it - for
// his skeleton and his build. His spine bends and turns from his hips to his
// shoulders as a man's does (see trunk.ts), his neck up to his head (see
// neck.ts); his shoulders go half with his chest and half with his arms.
export type Posed = { fr: F3; ax: number; rad: number };
// HIS SHOULDER BLADE: a real shoulder's moves with his arm only as far as
// his arm is from hanging - below shoulder height the arm swings on its
// socket and the blade stays on his ribs; past that, up overhead, the blade
// turns up with it (scapulohumeral rhythm). So the skin over his shoulder,
// and over his upper back with it, is held half by his chest and half by
// his arm as it hangs (a little out from his side), not as it swings - his
// back no longer folded in as a dribbling hand comes forward and back -
// turning to half by his arm as it is from so far out of hanging to so far
// (radians).
const BLADE_STILL = (30 * Math.PI) / 180;
const BLADE_TURNED = (150 * Math.PI) / 180;
// (Hanging: so far out from his side.)
const HUNG_OUT = (10 * Math.PI) / 180;
const HUNG_COS = Math.cos(HUNG_OUT);
const HUNG_SIN = Math.sin(HUNG_OUT);
// (`k`: the frames it is worked out in on the way.)
const shoulderOf = (
	out: F3,
	k: BonesKept,
	c: F3,
	f1: F3,
	chest: F3,
	left: boolean,
): F3 => {
	const sd = left ? 1 : -1;
	const cos = HUNG_COS;
	const sin = HUNG_SIN * sd;
	const n = setV(
		k.n,
		-chest.a.f * cos + chest.s.f * sin,
		-chest.a.s * cos + chest.s.s * sin,
		-chest.a.u * cos + chest.s.u * sin,
	);
	const hung = swungFrom(
		k.hung,
		c,
		c,
		c,
		c.h,
		setV(k.to, c.h.f + n.f, c.h.s + n.s, c.h.u + n.u),
	);
	const out1 = Math.acos(Math.max(-1, Math.min(1, dot(f1.a, n))));
	const t = Math.min(
		1,
		Math.max(0, (out1 - BLADE_STILL) / (BLADE_TURNED - BLADE_STILL)),
	);
	return between(
		out,
		between(k.half1, c, hung, 0.5),
		between(k.half2, c, f1, 0.5),
		t * t * (3 - 2 * t),
	);
};
// THE PIECES OF A MAN, POSED, KEPT (see poseBones): each body piece's own
// frame and stretch, all of them in the mesh's order (his fingers' too, as
// last posed - see handRig.ts poseFingers), and the frames worked out on
// the way. Made once for a man and written over each time he is posed.
export type BonesKept = {
	posed: Posed[];
	bone: Record<string, Posed>;
	limbs: Record<"legR" | "legL" | "armR" | "armL", LimbBones>;
	// (His neck and his skull, as posed; how thick his neck is, 1 as made.)
	neck: Neck;
	girth: number;
	// (How thick each of the rest of him is.)
	rounds: Rounds;
	// (His back, and his arms on his shoulder blades: see trunk.ts.)
	trunk: Trunk;
	arms: [Limb, Limb];
	// (On the way: each shoulder's, the hung arm and the two halves of his
	// shoulder blade.)
	carry: F3;
	hung: F3;
	swung: F3;
	// (His ankle as it bends: see ANKLE.)
	ankle: F3;
	half1: F3;
	half2: F3;
	n: V3;
	to: V3;
};
// (A limb's pieces, his own - as posed, and at rest - and how long each is at
// rest: found by name once, when he is made. `p3`: a leg's foot, its toes `p4`;
// an arm has its hand, and the pieces that turn with it.)
type LimbBones = {
	s: "R" | "L";
	p1: Posed;
	p2: Posed;
	p3?: Posed;
	p4?: Posed;
	r1: F3;
	r2: F3;
	// (Its foot's, or its hand's.)
	r3: F3;
	long1: number;
	long2: number;
	long3: number;
	hand?: Posed;
	upperTurn?: Posed;
	foreTurn?: Posed;
	shoulder?: Posed;
	collar?: Posed;
	collarRest?: F3;
};
const legBones = (bone: Record<string, Posed>, s: "R" | "L"): LimbBones => ({
	s,
	p1: bone[`thigh${s}`]!,
	p2: bone[`shin${s}`]!,
	p3: bone[`foot${s}`]!,
	p4: bone[`toes${s}`]!,
	r1: REST[`thigh${s}`]!,
	r2: REST[`shin${s}`]!,
	r3: ANKLE[s]!,
	long1: BONE_REST[`thigh${s}`]!,
	// (Down to his ankle: see ANKLE.)
	long2: len(sub(ANKLE[s]!.h, jt(`knee${s}`))),
	long3: BONE_REST[`foot${s}`]!,
	hand: undefined,
	upperTurn: undefined,
	foreTurn: undefined,
	shoulder: undefined,
	collar: undefined,
	collarRest: undefined,
});
const armBones = (bone: Record<string, Posed>, s: "R" | "L"): LimbBones => ({
	s,
	p1: bone[`upper${s}`]!,
	p2: bone[`fore${s}`]!,
	p3: undefined,
	p4: undefined,
	r1: REST[`upper${s}`]!,
	r2: REST[`fore${s}`]!,
	r3: REST[`hand${s}`]!,
	long1: BONE_REST[`upper${s}`]!,
	long2: BONE_REST[`fore${s}`]!,
	long3: 0,
	hand: bone[`hand${s}`]!,
	upperTurn: bone[`upperTurn${s}`]!,
	foreTurn: bone[`foreTurn${s}`]!,
	shoulder: bone[`shoulder${s}`]!,
	collar: bone[`collar${s}`]!,
	collarRest: REST[`collar${s}`]!,
});
// (His body's pieces: the frame of each.)
const BODY_BONES: readonly string[] = [...BODY_META.bones, ...JOINTED];
export const bonesKept = (): BonesKept => {
	const bone: Record<string, Posed> = {};
	for (const name of BODY_BONES) {
		bone[name] = { fr: newF3(), ax: 1, rad: 1 };
	}
	return {
		posed: MESH_BONES.map((name) => bone[name] ?? bone.chest!),
		bone,
		limbs: {
			legR: legBones(bone, "R"),
			legL: legBones(bone, "L"),
			armR: armBones(bone, "R"),
			armL: armBones(bone, "L"),
		},
		neck: newNeck(),
		girth: 1,
		rounds: newRounds(),
		trunk: newTrunk(),
		arms: [newArm(), newArm()],
		carry: newF3(),
		hung: newF3(),
		swung: newF3(),
		ankle: newF3(),
		half1: newF3(),
		half2: newF3(),
		n: v3(0, 0, 0),
		to: v3(0, 0, 0),
	};
};
// HIS MUSCLES AS THEY PULL. One that shortens gets as much thicker: his upper
// arm folded is 5 to 10% bigger round than hanging straight, his calf's
// muscles 5 to 7 mm thicker as they have his heel up (Maganaris et al. 1998).
// How thick each is, of how he was made: loose, his elbow straight, his foot
// square to his shin; and all of it pulled in, his elbow folded, his toes
// pointed.
const SWELLS = { arm: [0.97, 1.05], calf: [0.99, 1.03] } as const;
const ALL_OF_IT = [0, 1] as const;
const swell = ([loose, pulled]: readonly [number, number], x: number) =>
	loose + (pulled - loose) * smoothStep(ALL_OF_IT, x);
// HIS NECK, UNDER HIS HEAD AND WITH IT: the pieces that hold the skin of it,
// from his shoulders up to the round of his skull, as his neck's own bones
// have them (see neck.ts) - the rest of him as he was (see gpu/men.ts
// headTurned).
export const turnNeck = (
	kept: BonesKept,
	sk: Skeleton,
	H: number,
	headR: number,
	look: number,
	bow: number,
	tilt = 0,
	jaw = 1,
): Neck => {
	const { neck, bone, girth } = kept;
	neckOf(sk, H, headR, look, bow, neck, kept.trunk);
	neckPieces(
		neck,
		H,
		headR,
		girth,
		look,
		tilt,
		bone.neck1!,
		bone.neck2!,
		bone.head!,
		jaw,
	);
	return neck;
};
export const poseBones = (
	sk: Skeleton,
	body: Body,
	typical: Body,
	// Which way each hand points and its palm faces (his right, his left -
	// see sculpt.ts), if his hands are posed - and how he holds each (see
	// handRig.ts: relaxed, if not said).
	hands?: { hd: [V3, V3]; pn: [V3, V3]; fingers?: [FingersOn, FingersOn] },
	// Kept for him, to pose him into (made new, if not: see bonesKept).
	kept: BonesKept = bonesKept(),
	// How much of his neck goes on in under his jaw (see figure.ts underJaw).
	jaw = 1,
	// His head on it (see neck.ts neckOf): turned so far (degrees), bowed or
	// tipped back, his face up so much more with his eyes (radians).
	look = 0,
	bow = 0,
	tilt = 0,
): Posed[] => {
	const { bone: fr } = kept;
	const H = body.H;
	const girth = body.shoulderW / (typical.shoulderW * (body.H / typical.H));
	const limbG = (r: number, rT: number) => r / (rT * (body.H / typical.H));
	const footG = body.foot / (FOOT_MADE * H);
	const hand = handBy(body);
	const handG = hand / H;
	// His back bent, turned and over to a side as a man's is, from his pelvis
	// up (see trunk.ts).
	const long = TORSO_REST * H;
	const trunk = trunkOf(sk, long, kept.trunk);
	const torsoAx = trunk.long;
	const spined = (out: F3, p: Piece, at: number): F3 => {
		copyV(out.a, p.a);
		copyV(out.f, p.f);
		copyV(out.s, p.s);
		// (Each made off his hips: see REST_OF.)
		const down = -at * long * torsoAx;
		setV(
			out.h,
			p.h.f + p.a.f * down,
			p.h.s + p.a.s * down,
			p.h.u + p.a.u * down,
		);
		return out;
	};
	const pelvis = spined(fr.pelvis!.fr, trunk.pelvis, 0);
	const chest = spined(fr.chest!.fr, trunk.chest, 1);
	const torso = (name: string, rad: number) => {
		const p = fr[name]!;
		p.ax = torsoAx;
		p.rad = rad;
	};
	// (Not one width all the way up: his hips as wide as his are, his waist
	// as thick as his middle is for his chest, his chest what the muscle on
	// him makes it - see mass.ts.)
	const build = (body.muscle ?? 0.5) - 0.5;
	const {
		hip: hipG,
		waist: waistG,
		chest: chestG,
		thigh: thighG,
		calf: calfG,
		upper: upperG,
		fore: foreG,
	} = roundsInto(
		kept.rounds,
		girth,
		limbG(body.hipW, typical.hipW),
		limbG(body.thighR, typical.thighR),
		limbG(body.calfR, typical.calfR),
		limbG(body.upperR, typical.upperR),
		limbG(body.foreR, typical.foreR),
		body.belly ?? 1,
		build,
	);
	// (Carried round with his chest, not swung onto anything of its own.)
	const carried = (out: F3, rest: F3, h: V3): F3 => {
		const c = (o: V3, v: V3) => {
			const at = carryOn(v, REST.chest!, chest);
			setV(o, at[0]!, at[1]!, at[2]!);
		};
		copyV(out.h, h);
		c(out.a, rest.a);
		c(out.f, rest.f);
		c(out.s, rest.s);
		return out;
	};
	torso("pelvis", hipG);
	for (let i = 0; i < SPINE.length; i++) {
		const { piece, at } = SPINE[i]!;
		spined(fr[piece]!.fr, trunk.spine[i]!, at);
	}
	torso("spine1", (hipG + waistG) / 2);
	torso("spine2", waistG);
	torso("spine3", (waistG + chestG) / 2);
	torso("spine4", chestG);
	torso("chest", chestG);
	kept.girth = girth;
	turnNeck(kept, sk, H, body.headR, look, bow, tilt, jaw);
	const limb = (
		l: Limb,
		its: LimbBones,
		parent: F3,
		parentRest: F3,
		rad1: number,
		rad2: number,
	) => {
		const { s, p1, p2, r1, r2, r3, p3 } = its;
		const f1 = swungFrom(p1.fr, parentRest, parent, r1, l.root, l.mid);
		// (His arm turned as a man's is raised: see ARM_VIA.)
		let on = f1;
		if (!p3) {
			on = swungFrom(
				kept.swung,
				parentRest,
				parent,
				UPPER_VIA[s]!,
				l.root,
				l.mid,
			);
			turnedInto(
				on,
				f1,
				partRound(Math.atan2(dot(on.f, f1.s), dot(on.f, f1.f)), VIA_SHARE),
			);
		}
		const f2 = swungFrom(p2.fr, r1, on, r2, l.mid, l.end);
		p1.ax = apart(l.mid, l.root) / (its.long1 * H);
		p2.ax = apart(l.end, l.mid) / (its.long2 * H);
		const upperRad =
			rad1 * (p3 ? 1 : swell(SWELLS.arm, (1 - dot(f1.a, f2.a)) / 1.4));
		p1.rad = upperRad;
		p2.rad = rad2;
		if (p3) {
			// (His foot as long as his is: only pointed the way the
			// skeleton's is - its sole level, side to side, on the floor.)
			const ankle = swungFrom(kept.ankle, r2, f2, r3, l.end, l.tip ?? l.end);
			p3.ax = footG;
			p3.rad = footG;
			p2.rad *= swell(SWELLS.calf, dot(f2.a, ankle.a) / 0.8);
			const toesUp = l.toes ?? 0;
			if (toesUp) {
				// (The skeleton's to the end of his toes: his foot goes under it.)
				rolledInto(ankle, ankle, -footUnder(toesUp));
			}
			levelled(ankle, s === "L" ? 1 : -1, l.sole ?? 0);
			const foot = footUnderIt(p3.fr, ankle, s, footG * H);
			// (And his toes, up off the way his foot goes as they lie.)
			const p4 = its.p4!;
			const toes = p4.fr;
			const far = BALL * its.long3 * footG * H;
			setV(
				toes.h,
				foot.h.f + foot.a.f * far,
				foot.h.s + foot.a.s * far,
				foot.h.u + foot.a.u * far,
			);
			rolledInto(toes, foot, toesUp);
			p4.ax = footG;
			p4.rad = footG;
		} else {
			// His hand, the way the court's hand would be: pointed and turned
			// as it is.
			const i = s === "R" ? 0 : 1;
			const ph = its.hand!;
			const hf = ph.fr;
			const handRest = r3;
			if (hands) {
				// (As unit(hd, f2.a) and unit(ortho(pn, a), f2.f) have them.)
				const hd = hands.hd[i];
				const a = hf.a;
				if (!unitInto(a, hd.f, hd.s, hd.u)) {
					copyV(a, f2.a);
				}
				const pn = hands.pn[i];
				const d = dot(pn, a);
				if (!unitInto(hf.f, pn.f - a.f * d, pn.s - a.s * d, pn.u - a.u * d)) {
					copyV(hf.f, f2.f);
				}
				copyV(hf.h, l.end);
				crossInto(hf.s, a, hf.f);
			}
			ph.ax = handG;
			ph.rad = handG;
			// His upper arm turned in his shoulder as his elbow folds, his
			// forearm on it, and that turned with his palm (see ARM_VIA).
			const x = dot(f2.a, on.f);
			const y = dot(f2.a, on.s);
			const hinge =
				dot(f2.a, on.a) < 0 ? 1 : smoothStep(HINGE, Math.sqrt(x * x + y * y));
			let turn = hinge > 0 ? Math.atan2(y, x) : 0;
			if (hinge < 1) {
				const palm = hands ? turnOf(f2, r2, hf, handRest) : 0;
				const free =
					PALM_SHARE * palm * (1 - smoothStep(PALM_FAR, Math.abs(palm)));
				const more = turn - free;
				turn =
					free +
					hinge * (more - 2 * Math.PI * Math.round(more / (2 * Math.PI)));
			}
			const pu = its.upperTurn!;
			copyV(pu.fr.h, f1.h);
			turnedInto(pu.fr, on, turn);
			pu.ax = p1.ax;
			pu.rad = upperRad;
			swungFrom(f2, r1, pu.fr, r2, l.mid, l.end);
			if (!hands) {
				const tip = l.tip ?? kept.to;
				if (!l.tip) {
					setV(tip, l.end.f + f2.a.f, l.end.s + f2.a.s, l.end.u + f2.a.u);
				}
				swungFrom(hf, r2, f2, handRest, l.end, tip);
			}
			const pt = its.foreTurn!;
			copyV(pt.fr.h, f2.h);
			turnedInto(pt.fr, f2, hands ? turnOf(f2, r2, hf, handRest) : 0);
			pt.ax = p2.ax;
			pt.rad = rad2;
			// His shoulder: half with his chest, half with his arm - as it
			// hangs, till it is raised (see shoulderOf).
			const sh = its.shoulder!;
			shoulderOf(
				sh.fr,
				kept,
				carried(kept.carry, r1, l.root),
				// (By where his arm points, however it is turned in it.)
				f1,
				chest,
				s === "L",
			);
			turnedInto(
				f1,
				f1,
				partRound(
					Math.atan2(dot(pu.fr.f, f1.s), dot(pu.fr.f, f1.f)),
					SHOULDER_SHARE,
				),
			);
			sh.ax = (1 + p1.ax) / 2;
			sh.rad = (chestG + upperRad) / 2;
			// His collarbone: off his breastbone, to where his shoulder is.
			const co = its.collar!;
			const cr = its.collarRest!;
			const C = sk.chest;
			const down = COLLAR_DOWN * H;
			const off = cr.h.s * H * chestG;
			setV(
				kept.to,
				C.f + chest.a.f * down + chest.s.f * off,
				C.s + chest.a.s * down + chest.s.s * off,
				C.u + chest.a.u * down + chest.s.u * off,
			);
			swungFrom(co.fr, REST.chest!, chest, cr, kept.to, l.root);
			co.ax = apart(l.root, co.fr.h) / (COLLAR_LONG * H);
			co.rad = chestG;
		}
	};
	const { legR, legL, armR, armL } = kept.limbs;
	limb(sk.legR, legR, pelvis, REST.pelvis!, thighG, calfG);
	limb(sk.legL, legL, pelvis, REST.pelvis!, thighG, calfG);
	const { upper, fore } = body;
	const [R, L] = kept.arms;
	limb(
		armOnBlade(sk.armR, trunk, sk.chest, -1, H, upper, fore, R, sk.risen?.[0]),
		armR,
		chest,
		REST.chest!,
		upperG,
		foreG,
	);
	limb(
		armOnBlade(sk.armL, trunk, sk.chest, 1, H, upper, fore, L, sk.risen?.[1]),
		armL,
		chest,
		REST.chest!,
		upperG,
		foreG,
	);
	const posed = kept.posed;
	// His fingers and thumb, on his hands.
	for (const side of [0, 1] as const) {
		const palm = fr[side ? "handL" : "handR"]!.fr;
		poseFingers(
			palm,
			side === 1,
			hand,
			hands?.fingers?.[side],
			posed,
			FINGERS_AT[side],
		);
	}
	return posed;
};
const JOINT_OF: Record<string, [string, string]> = {
	upper: ["shoulder", "elbow"],
	fore: ["elbow", "wrist"],
	thigh: ["hip", "knee"],
	shin: ["knee", "ankle"],
	foot: ["ankle", "toe"],
};
// (Each bone's length at rest, by name and side.)
const BONE_REST: Record<string, number> = {};
for (const [n, [from, to]] of Object.entries(JOINT_OF)) {
	for (const s of ["R", "L"]) {
		BONE_REST[n + s] = restLen(from + s, to + s);
	}
}

// A joint of him at rest (feet, for a man `H` tall).
export const restJoint = (name: string, H: number): V3 => scale(jt(name), H);
// Which piece is which (BODY_META's order).
export const boneIndex = (name: string): number => MESH_BONES.indexOf(name);
// (The pieces of his trunk: pelvis to chest.)
const TRUNK = MESH_BONES.map(
	(n) => n === "pelvis" || n.startsWith("spine") || n === "chest",
);
// Each piece of him at rest (as bake.py has it): his spine the torso's
// frame, his neck the neck's, his shoulders their arms'.
// (His fingers' as his hands' carry them: see handRig.ts.)
const FINGERS_REST = [
	fingersAtRest(REST.handR!, false),
	fingersAtRest(REST.handL!, true),
];
const REST_OF: F3[] = MESH_BONES.map((n, i) =>
	i >= MESH_BONES.length - JOINTED.length
		? REST[n]!
		: i >= FINGERS_AT[1]
			? FINGERS_REST[1]![i - FINGERS_AT[1]]!
			: i >= FINGERS_AT[0]
				? FINGERS_REST[0]![i - FINGERS_AT[0]]!
				: n === "pelvis" || n.startsWith("spine") || n === "chest"
					? REST.pelvis!
					: n.startsWith("neck") || n === "head"
						? REST.neck!
						: n.startsWith("shoulder")
							? REST[`upper${n.slice(-1)}`]!
							: REST[n]!,
);
// HIS RIBS STAY PUT UNDER A RAISED ARM. Blender's weights give the side of
// his chest under his arm, and the top of it front and back, partly to his
// shoulder and upper arm - and his shoulder turns about the top of his arm
// (see poseBones). An arm thrown up over his head swung all of that out
// from his side with it: his ribs spread into a wing up to his elbow, his
// jersey stretched across it, as no man's are. A man's ribcage stays where
// it is whatever his arm does - his armpit opens, his lats drawn up into
// his arm. So each point of him painted as his trunk (see armOf), from the
// tops of his shoulders down, stays where his trunk alone carries it (see
// skinned), more the higher his arm is raised past how it hangs as made:
// his jersey and its armholes as they are on him standing. His arm's own
// skin goes with his arm, as before, and what stretches is his armpit.
// (How far below his shoulder joint a point is all his trunk's - up over
// his shoulder it is less and less, none of it at the first, for a man 1
// foot tall; how much of it goes with his arm before it is all his arm's -
// his jersey's edge at the first; and how far past the way his arm hangs
// as made it is raised before his ribs are all his own: radians.)
const PIT_BELOW = [-0.07, -0.01] as const;
const PIT_ARM = [0.5, 0.85] as const;
const PIT_RAISE = (80 * Math.PI) / 180;
// (And over how much of him round each point that is smoothed - for a man
// 1 foot tall: where his ribs stay put and his arm's skin goes with his
// arm in steps from one point to the next, his skin between them was
// pulled into a crease - behind his shoulder as he lifts the ball to
// shoot, a dent - with his deltoid swollen over it.)
const PIT_SPREAD = 0.03;
// (Smoothed out to this many times that each way.)
const PIT_REACH = 3;
// (Only from his shoulders down to his armpits: his ribs below them as
// they are - not the inside of his arm hung by them as made, a step away,
// pulling them out from his side. How far below his shoulder joint a
// point is smoothed all the way, and not at all.)
const PIT_SMOOTHED = [0.03, 0.07] as const;
const smoothStep = (r: readonly [number, number], x: number) => {
	const t = Math.min(1, Math.max(0, (x - r[0]) / (r[1] - r[0])));
	return t * t * (3 - 2 * t);
};
const ARM_HELD = MESH_BONES.map((b) => /^(shoulder|collar|upper)/.test(b));
const underArm = (
	start: Uint32Array,
	bone: Uint8Array,
	weight: Float32Array,
	local: Float32Array,
	arm: Uint8Array,
) => {
	const n = start.length - 1;
	const pit = new Float32Array(n);
	const side = new Uint8Array(n);
	const at = new Float32Array(n * 3);
	const below = new Float32Array(n);
	const held: number[] = [];
	for (let i = 0; i < n; i++) {
		let f = 0;
		let s = 0;
		let u = 0;
		let by = 0;
		for (let j = start[i]!; j < start[i + 1]!; j++) {
			const R = REST_OF[bone[j]!]!;
			const w = weight[j]!;
			const l0 = local[j * 3]!;
			const l1 = local[j * 3 + 1]!;
			const l2 = local[j * 3 + 2]!;
			f += w * (R.h.f + R.a.f * l0 + R.f.f * l1 + R.s.f * l2);
			s += w * (R.h.s + R.a.s * l0 + R.f.s * l1 + R.s.s * l2);
			u += w * (R.h.u + R.a.u * l0 + R.f.u * l1 + R.s.u * l2);
			if (ARM_HELD[bone[j]!]) {
				by += w;
			}
		}
		if (by <= 0) {
			continue;
		}
		side[i] = s > 0 ? 1 : 0;
		const sh = jt(s > 0 ? "shoulderL" : "shoulderR");
		pit[i] =
			smoothStep(PIT_BELOW, sh.u - u) *
			(1 - smoothStep(PIT_ARM, arm[i]! / 255));
		at[i * 3] = f;
		at[i * 3 + 1] = s;
		at[i * 3 + 2] = u;
		below[i] = sh.u - u;
		held.push(i);
	}
	// (Each, smoothed over the points round it - see PIT_SPREAD: those of
	// his skin, of what he wears over it, the same arm's. Each point's into
	// a grid of boxes as wide as that, with how much of it is kept;
	// those smoothed along it, each way in turn; and how much each point is
	// kept read back off them where it is, over how many points are there.)
	const BELL = new Float32Array(2 * PIT_REACH + 1).map((_, k) =>
		Math.exp(-((k - PIT_REACH) ** 2) / 2),
	);
	const H = held.length;
	for (let sd = 0; sd < 2; sd++) {
		let f0 = Infinity;
		let s0 = Infinity;
		let u0 = Infinity;
		let f1 = -Infinity;
		let s1 = -Infinity;
		let u1 = -Infinity;
		for (let h = 0; h < H; h++) {
			const i = held[h]!;
			if (side[i] === sd) {
				f0 = Math.min(f0, at[i * 3]!);
				s0 = Math.min(s0, at[i * 3 + 1]!);
				u0 = Math.min(u0, at[i * 3 + 2]!);
				f1 = Math.max(f1, at[i * 3]!);
				s1 = Math.max(s1, at[i * 3 + 1]!);
				u1 = Math.max(u1, at[i * 3 + 2]!);
			}
		}
		if (f0 === Infinity) {
			continue;
		}
		const nf = Math.ceil((f1 - f0) / PIT_SPREAD) + 2;
		const ns = Math.ceil((s1 - s0) / PIT_SPREAD) + 2;
		const nu = Math.ceil((u1 - u0) / PIT_SPREAD) + 2;
		const size = nf * ns * nu;
		let kept = new Float32Array(size);
		let many = new Float32Array(size);
		let nextKept = new Float32Array(size);
		let nextMany = new Float32Array(size);
		// (Into the boxes round each point, and back off them, each as near.)
		const each = (i: number, into: boolean) => {
			const xf = (at[i * 3]! - f0) / PIT_SPREAD;
			const xs = (at[i * 3 + 1]! - s0) / PIT_SPREAD;
			const xu = (at[i * 3 + 2]! - u0) / PIT_SPREAD;
			const cf = Math.min(Math.floor(xf), nf - 2);
			const cs = Math.min(Math.floor(xs), ns - 2);
			const cu = Math.min(Math.floor(xu), nu - 2);
			const tf = xf - cf;
			const ts = xs - cs;
			const tu = xu - cu;
			let a = 0;
			let b = 0;
			for (let k = 0; k < 8; k++) {
				const w =
					(k & 1 ? tf : 1 - tf) * (k & 2 ? ts : 1 - ts) * (k & 4 ? tu : 1 - tu);
				const c =
					((cf + (k & 1)) * ns + cs + ((k >> 1) & 1)) * nu +
					cu +
					((k >> 2) & 1);
				if (into) {
					kept[c] = kept[c]! + w * pit[i]!;
					many[c] = many[c]! + w;
				} else {
					a += w * kept[c]!;
					b += w * many[c]!;
				}
			}
			if (!into && b > 0) {
				pit[i]! +=
					(a / b - pit[i]!) * (1 - smoothStep(PIT_SMOOTHED, below[i]!));
			}
		};
		for (let h = 0; h < H; h++) {
			if (side[held[h]!] === sd) {
				each(held[h]!, true);
			}
		}
		for (const [len, st] of [
			[nf, ns * nu],
			[ns, nu],
			[nu, 1],
		] as const) {
			for (let c = 0; c < size; c++) {
				const x = Math.floor(c / st) % len;
				const t1 = Math.min(PIT_REACH, len - 1 - x);
				let a = 0;
				let b = 0;
				for (let t = Math.max(-PIT_REACH, -x); t <= t1; t++) {
					const w = BELL[t + PIT_REACH]!;
					a += w * kept[c + t * st]!;
					b += w * many[c + t * st]!;
				}
				nextKept[c] = a;
				nextMany[c] = b;
			}
			[kept, nextKept] = [nextKept, kept];
			[many, nextMany] = [nextMany, many];
		}
		for (let h = 0; h < H; h++) {
			if (side[held[h]!] === sd) {
				each(held[h]!, false);
			}
		}
	}
	return { pit, side };
};
// How far each arm is raised past the way it hangs as made (0 - 1, see
// PIT_RAISE): the angle down from it to his trunk's down.
const UPPER_OF = [
	MESH_BONES.indexOf("upperR"),
	MESH_BONES.indexOf("upperL"),
] as const;
const HUNG = Math.acos(-dot(REST.upperR!.a, REST.chest!.a));
const raisedOf = (bones: readonly Posed[], side: 0 | 1, chest: F3) => {
	const a = bones[UPPER_OF[side]]!.fr.a;
	const down = Math.acos(Math.min(1, Math.max(-1, -dot(a, chest.a))));
	return smoothStep([0, PIT_RAISE], down - HUNG);
};
// A piece of him at rest (feet, for a man 1 foot tall): where it starts,
// and which way along it, forward and to his side are.
export const restOf = (i: number): F3 => REST_OF[i]!;
const CHEST = MESH_BONES.indexOf("chest");
const C0 = REST_OF[CHEST]!;
const PELVIS = MESH_BONES.indexOf("pelvis");
// Each piece's turn and move from rest to posed, as a dual quaternion
// (rotation w x y z, then its dual part) - so a point held by two pieces is
// carried by a turn between theirs, not to a point between where each would
// carry it: an arm raised over his head doesn't fold the skin of his
// armpit in on itself.
let dq = new Float64Array(0);
const turnsOf = (
	bones: Posed[],
	H: number,
	// (These of them only.)
	from = 0,
	to = bones.length,
) => {
	if (dq.length < bones.length * 8) {
		dq = new Float64Array(bones.length * 8);
	}
	for (let i = from; i < to; i++) {
		const P = bones[i]!.fr;
		const R0 = REST_OF[i]!;
		// R = posed axes x rest axes, transposed (f, s, u as x, y, z): each
		// entry the posed axes' r against the rest axes' c, a then f then s.
		// (Written out, not as little functions of r and c made afresh for
		// every piece of every man every frame: the most the page made and
		// threw away of anything, and a phone slowed clearing up after it.)
		const Pa = P.a;
		const Pf = P.f;
		const Ps = P.s;
		const Ra = R0.a;
		const Rf = R0.f;
		const Rs = R0.s;
		const m00 = Pa.f * Ra.f + Pf.f * Rf.f + Ps.f * Rs.f;
		const m01 = Pa.f * Ra.s + Pf.f * Rf.s + Ps.f * Rs.s;
		const m02 = Pa.f * Ra.u + Pf.f * Rf.u + Ps.f * Rs.u;
		const m10 = Pa.s * Ra.f + Pf.s * Rf.f + Ps.s * Rs.f;
		const m11 = Pa.s * Ra.s + Pf.s * Rf.s + Ps.s * Rs.s;
		const m12 = Pa.s * Ra.u + Pf.s * Rf.u + Ps.s * Rs.u;
		const m20 = Pa.u * Ra.f + Pf.u * Rf.f + Ps.u * Rs.f;
		const m21 = Pa.u * Ra.s + Pf.u * Rf.s + Ps.u * Rs.s;
		const m22 = Pa.u * Ra.u + Pf.u * Rf.u + Ps.u * Rs.u;
		let w: number;
		let x: number;
		let y: number;
		let z: number;
		const tr = m00 + m11 + m22;
		if (tr > 0) {
			const k = 0.5 / Math.sqrt(tr + 1);
			w = 0.25 / k;
			x = (m21 - m12) * k;
			y = (m02 - m20) * k;
			z = (m10 - m01) * k;
		} else if (m00 > m11 && m00 > m22) {
			const k = 2 * Math.sqrt(1 + m00 - m11 - m22);
			w = (m21 - m12) / k;
			x = 0.25 * k;
			y = (m01 + m10) / k;
			z = (m02 + m20) / k;
		} else if (m11 > m22) {
			const k = 2 * Math.sqrt(1 + m11 - m00 - m22);
			w = (m02 - m20) / k;
			x = (m01 + m10) / k;
			y = 0.25 * k;
			z = (m12 + m21) / k;
		} else {
			const k = 2 * Math.sqrt(1 + m22 - m00 - m11);
			w = (m10 - m01) / k;
			x = (m02 + m20) / k;
			y = (m12 + m21) / k;
			z = 0.25 * k;
		}
		const ql = Math.sqrt(w * w + x * x + y * y + z * z) || 1;
		w /= ql;
		x /= ql;
		y /= ql;
		z /= ql;
		// Its move: where it is, less where the turn takes it from rest.
		const hx = R0.h.f * H;
		const hy = R0.h.s * H;
		const hz = R0.h.u * H;
		const tx = P.h.f - (m00 * hx + m01 * hy + m02 * hz);
		const ty = P.h.s - (m10 * hx + m11 * hy + m12 * hz);
		const tz = P.h.u - (m20 * hx + m21 * hy + m22 * hz);
		const o = i * 8;
		dq[o] = w;
		dq[o + 1] = x;
		dq[o + 2] = y;
		dq[o + 3] = z;
		// (Half of (0, t) times the turn.)
		dq[o + 4] = -0.5 * (tx * x + ty * y + tz * z);
		dq[o + 5] = 0.5 * (w * tx + (ty * z - tz * y));
		dq[o + 6] = 0.5 * (w * ty + (tz * x - tx * z));
		dq[o + 7] = 0.5 * (w * tz + (tx * y - ty * x));
	}
};
// Where every point of him is, posed (his frame, feet), into `out` - and,
// into `trunk`, where his trunk alone would carry it (what his arms and
// neck hold of it, carried as his chest is): where on his torso it is,
// however his arms pull it (his jersey's edges kept to it).
// (Each piece at rest as plain numbers - its middle, then its axes - and
// each piece as posed likewise, after its length and girth: read for every
// point of him, every picture.)
const REST_FLAT = new Float64Array(REST_OF.length * 12);
for (const [i, R] of REST_OF.entries()) {
	REST_FLAT.set(
		[
			R.h.f,
			R.h.s,
			R.h.u,
			R.a.f,
			R.a.s,
			R.a.u,
			R.f.f,
			R.f.s,
			R.f.u,
			R.s.f,
			R.s.s,
			R.s.u,
		],
		i * 12,
	);
}
let posedFlat = new Float64Array(0);
// (For the graphics card to do what skinned does - see gpu/men.ts: each
// piece at rest, each piece's turn and move to posed, and where each point
// is held in each piece's frame.)
export const MESH_REST = REST_FLAT;
export const meshTurns = (
	bones: Posed[],
	H: number,
	from = 0,
	to = bones.length,
): Float64Array => {
	turnsOf(bones, H, from, to);
	return dq;
};
export const meshLocals = (
	hem = HEM_TODAY,
	flare = 1,
	// In trousers, not shorts (see hangTrousers).
	trousers = false,
	shoe: ShoeShape = "mid",
	// In an official's or a coach's clothes made as cloth (see wearOf):
	// none of him let out to where trousers would hang - they were made on
	// him as he is.
	cloth = false,
): Float32Array => localFor(meshOf(), hem, flare, trousers, shoe, cloth);
// HIS SHOES CUT LOW, OR HIGH, OR THE OLD CANVAS ONES: the body is baked in
// mids; a low-top's collar down under his ankle bone, a high-top's up over
// it, a canvas shoe's up over it too on its thin flat sole, its rubber toe
// cap over his toes - each point of the shoe where the same shoe made so has
// it (see tools/court3d-body/shoe.py, shoes.py), held as it was.
export type ShoeShape = "low" | "mid" | "high" | "canvas";
export const shoeShapeOf = (cut: ShoeCut | undefined): ShoeShape =>
	cut === "low" || cut === "high" || cut === "canvas" ? cut : "mid";
// (Added to the piece that carries a point of his uniform: see meshTrunkOf.
// More than he has pieces.)
export const CARRIED_MADE = 64;
// (And to that of a point of his shoes, which is where it is on them at
// rest: the same.)
export const SHOE_LAID = CARRIED_MADE * 2;
// How far out to his side his thigh goes for each foot down it, as the body
// is made (his legs apart as he stands there).
const hipJ = BODY_META.joints.hipL;
const kneeJ = BODY_META.joints.kneeL;
export const THIGH_OUT = (kneeJ[1] - hipJ[1]) / (hipJ[2] - kneeJ[2]);
// HOW FAR DOWN HIS SHORTS a point of them is, down the leg it is on - not
// straight down: his legs stand apart, and each hem is cut square across its
// leg, so it is higher up him at his side than between his legs. Told apart
// by height alone, what a picture has along its foot (see kitArt.ts) ran off
// the hem toward the outside of each leg, a thin stripe there gone (till
// 2026-12-22). From straight down at the top of the leg, more and more down
// along it, to the hem all the way round.
const downTheLeg = (points: V3[]) => {
	const legs = (["R", "L"] as const).map((side) => {
		const hip = jt(`hip${side}`);
		return { hip, ax: unit(sub(jt(`knee${side}`), hip), v3(0, 0, -1)) };
	});
	const legOf = (p: V3) => legs[p.s <= 0 ? 0 : 1]!;
	const down = points.map((p) => {
		const { hip, ax } = legOf(p);
		return dot(sub(p, hip), ax);
	});
	const hem = Math.max(...down);
	for (const [k, p] of points.entries()) {
		const t = Math.max(0, down[k]! / hem);
		const along = legOf(p).hip.u - down[k]!;
		p.u += (along - p.u) * t * t * (3 - 2 * t);
	}
};
// (And what is printed there, on shorts as long as his: as big by their hem
// and round his waist as on any - see shortsPrintUp. The picture goes on
// them from the top of their waistband down to their hem - see sculpt.ts
// wrapsFor - so each point is moved to where that has what it shows.)
const printedOn = (points: V3[], hem: number) => {
	if (hem === HEM_TODAY) {
		return;
	}
	const { H, torso, thigh } = bodyOf(undefined, undefined, MESH_BUILD);
	const top = (torso * 0.2) / H + 0.016;
	const down = (thigh * hem) / H;
	const today = top + (thigh * HEM_TODAY) / H;
	// (As long above his hips' middle as his trunk makes them, and below it
	// as his thighs do: the card does the same - see gpu/men.ts.)
	const middle = REST_OF[PELVIS]!.h.u;
	const above = torso / H / TORSO_REST;
	const below = down / (middle - Math.min(...points.map((p) => p.u)));
	for (const p of points) {
		const u = p.u - middle;
		const up = (u * (u > 0 ? above : below) + down) / today;
		const at = shortsPrintUp(up, (top + down) / today) * (top + down) - down;
		p.u = middle + at / (at > 0 ? above : below);
	}
};
// HIS JERSEY AS HE STANDS IN IT: how far each point of it is, him stood with
// his arms down, from where his trunk alone would have it (up his chest,
// forward, to his left; as shares of its own size). He was made with his arms
// out to his sides and his trunk longer than a player's is: come down from
// there, the cloth by his shoulders is an inch higher on his chest than the
// cloth in the middle of it, which his neck and his spine hold. Painted by
// where it was as made, anything straight across his chest sagged in the
// middle: every round collar was a V, its trim in little steps from point to
// point (till 2026-12-23). Both ways round, so neither shoulder's more.
const stoodIn = new WeakMap<Mesh, Float32Array>();
const stoodOf = (m: Mesh, local: Float32Array, bone: Uint8Array) => {
	const had = stoodIn.get(m);
	if (had) {
		return had;
	}
	const off = new Float32Array(m.n * 3);
	const typical = bodyOf(undefined, undefined, MESH_BUILD);
	const { H } = typical;
	const as = skeleton(typical, poseAt("easy", 0));
	const at = new Float32Array(m.n * 3);
	for (const sk of [as, mirrorSkeleton(as)]) {
		const bones = poseBones(sk, typical, typical);
		skinned(bones, H, at, undefined, HEM_TODAY, 1, true);
		const { fr, ax, rad } = bones[CHEST]!;
		// (And how it lies as cloth on him, stood still.)
		const floor = { x: 0, y: 0, z: 0, yaw: 0 };
		const lies =
			m.cloth &&
			clothOff(m.cloth, 0, clothOn(m.cloth, bones, H, floor, undefined, 1).on);
		for (let i = m.nBare; i < m.n; i++) {
			if (garbOf(m, i) !== GARB.jersey) {
				continue;
			}
			const d = v3(at[i * 3]!, at[i * 3 + 1]!, at[i * 3 + 2]!);
			const c = (m.clothPoint[i - m.nBare] ?? 0) - 1;
			if (lies && c >= 0) {
				d.f += lies[c * 3]! * H;
				d.s += lies[c * 3 + 1]! * H;
				d.u += lies[c * 3 + 2]! * H;
			}
			for (let j = m.start[i]!; j < m.start[i + 1]!; j++) {
				const b = bones[bone[j]!]!;
				const w = m.weight[j]!;
				const la = w * local[j * 3]! * b.ax * H;
				const lf = w * local[j * 3 + 1]! * b.rad * H;
				const ls = w * local[j * 3 + 2]! * b.rad * H;
				for (const c of ["f", "s", "u"] as const) {
					d[c] -=
						w * b.fr.h[c] + b.fr.a[c] * la + b.fr.f[c] * lf + b.fr.s[c] * ls;
				}
			}
			off[i * 3] = off[i * 3]! + dot(d, fr.a) / (2 * ax * H);
			off[i * 3 + 1] = off[i * 3 + 1]! + dot(d, fr.f) / (2 * rad * H);
			off[i * 3 + 2] = off[i * 3 + 2]! + dot(d, fr.s) / (2 * rad * H);
		}
	}
	stoodIn.set(m, off);
	// (Done with: some 2.4 MB, and on the card's court nobody else asks for
	// it. Worked out again for whoever does.)
	chestRest = undefined;
	chestRestLocal = undefined;
	return off;
};
// (And where his trunk alone carries each point - see skinned: for each of
// the pieces that hold it, the piece whose frame carries it - its own, a
// piece of his trunk; his chest, any other - and where in that frame.)
export const meshTrunkOf = (LOCAL: Float32Array) => {
	const m = meshOf();
	const CR = chestRestOf(m, LOCAL);
	const local = new Float32Array(m.weight.length * 3);
	const bone = new Uint8Array(m.weight.length);
	for (let j = 0; j < m.weight.length; j++) {
		const bi = m.bone[j]!;
		const own = TRUNK[bi]!;
		bone[j] = own ? bi : CHEST;
		for (let k = 0; k < 3; k++) {
			local[j * 3 + k] = own ? LOCAL[j * 3 + k]! : CR[j * 3 + k]!;
		}
	}
	// HIS UNIFORM'S JERSEY, each point where it is as he stands in it (see
	// stoodOf). Marked as his shorts' are, below.
	const stood = stoodOf(m, local, bone);
	for (let i = m.nBare; i < m.n; i++) {
		if (garbOf(m, i) !== GARB.jersey) {
			continue;
		}
		for (let j = m.start[i]!; j < m.start[i + 1]!; j++) {
			bone[j] = bone[j]! + CARRIED_MADE;
			for (let k = 0; k < 3; k++) {
				local[j * 3 + k] = local[j * 3 + k]! + stood[i * 3 + k]!;
			}
		}
	}
	// HIS UNIFORM'S SHORTS, each point where it was as made (see Mesh.paint)
	// and his hips alone carry it - however his thighs are turned under
	// them, where on them it is as he stands: what is sewn on them (the
	// stripe down their side - see sculptGl.ts sideStripe) is painted there,
	// their seat as his trunk is (see meshGl.ts massAt), and what his thighs
	// hold of a point is none of his chest's. Marked (see CARRIED_MADE): the
	// card adds nothing to it for where it was made. And how far down him it
	// is, down the leg of them (see downTheLeg).
	const P0 = REST_OF[PELVIS]!;
	const shorts: number[] = [];
	for (let i = m.nBare; i < m.n; i++) {
		if (garbOf(m, i) === GARB.shorts) {
			shorts.push(i);
		}
	}
	const made = meshMadeOf(LOCAL);
	const ats = shorts.map((i) => {
		const at = restAt(m, LOCAL, i);
		return v3(
			at.f + made[i * 3]!,
			at.s + made[i * 3 + 1]!,
			at.u + made[i * 3 + 2]!,
		);
	});
	downTheLeg(ats);
	printedOn(ats, hems.get(LOCAL) ?? HEM_TODAY);
	for (const [k, i] of shorts.entries()) {
		const d = sub(ats[k]!, P0.h);
		for (let j = m.start[i]!; j < m.start[i + 1]!; j++) {
			bone[j] = PELVIS + CARRIED_MADE;
			local[j * 3] = dot(d, P0.a);
			local[j * 3 + 1] = dot(d, P0.f);
			local[j * 3 + 2] = dot(d, P0.s);
		}
	}
	// HIS SHOES, each point where it is on them stood flat (heights): painted
	// there however his foot is pointed, his heel up over his toes or not -
	// what is on them bends as they do.
	const shoe = shoePointsOf(m);
	for (let i = 0; i < m.nBare; i++) {
		if (!shoe[i]) {
			continue;
		}
		const at = restAt(m, LOCAL, i);
		for (let j = m.start[i]!; j < m.start[i + 1]!; j++) {
			bone[j] = SHOE_LAID;
			local[j * 3] = at.f;
			local[j * 3 + 1] = at.s;
			local[j * 3 + 2] = at.u;
		}
	}
	return { local, bone };
};
// (Which of his points are his shoes'. No face of anything else has one of
// them, nor theirs any but these - nor on a coarser body of him.)
const shoePoints = new WeakMap<Mesh, Uint8Array>();
const shoePointsOf = (m: Mesh): Uint8Array => {
	let had = shoePoints.get(m);
	if (!had) {
		had = pointsOn(m, "shoe");
		shoePoints.set(m, had);
	}
	return had;
};
const pointsOn = (m: Mesh, kind: string): Uint8Array => {
	const on = new Uint8Array(m.n);
	for (let t = 0; t < m.kind.length; t++) {
		if (MESH_KINDS[m.kind[t]!]!.startsWith(kind)) {
			for (let c = 0; c < 3; c++) {
				on[m.tris[t * 3 + c]!] = 1;
			}
		}
	}
	return on;
};
// (Each shape of him's, worked out once.)
const trunks = new WeakMap<
	Float32Array,
	{ local: Float32Array; bone: Uint8Array }
>();
const trunkOfLocal = (LOCAL: Float32Array) => {
	let t = trunks.get(LOCAL);
	if (!t) {
		t = meshTrunkOf(LOCAL);
		trunks.set(LOCAL, t);
	}
	return t;
};
// How far each arm is raised (his right, his left - see raisedOf): his
// ribs under it kept where his trunk has them so much.
export const meshRaised = (bones: readonly Posed[]): [number, number] => {
	const chest = bones[CHEST]!.fr;
	return [raisedOf(bones, 0, chest), raisedOf(bones, 1, chest)];
};

// HIS SHORTS AS LONG AS HIS SEASON'S (see shortsEra.ts): the mesh is made
// with today's, so the legs of them are drawn up his thighs or let down to
// his knees - the shorts' every ring of points slid along his thigh to fit
// between his hips and the new hem, the step in under the hem kept as
// sharp as it was, and his bare thigh below it his thigh's own shape, as
// thick there as a thigh is (thicker up toward his hip). `hem` is of the
// way from his hip to his knee, today's HEM_TODAY; `flare`, how loose
// round his thigh the hem is (1: today's).
// (From his hip down, how much of his shorts is never moved: where they
// meet his hips.)
const HEM_FIXED = 0.2;
// (And over how much of the rest from there they are let out over his thigh
// where it needs it: see slide.)
const SLID_FROM = 0.2;
// (How loose round his thigh his painted shorts' legs are, of his season's
// flare - never tighter than the shortest's, which his thigh fills. Painted
// on him as made, they are only ever let out: see localFor.)
const SHORTS_FIT = 0.9;
const SHORTS_TIGHTEST = 0.82;
// (His uniform's shorts, slid for another season's: never nearer the line
// down his thigh than this much of his thigh's own round there - as made
// the nearest of them is 1.08 of it.)
const CLOTH_OVER = 1.07;
// (His thigh under them: how round each way down it, of its round at his
// hip.)
const thighRound = (a: number) =>
	0.98 - 0.24 * Math.min(1, Math.max(0, a)) ** 1.3;
// (And as he is round it: a thigh is no pipe - the front of it stands out
// further than its inside. So many ways round, as many as it is made with:
// clothes.py THIGH_ROUND.)
const THIGH_WAYS = 18;
// (Which of his own points are painted as his shorts: on a face of them.)
const shortsPointsOf = new WeakMap<Mesh, Uint8Array>();
const shortsPoints = (m: Mesh): Uint8Array => {
	let had = shortsPointsOf.get(m);
	if (!had) {
		had = pointsOn(m, "shorts");
		shortsPointsOf.set(m, had);
	}
	return had;
};
const locals = new Map<string, Float32Array>();
// (How long his shorts are in each.)
const hems = new WeakMap<Float32Array, number>();
let localsOf: Mesh | undefined;
const localFor = (
	m: Mesh,
	hem: number,
	flare: number,
	trousers = false,
	shoe: ShoeShape = "mid",
	cloth = false,
): Float32Array => {
	if (localsOf !== m) {
		locals.clear();
		localsOf = m;
	}
	// (A step of a hundredth: one length per era, not one per season. In
	// trousers, the tightest shorts there are, under them.)
	const h = Math.round(hem * 100) / 100;
	// (His uniform's, as loose as his season's: see shortsFlareFor.)
	const garbFlare = Math.round(flare * 100) / 100;
	// (His clothes made as cloth: he is under them as he is in shorts, one
	// and the same body - held once, on the card too: see gpu/men.ts.)
	const hangs = trousers && !cloth;
	const fl = hangs
		? SHORTS_TIGHTEST
		: Math.round(Math.max(SHORTS_TIGHTEST, flare * SHORTS_FIT) * 100) / 100;
	const cut = shoe !== "mid" ? m.shoeCuts?.[shoe] : undefined;
	const key = `${h} ${fl} ${garbFlare}${hangs ? " trousers" : ""}${cut ? ` ${shoe}` : ""}`;
	const had = locals.get(key);
	if (had) {
		return had;
	}
	// Each point at rest.
	const rest = new Float64Array(m.n * 3);
	for (let i = 0; i < m.n; i++) {
		let f = 0;
		let s = 0;
		let u = 0;
		for (let j = m.start[i]!; j < m.start[i + 1]!; j++) {
			const R = REST_OF[m.bone[j]!]!;
			const w = m.weight[j]!;
			const l0 = m.local[j * 3]!;
			const l1 = m.local[j * 3 + 1]!;
			const l2 = m.local[j * 3 + 2]!;
			f += w * (R.h.f + R.a.f * l0 + R.f.f * l1 + R.s.f * l2);
			s += w * (R.h.s + R.a.s * l0 + R.f.s * l1 + R.s.s * l2);
			u += w * (R.h.u + R.a.u * l0 + R.f.u * l1 + R.s.u * l2);
		}
		rest[i * 3] = f;
		rest[i * 3 + 1] = s;
		rest[i * 3 + 2] = u;
	}
	const local = new Float32Array(m.local);
	let paint: Float32Array | undefined;
	for (const side of ["R", "L"] as const) {
		const thigh = boneIndex(`thigh${side}`);
		const hip = jt(`hip${side}`);
		const ax = unit(sub(jt(`knee${side}`), hip), v3(0, 0, -1));
		const L = restLen(`hip${side}`, `knee${side}`);
		// (His thigh under his uniform's shorts - see GARB: how far out
		// from the line down it, each way down it.)
		// (It is made down to a little past today's hem, where his own
		// thigh begins: slid with his shorts to end past his season's -
		// his own is drawn up or let down to there - and as round each
		// way down it as a thigh is there.)
		const under: [number, number][][] = Array.from(
			{ length: THIGH_WAYS },
			() => [],
		);
		const front = unit(ortho(v3(1, 0, 0), ax), v3(1, 0, 0));
		const beside = crossV(ax, front);
		// (Which way round his thigh `o` is, in ways from its front: 0 to
		// THIGH_WAYS.)
		const wayOf = (o: V3) =>
			((Math.atan2(dot(o, beside), dot(o, front)) / (2 * Math.PI) + 1) % 1) *
			THIGH_WAYS;
		const slid = h !== HEM_TODAY || garbFlare !== 1;
		for (let i = m.nBare; slid && i < m.n; i++) {
			const p = v3(rest[i * 3]!, rest[i * 3 + 1]!, rest[i * 3 + 2]!);
			if (garbOf(m, i) === GARB.thigh && (side === "R" ? p.s <= 0 : p.s >= 0)) {
				const d = sub(p, hip);
				const a = dot(d, ax) / L;
				const o = ortho(d, ax);
				let to = a;
				let k = 1;
				if (a > HEM_FIXED && h !== HEM_TODAY) {
					const q = (a - HEM_FIXED) / (HEM_TODAY - HEM_FIXED);
					to = HEM_FIXED + q * (h - HEM_FIXED);
					k = thighRound(to) / thighRound(a);
					putAt(m, local, i, addV(addV(hip, scale(ax, to * L)), scale(o, k)));
				}
				under[Math.round(wayOf(o)) % THIGH_WAYS]!.push([to, len(o) * k]);
			}
		}
		for (const way of under) {
			way.sort((a, b) => a[0] - b[0]);
		}
		const underWay = (a: number, way: number): number => {
			const at = under[way]!;
			let lo = 0;
			let hi = at.length - 1;
			if (hi < 0) {
				return 0;
			}
			while (hi - lo > 1) {
				const mid = (lo + hi) >> 1;
				if (at[mid]![0] < a) {
					lo = mid;
				} else {
					hi = mid;
				}
			}
			const [a0, r0] = at[lo]!;
			const [a1, r1] = at[hi]!;
			const t = a1 > a0 ? Math.min(1, Math.max(0, (a - a0) / (a1 - a0))) : 0;
			// (Or his own thigh there, drawn up to the new hem: the top of
			// it is thicker than the one made for under his shorts.)
			const bin = Math.round(a / OWN_STEP);
			return Math.max(
				r0 + (r1 - r0) * t,
				own[way]![bin - 1] ?? 0,
				own[way]![bin] ?? 0,
				own[way]![bin + 1] ?? 0,
			);
		};
		// (Read off a grid of them evened out, down his thigh and round it:
		// cloth goes over the step up onto his own thigh, never folded at it.)
		let grid: Float64Array[] | undefined;
		const underGrid = () => {
			let g = Array.from({ length: THIGH_WAYS }, (_, w) =>
				Float64Array.from({ length: OWN_BINS }, (_v, b) =>
					underWay(b * OWN_STEP, w),
				),
			);
			for (let pass = 0; pass < 2; pass++) {
				g = g.map((row, w) => {
					const a = g[(w + 1) % THIGH_WAYS]!;
					const z = g[(w + THIGH_WAYS - 1) % THIGH_WAYS]!;
					return row.map((r, b) => {
						const up = row[Math.max(0, b - 1)]!;
						const down = row[Math.min(OWN_BINS - 1, b + 1)]!;
						return Math.max(r, (2 * r + up + down + a[b]! + z[b]!) / 6);
					});
				});
			}
			return g;
		};
		const underAt = (a: number, o: V3): number => {
			grid ??= underGrid();
			const way = wayOf(o);
			const w = Math.floor(way) % THIGH_WAYS;
			const t = way - Math.floor(way);
			const x = Math.min(OWN_BINS - 1.001, Math.max(0, a / OWN_STEP));
			const b = Math.floor(x);
			const down = (row: Float64Array) =>
				row[b]! + (row[b + 1]! - row[b]!) * (x - b);
			return down(grid[w]!) * (1 - t) + down(grid[(w + 1) % THIGH_WAYS]!) * t;
		};
		const own: number[][] = Array.from({ length: THIGH_WAYS }, () => []);
		const OWN_STEP = 0.02;
		const OWN_BINS = 56;
		// A point of his uniform's shorts, slid: `over` his thigh so far at
		// least, where it hangs - and as much further as is taken in of it
		// as he sits (see DRAPE), or it would go down into his thigh.
		const slide = (p: V3, over: number | undefined): V3 => {
			const d = sub(p, hip);
			const a = dot(d, ax) / L;
			if (a <= HEM_FIXED) {
				return p;
			}
			const q = (a - HEM_FIXED) / (HEM_TODAY - HEM_FIXED);
			const to = HEM_FIXED + q * (h - HEM_FIXED);
			const o = ortho(d, ax);
			const r = len(o);
			let k = 1 + (garbFlare - 1) * q;
			if (over !== undefined && r > 0) {
				const under = underAt(to, o);
				const least = Math.max(under * CLOTH_OVER, under + over) / r;
				// (More and more of it from where they are never moved.)
				k += Math.max(0, least - k) * Math.min(1, q / SLID_FROM);
			}
			return addV(addV(hip, scale(ax, to * L)), scale(o, k));
		};
		// Each point of this leg (held by its thigh): how far down it
		// (hip 0, knee 1) and out from it (thigh lengths).
		const pts: { i: number; a: number; r: number; o: V3; sh: boolean }[] = [];
		const sh = shortsPoints(m);
		const cloth: number[] = [];
		const hang = () => {
			for (const i of cloth) {
				const p = v3(rest[i * 3]!, rest[i * 3 + 1]!, rest[i * 3 + 2]!);
				// (And where it was as made, slid as it is: what is
				// printed on it painted there - see Mesh.paint.)
				const clear = m.face[i * 4 + 3]! / 100_000;
				const at = slide(
					p,
					Math.max(0, clear * DRAPE.keep - DRAPE.gap) + DRAPE.gap,
				);
				const made = slide(
					v3(
						p.f + m.paint[i * 3]!,
						p.s + m.paint[i * 3 + 1]!,
						p.u + m.paint[i * 3 + 2]!,
					),
					undefined,
				);
				if (at !== p) {
					putAt(m, local, i, at);
				}
				paint ??= new Float32Array(m.paint);
				paint[i * 3] = made.f - at.f;
				paint[i * 3 + 1] = made.s - at.s;
				paint[i * 3 + 2] = made.u - at.u;
			}
		};
		for (let i = 0; i < m.n; i++) {
			let held = false;
			for (let j = m.start[i]!; j < m.start[i + 1]!; j++) {
				held ||= m.bone[j] === thigh;
			}
			const p = v3(rest[i * 3]!, rest[i * 3 + 1]!, rest[i * 3 + 2]!);
			if (!held || (side === "R" ? p.s > 0 : p.s < 0)) {
				continue;
			}
			// (His uniform's shorts as long as his season's too - each point
			// slid along his thigh to fit between his hips and the new hem,
			// and let out or taken in round it as loose as they are there -
			// never into his thigh: the short tight ones lie on it. His
			// thigh under them stays as it is.)
			const g = garbOf(m, i);
			if (g >= 0) {
				if (slid && g === GARB.shorts) {
					cloth.push(i);
				}
				continue;
			}
			const d = sub(p, hip);
			const a = dot(d, ax) / L;
			const o = ortho(d, ax);
			const r = len(o) / L;
			if (a >= HEM_FIXED && a <= 1 && r < 0.5) {
				pts.push({ i, a, r, o, sh: sh[i] === 1 });
			}
		}
		// Where the shorts end as made (the last of the points painted as
		// them) and his thigh begins under them (the first past it not).
		// (Down to their wide rings, as they were once made, a mass of their
		// own: over the human body they are painted on his thigh - his hem
		// never moved, 2026-12-16.)
		let g0 = 0;
		for (const p of pts) {
			if (p.sh && p.a > g0) {
				g0 = p.a;
			}
		}
		let g1 = 1;
		for (const p of pts) {
			if (!p.sh && p.a > g0 && p.a < g1) {
				g1 = p.a;
			}
		}
		// (Painted on him, they are let out for a looser season's, never
		// taken in past his own thigh: today's, no looser, as made.)
		if (g0 <= HEM_FIXED || g1 <= g0 || (h === HEM_TODAY && fl <= 1)) {
			hang();
			continue;
		}
		const to = g0 + (h - HEM_TODAY);
		const step = Math.min(g1 - g0, Math.max(0.01, (0.98 - to) / 2));
		// (A thigh's girth down it: thicker up toward his hip.)
		const girth = (a: number) => 1 + 0.6 * (1 - a);
		for (const p of pts) {
			let a = p.a;
			let k = 1;
			if (p.a <= g0) {
				const q = (p.a - HEM_FIXED) / (g0 - HEM_FIXED);
				a = HEM_FIXED + q * (to - HEM_FIXED);
				k = Math.max(1, 1 + (fl - 1) * q);
			} else if (p.a <= g1) {
				a = to + ((p.a - g0) / (g1 - g0)) * step;
				k = Math.max(1, fl);
			} else {
				a = to + step + ((p.a - g1) / (1 - g1)) * (1 - to - step);
				k = girth(a) / girth(p.a);
			}
			// (His own thigh, drawn in his uniform too: see underAt.)
			if (p.a > g0 && p.r < 0.25) {
				const bin = Math.round(a / OWN_STEP);
				const way = own[Math.round(wayOf(p.o)) % THIGH_WAYS]!;
				way[bin] = Math.max(way[bin] ?? 0, len(p.o) * k);
			}
			const at = addV(addV(hip, scale(ax, a * L)), scale(p.o, k));
			for (let j = m.start[p.i]!; j < m.start[p.i + 1]!; j++) {
				const R = REST_OF[m.bone[j]!]!;
				const d = sub(at, R.h);
				local[j * 3] = dot(d, R.a);
				local[j * 3 + 1] = dot(d, R.f);
				local[j * 3 + 2] = dot(d, R.s);
			}
		}
		hang();
	}
	if (hangs) {
		hangTrousers(m, local);
	}
	if (cut) {
		for (let k = 0; k < cut.length / 3; k++) {
			const i = m.shoeFrom + k;
			putAt(
				m,
				local,
				i,
				v3(
					rest[i * 3]! + cut[k * 3]!,
					rest[i * 3 + 1]! + cut[k * 3 + 1]!,
					rest[i * 3 + 2]! + cut[k * 3 + 2]!,
				),
			);
		}
	}
	locals.set(key, local);
	hems.set(local, h);
	if (paint) {
		paints.set(local, paint);
	}
	return local;
};
// Where each point of his uniform was as made, from where it hangs (see
// Mesh.paint), his shorts as long as these locals have them.
const paints = new WeakMap<Float32Array, Float32Array>();
export const meshMadeOf = (LOCAL: Float32Array): Float32Array =>
	paints.get(LOCAL) ?? meshOf().paint;

// A point of him where his locals have it (a man 1 foot tall, at rest).
const restAt = (m: Mesh, local: Float32Array, i: number): V3 => {
	let f = 0;
	let s = 0;
	let u = 0;
	for (let j = m.start[i]!; j < m.start[i + 1]!; j++) {
		const R = REST_OF[m.bone[j]!]!;
		const w = m.weight[j]!;
		const l0 = local[j * 3]!;
		const l1 = local[j * 3 + 1]!;
		const l2 = local[j * 3 + 2]!;
		f += w * (R.h.f + R.a.f * l0 + R.f.f * l1 + R.s.f * l2);
		s += w * (R.h.s + R.a.s * l0 + R.f.s * l1 + R.s.s * l2);
		u += w * (R.h.u + R.a.u * l0 + R.f.u * l1 + R.s.u * l2);
	}
	return v3(f, s, u);
};
// ... and put there, by each of the pieces that hold it.
const putAt = (m: Mesh, local: Float32Array, i: number, at: V3) => {
	for (let j = m.start[i]!; j < m.start[i + 1]!; j++) {
		const R = REST_OF[m.bone[j]!]!;
		const d = sub(at, R.h);
		local[j * 3] = dot(d, R.a);
		local[j * 3 + 1] = dot(d, R.f);
		local[j * 3 + 2] = dot(d, R.s);
	}
};

// HIS TROUSERS, HANGING: the mesh is made in shorts - his legs bare under
// them, painted the color of his trousers (see meshGl.ts uOpt) they would
// be tights, every muscle of his calf showing, his knee and his ankle
// narrow, the hem of his shorts standing out over them. A pair of trousers
// hangs from his thigh straight down over the top of his shoe: each point
// of his leg from part way down his thigh to his ankle put where they hang
// - narrowing from as round as his thigh is there to his knee, the same
// round from there down. (His shorts under them as tight as shorts come:
// their hem gathered in to the trousers' round with the rest.)
// (Of the way down his thigh where they begin to narrow; how far round
// they are there, and from his knee down - a man 1 foot tall.)
const TROUSER_FROM = 0.55;
const TROUSER_THIGH = 0.057;
const TROUSER_LEG = 0.0455;
const hangTrousers = (m: Mesh, local: Float32Array) => {
	for (const side of ["R", "L"] as const) {
		const thigh = boneIndex(`thigh${side}`);
		const shin = boneIndex(`shin${side}`);
		const hip = jt(`hip${side}`);
		const knee = jt(`knee${side}`);
		const ankle = jt(`ankle${side}`);
		const segs = [hip, knee].map((from, k) => {
			const to = k === 0 ? knee : ankle;
			return {
				from,
				ax: unit(sub(to, from), v3(0, 0, -1)),
				L: len(sub(to, from)),
			};
		});
		for (let i = 0; i < m.n; i++) {
			let wt = 0;
			let ws = 0;
			for (let j = m.start[i]!; j < m.start[i + 1]!; j++) {
				if (m.bone[j] === thigh) {
					wt += m.weight[j]!;
				} else if (m.bone[j] === shin) {
					ws += m.weight[j]!;
				}
			}
			if (wt + ws < 0.5 || garbOf(m, i) >= 0) {
				continue;
			}
			const onShin = ws > wt;
			const sg = segs[onShin ? 1 : 0]!;
			const d = sub(restAt(m, local, i), sg.from);
			const a = dot(d, sg.ax) / sg.L;
			if (!onShin && a < TROUSER_FROM) {
				continue;
			}
			const o = ortho(d, sg.ax);
			const r = len(o);
			if (r < 1e-6) {
				continue;
			}
			const to = onShin
				? TROUSER_LEG
				: TROUSER_THIGH +
					(TROUSER_LEG - TROUSER_THIGH) *
						Math.min(1, (a - TROUSER_FROM) / (1 - TROUSER_FROM));
			putAt(
				m,
				local,
				i,
				addV(addV(sg.from, scale(sg.ax, a * sg.L)), scale(o, to / r)),
			);
		}
	}
};

// (Where each point his arms and neck hold is at rest, as his chest's - the
// same whatever he does: worked out once, for each shape of him.)
let chestRest: Float64Array | undefined;
let chestRestLocal: Float32Array | undefined;
const chestRestFor = (m: Mesh, LOCAL: Float32Array): Float64Array => {
	if (chestRest && chestRestLocal === LOCAL) {
		return chestRest;
	}
	chestRest = chestRestOf(m, LOCAL);
	chestRestLocal = LOCAL;
	return chestRest;
};
const chestRestOf = (m: Mesh, LOCAL: Float32Array): Float64Array => {
	const out = new Float64Array(m.weight.length * 3);
	for (let j = 0; j < m.weight.length; j++) {
		const bi = m.bone[j]!;
		if (TRUNK[bi]) {
			continue;
		}
		const R0 = REST_OF[bi]!;
		const l0 = LOCAL[j * 3]!;
		const l1 = LOCAL[j * 3 + 1]!;
		const l2 = LOCAL[j * 3 + 2]!;
		const rx = R0.h.f + R0.a.f * l0 + R0.f.f * l1 + R0.s.f * l2 - C0.h.f;
		const ry = R0.h.s + R0.a.s * l0 + R0.f.s * l1 + R0.s.s * l2 - C0.h.s;
		const rz = R0.h.u + R0.a.u * l0 + R0.f.u * l1 + R0.s.u * l2 - C0.h.u;
		out[j * 3] = rx * C0.a.f + ry * C0.a.s + rz * C0.a.u;
		out[j * 3 + 1] = rx * C0.f.f + ry * C0.f.s + rz * C0.f.u;
		out[j * 3 + 2] = rx * C0.s.f + ry * C0.s.s + rz * C0.s.u;
	}
	return out;
};
export const skinned = (
	bones: Posed[],
	H: number,
	out: Float32Array,
	trunk?: Float32Array,
	hem = HEM_TODAY,
	flare = 1,
	// (His uniform's points too: the card's own work - see gpu/men.ts -
	// done here to be looked at, or drawn on a sprite - see meshGl.ts.)
	all = false,
	shoe: ShoeShape = "mid",
	// (And, of those, where each is painted: where it was as made - see
	// Mesh.paint - turned as he is there; and `trunk` where his trunk alone
	// carries that, as the card has it - see meshTrunkOf. His body's own
	// points where they are.)
	paintAt?: Float32Array,
	// (In an official's or a coach's clothes made as cloth: see wearOf,
	// meshLocals.)
	cloth = false,
	// (So many of its points, if not as `all` has it.)
	upTo?: number,
) => {
	const m = meshOf();
	turnsOf(bones, H);
	if (posedFlat.length < bones.length * 14) {
		posedFlat = new Float64Array(bones.length * 14);
	}
	const PF = posedFlat;
	for (let i = 0; i < bones.length; i++) {
		const { fr, ax, rad } = bones[i]!;
		const o = i * 14;
		PF[o] = ax;
		PF[o + 1] = rad;
		PF[o + 2] = fr.h.f;
		PF[o + 3] = fr.h.s;
		PF[o + 4] = fr.h.u;
		PF[o + 5] = fr.a.f;
		PF[o + 6] = fr.a.s;
		PF[o + 7] = fr.a.u;
		PF[o + 8] = fr.f.f;
		PF[o + 9] = fr.f.s;
		PF[o + 10] = fr.f.u;
		PF[o + 11] = fr.s.f;
		PF[o + 12] = fr.s.s;
		PF[o + 13] = fr.s.u;
	}
	const RF = REST_FLAT;
	const LOCAL = localFor(m, hem, flare, false, shoe, cloth);
	const CR = chestRestFor(m, LOCAL);
	const chestFr = bones[CHEST]!.fr;
	const raised = [raisedOf(bones, 0, chestFr), raisedOf(bones, 1, chestFr)];
	const PIT = m.pit;
	const PIT_SIDE = m.pitSide;
	const DQ = dq;
	const FACE = m.face;
	const START = m.start;
	const BONE = m.bone;
	const WEIGHT = m.weight;
	const C = CHEST * 14;
	// (The body's own points: his uniform is drawn on the card - gpu/men.ts.)
	const n = upTo ?? (all ? m.n : m.nBare);
	const NB = m.nBare;
	const PA = all ? paintAt : undefined;
	const MADE = PA ? meshMadeOf(LOCAL) : undefined;
	const TK = PA && trunk ? trunkOfLocal(LOCAL) : undefined;
	const SHOE = shoePointsOf(m);
	onItsOwn(() => {
		for (let i = 0; i < n; i++) {
			// Him at rest, each piece stretched as it is posed - and the turns
			// that carry him, blended.
			let yx = 0;
			let yy = 0;
			let yz = 0;
			let rw = 0;
			let rx = 0;
			let ry = 0;
			let rz = 0;
			let dw = 0;
			let dx = 0;
			let dy = 0;
			let dz = 0;
			let tf = 0;
			let ts = 0;
			let tu = 0;
			let tw = 0;
			// (Kept to his trunk this much - see underArm - and so where his
			// trunk alone carries it wanted too.)
			const kept = PIT[i]! * raised[PIT_SIDE[i]!]!;
			const withT = trunk !== undefined || kept > 0;
			const j0 = START[i]!;
			const ref = BONE[j0]! * 8;
			const j1 = START[i + 1]!;
			for (let j = j0; j < j1; j++) {
				const bi = BONE[j]!;
				const pb = bi * 14;
				const rb = bi * 12;
				const w = WEIGHT[j]!;
				const al = LOCAL[j * 3]! * PF[pb]!;
				const fw = LOCAL[j * 3 + 1]! * PF[pb + 1]!;
				const sd = LOCAL[j * 3 + 2]! * PF[pb + 1]!;
				const px =
					(RF[rb]! + RF[rb + 3]! * al + RF[rb + 6]! * fw + RF[rb + 9]! * sd) *
					H;
				const py =
					(RF[rb + 1]! +
						RF[rb + 4]! * al +
						RF[rb + 7]! * fw +
						RF[rb + 10]! * sd) *
					H;
				const pz =
					(RF[rb + 2]! +
						RF[rb + 5]! * al +
						RF[rb + 8]! * fw +
						RF[rb + 11]! * sd) *
					H;
				yx += w * px;
				yy += w * py;
				yz += w * pz;
				const o = bi * 8;
				// (Each turn the short way round from the first's.)
				const sg =
					DQ[o]! * DQ[ref]! +
						DQ[o + 1]! * DQ[ref + 1]! +
						DQ[o + 2]! * DQ[ref + 2]! +
						DQ[o + 3]! * DQ[ref + 3]! <
					0
						? -w
						: w;
				rw += sg * DQ[o]!;
				rx += sg * DQ[o + 1]!;
				ry += sg * DQ[o + 2]!;
				rz += sg * DQ[o + 3]!;
				dw += sg * DQ[o + 4]!;
				dx += sg * DQ[o + 5]!;
				dy += sg * DQ[o + 6]!;
				dz += sg * DQ[o + 7]!;
				if (withT) {
					if (TRUNK[bi]) {
						const la = al * H;
						const lf = fw * H;
						const ls = sd * H;
						tf +=
							w *
							(PF[pb + 2]! +
								PF[pb + 5]! * la +
								PF[pb + 8]! * lf +
								PF[pb + 11]! * ls);
						ts +=
							w *
							(PF[pb + 3]! +
								PF[pb + 6]! * la +
								PF[pb + 9]! * lf +
								PF[pb + 12]! * ls);
						tu +=
							w *
							(PF[pb + 4]! +
								PF[pb + 7]! * la +
								PF[pb + 10]! * lf +
								PF[pb + 13]! * ls);
					} else {
						// (Held by his arm, or his neck: where it is at rest, carried
						// by his chest.)
						const la = CR[j * 3]! * H * PF[C]!;
						const lf = CR[j * 3 + 1]! * H * PF[C + 1]!;
						const ls = CR[j * 3 + 2]! * H * PF[C + 1]!;
						tf +=
							w *
							(PF[C + 2]! +
								PF[C + 5]! * la +
								PF[C + 8]! * lf +
								PF[C + 11]! * ls);
						ts +=
							w *
							(PF[C + 3]! +
								PF[C + 6]! * la +
								PF[C + 9]! * lf +
								PF[C + 12]! * ls);
						tu +=
							w *
							(PF[C + 4]! +
								PF[C + 7]! * la +
								PF[C + 10]! * lf +
								PF[C + 13]! * ls);
					}
					tw += w;
				}
			}
			const n = Math.sqrt(rw * rw + rx * rx + ry * ry + rz * rz) || 1;
			rw /= n;
			rx /= n;
			ry /= n;
			rz /= n;
			dw /= n;
			dx /= n;
			dy /= n;
			dz /= n;
			// The point turned...
			const cx = ry * yz - rz * yy + rw * yx;
			const cy = rz * yx - rx * yz + rw * yy;
			const cz = rx * yy - ry * yx + rw * yz;
			const f = yx + 2 * (ry * cz - rz * cy);
			const s = yy + 2 * (rz * cx - rx * cz);
			const u = yz + 2 * (rx * cy - ry * cx);
			// ... and moved.
			let pf = f + 2 * (rw * dx - dw * rx + (ry * dz - rz * dy));
			let ps = s + 2 * (rw * dy - dw * ry + (rz * dx - rx * dz));
			let pu = u + 2 * (rw * dz - dw * rz + (rx * dy - ry * dx));
			// (Under a raised arm, his ribs where his trunk has them.)
			if (kept > 0) {
				pf += (tf / tw - pf) * kept;
				ps += (ts / tw - ps) * kept;
				pu += (tu / tw - pu) * kept;
			}
			// (His shorts' legs lying on his thighs as he sits: see DRAPE.)
			if (
				i >= NB &&
				FACE[i * 4 + 1] === 0 &&
				FACE[i * 4] === GARB.shorts * 8 &&
				FACE[i * 4 + 3]! > 0
			) {
				const clear = FACE[i * 4 + 3]! / 1e5;
				for (let j = j0; j < j1; j++) {
					const bi = BONE[j]!;
					if (bi === DRAPE_BONES[0] || bi === DRAPE_BONES[1]) {
						DRAPED[0] = pf;
						DRAPED[1] = ps;
						DRAPED[2] = pu;
						drapeIn(PF, bi, WEIGHT[j]!, clear, H, pf, ps, pu);
						pf = DRAPED[0]!;
						ps = DRAPED[1]!;
						pu = DRAPED[2]!;
					}
				}
			}
			out[i * 3] = pf;
			out[i * 3 + 1] = ps;
			out[i * 3 + 2] = pu;
			if (trunk && SHOE[i]) {
				// (Where it is on his shoe stood flat: see meshTrunkOf.)
				const at = restAt(m, LOCAL, i);
				trunk[i * 3] = at.f * H;
				trunk[i * 3 + 1] = at.s * H;
				trunk[i * 3 + 2] = at.u * H;
			} else if (trunk) {
				trunk[i * 3] = tf / tw;
				trunk[i * 3 + 1] = ts / tw;
				trunk[i * 3 + 2] = tu / tw;
			}
			if (!PA) {
				continue;
			}
			if (i < NB) {
				PA[i * 3] = pf;
				PA[i * 3 + 1] = ps;
				PA[i * 3 + 2] = pu;
				continue;
			}
			// A point of his uniform, painted where it was as made, turned as he
			// is there (as the card's men are: see gpu/men.ts aPaint).
			const ax = MADE![i * 3]!;
			const ay = MADE![i * 3 + 1]!;
			const az = MADE![i * 3 + 2]!;
			const tx = 2 * (ry * az - rz * ay);
			const ty = 2 * (rz * ax - rx * az);
			const tz = 2 * (rx * ay - ry * ax);
			const qf = (ax + rw * tx + (ry * tz - rz * ty)) * H;
			const qs = (ay + rw * ty + (rz * tx - rx * tz)) * H;
			const qu = (az + rw * tz + (rx * ty - ry * tx)) * H;
			PA[i * 3] = pf + qf;
			PA[i * 3 + 1] = ps + qs;
			PA[i * 3 + 2] = pu + qu;
			if (!trunk || !TK) {
				continue;
			}
			// (And where his trunk alone carries that: each piece that holds it
			// by the frame that carries it - see meshTrunkOf, CARRIED_MADE.)
			let cf = 0;
			let cs = 0;
			let cu = 0;
			let cw = 0;
			let made = false;
			for (let j = j0; j < j1; j++) {
				const b = TK.bone[j]!;
				made = b >= CARRIED_MADE;
				const pb = (b & (CARRIED_MADE - 1)) * 14;
				const w = WEIGHT[j]!;
				const la = TK.local[j * 3]! * PF[pb]! * H;
				const lf = TK.local[j * 3 + 1]! * PF[pb + 1]! * H;
				const ls = TK.local[j * 3 + 2]! * PF[pb + 1]! * H;
				cf +=
					w *
					(PF[pb + 2]! +
						PF[pb + 5]! * la +
						PF[pb + 8]! * lf +
						PF[pb + 11]! * ls);
				cs +=
					w *
					(PF[pb + 3]! +
						PF[pb + 6]! * la +
						PF[pb + 9]! * lf +
						PF[pb + 12]! * ls);
				cu +=
					w *
					(PF[pb + 4]! +
						PF[pb + 7]! * la +
						PF[pb + 10]! * lf +
						PF[pb + 13]! * ls);
				cw += w;
			}
			cw = cw || 1;
			trunk[i * 3] = cf / cw + (made ? 0 : qf);
			trunk[i * 3 + 1] = cs / cw + (made ? 0 : qs);
			trunk[i * 3 + 2] = cu / cw + (made ? 0 : qu);
		}
	});
};

// ---- drawn ---------------------------------------------------------------------

// Where a point of him lands on the sprite, worked out once for the whole
// of him (see sculpt.ts lensOf): the camera's forward, right and up - each a
// constant and so much of each of f, s and u - then where the picture's
// middle is on the sprite (x, y), the lens and the sprite's pixel.
export type Lens = Float64Array;
export type MeshDraw = {
	// Where a point of him lands on the sprite (pixels) and how far it is
	// from the camera - by `lens`, if there is one: the same, quicker.
	see: (v: V3) => { x: number; y: number; depth: number };
	lens?: Lens;
	// The camera's right, down and toward it, in his frame.
	rt: V3;
	dn: V3;
	toward: V3;
	w: number;
	h: number;
	// What he is painted with at a point of him: the colour into `rgb`,
	// whether it is cloth, how much lighter or darker (a fold) - and which
	// part of him it is (its group, for what is drawn over his head).
	// `arm`: how much that point goes with his arm, not his body (0 - 1);
	// T: where it is moved by his trunk alone (see skinned).
	paint: (
		kind: number,
		Pf: number,
		Ps: number,
		Pu: number,
		arm: number,
		Tf: number,
		Ts: number,
		Tu: number,
	) => number;
	// Which kinds of face are never seen (his bare foot in his shoe), which
	// are cut away in places - and where (`keep` false: nothing of him
	// there, past the top of his shoe, say).
	hidden: readonly boolean[];
	cuts: readonly boolean[];
	keep: (
		kind: number,
		Pf: number,
		Ps: number,
		Pu: number,
		arm: number,
	) => boolean;
	// How much nearer the camera each kind of face is taken to be than it
	// is (feet): what he wears over him, over him wherever the two come close.
	lift: readonly number[];
	// Which kinds of face are his head's (and neck's), and where on his face
	// each point of them is, for `paint` - in faces.js's units, how much it
	// faces forward, how far round his head it is (see bake.py).
	faced: readonly boolean[];
	faceAt: Float32Array;
	ink: { r: number; g: number; b: number; cloth: boolean; tone?: number };
	// How far down his thighs his shorts come, and how loose at the hem
	// (see localFor): today's, if unsaid. His shoes' cut: mids, if unsaid.
	hem?: number;
	flare?: number;
	shoe?: ShoeShape;
};
// The light (as sculpt.ts's), and how it falls on him.
const LIGHT = (() => {
	const l = [-0.45, -0.7, 0.55];
	const n = Math.hypot(l[0]!, l[1]!, l[2]!);
	return [l[0]! / n, l[1]! / n, l[2]! / n] as const;
})();
const BACK_LIGHT = (() => {
	const l = [0.75, -0.45, -0.2];
	const n = Math.hypot(l[0]!, l[1]!, l[2]!);
	return [l[0]! / n, l[1]! / n, l[2]! / n] as const;
})();
const SHINE_AT = (() => {
	const l = [LIGHT[0], LIGHT[1], LIGHT[2] + 1];
	const n = Math.hypot(l[0]!, l[1]!, l[2]!);
	return [l[0]! / n, l[1]! / n, l[2]! / n] as const;
})();
// (The light, as drawMesh has it - for the card's drawing of him too.)
export const MESH_LIGHTS = { LIGHT, BACK_LIGHT, SHINE_AT } as const;
const SS = 2;
const BOX_HAIR = 1e-3;
let pos = new Float32Array(0);
let posT = new Float32Array(0);
let posP = new Float32Array(0);
let away = new Uint8Array(0);

let nrm = new Float32Array(0);
let scr = new Float32Array(0);
let zb = new Float32Array(0);
let tb = new Int32Array(0);
let wb = new Float32Array(0);
// Each point of him as posed (`pos`; `posT` as his trunk alone carries
// it - see skinned), where it lands on the sprite at SS times its pixels
// and how far from the camera (`scr`), his normal there in the camera's
// frame (`nrm`) - and which of his faces are turned away (`away`). Held
// here until the next of him: drawn here (see drawMesh), or on the card
// (see sculptGl.ts). Drawn in what he wears (`wear`, see WEAR - on the
// card): of every face of the mesh, those not worn so turned away, his
// uniform's cloth never (seen from either side); each point painted where
// `posP` has it (see skinned paintAt).
export type MeshPoints = {
	pos: Float32Array;
	posT: Float32Array;
	posP: Float32Array;
	nrm: Float32Array;
	scr: Float32Array;
	away: Uint8Array;
};
export const MESH_SS = SS;
export const meshPoints = (
	bones: Posed[],
	H: number,
	m: Pick<
		MeshDraw,
		"see" | "lens" | "rt" | "dn" | "toward" | "hem" | "flare" | "shoe"
	> & { wear?: number; outfit?: number },
): MeshPoints => {
	const me = meshOf();
	// (Or an official's or a coach's outfit made as cloth - see wearOf: of
	// every face of the mesh, those Mesh.staff has shown in it - or his
	// street clothes, those shown in them: see streetIn.)
	const street = m.outfit !== undefined ? streetIn(me, m.outfit) : undefined;
	const shown =
		m.outfit !== undefined && inStaffWear(m.outfit)
			? me.staff?.[m.outfit - 2]?.shown
			: street?.shown;
	const worn = shown ? WEAR.staff : m.wear;
	const cloth = worn === WEAR.uniform || shown !== undefined;
	const n = street
		? street.upTo
		: shown
			? me.streetFrom
			: cloth
				? me.teeFrom
				: me.nBare;
	if (pos.length < n * 3) {
		pos = new Float32Array(n * 3);
		posT = new Float32Array(n * 3);
		posP = new Float32Array(n * 3);
		nrm = new Float32Array(n * 3);
		scr = new Float32Array(n * 3);
	}
	skinned(
		bones,
		H,
		pos,
		posT,
		m.hem,
		m.flare,
		cloth,
		m.shoe,
		cloth ? posP : undefined,
		shown !== undefined,
		n,
	);
	// Normals, from his faces as they are now.
	nrm.fill(0, 0, n * 3);
	const T = worn === undefined ? me.tris : me.all.tris;
	const nt = T.length / 3;
	if (away.length < nt) {
		away = new Uint8Array(nt);
	}
	// (Each buffer as a constant of its own here: read in the loops below,
	// thousands of times a picture.)
	const POS = pos;
	const NRM = nrm;
	const SCR = scr;
	const AWAY = away;
	const WORN = me.wear;
	for (let t = 0; t < nt; t++) {
		// (Not in what he wears: not drawn.)
		const wt = worn === undefined ? WEAR.always : WORN[t]!;
		if (
			shown ? !shown[t] : wt !== WEAR.always && wt !== worn && wt !== WEAR.untee
		) {
			AWAY[t] = 1;
			continue;
		}
		const a = T[t * 3]!;
		const b = T[t * 3 + 1]!;
		const c = T[t * 3 + 2]!;
		const ux = POS[b * 3]! - POS[a * 3]!;
		const uy = POS[b * 3 + 1]! - POS[a * 3 + 1]!;
		const uz = POS[b * 3 + 2]! - POS[a * 3 + 2]!;
		const vx = POS[c * 3]! - POS[a * 3]!;
		const vy = POS[c * 3 + 1]! - POS[a * 3 + 1]!;
		const vz = POS[c * 3 + 2]! - POS[a * 3 + 2]!;
		const nx = uy * vz - uz * vy;
		const ny = uz * vx - ux * vz;
		const nz = ux * vy - uy * vx;
		NRM[a * 3] = NRM[a * 3]! + nx;
		NRM[a * 3 + 1] = NRM[a * 3 + 1]! + ny;
		NRM[a * 3 + 2] = NRM[a * 3 + 2]! + nz;
		NRM[b * 3] = NRM[b * 3]! + nx;
		NRM[b * 3 + 1] = NRM[b * 3 + 1]! + ny;
		NRM[b * 3 + 2] = NRM[b * 3 + 2]! + nz;
		NRM[c * 3] = NRM[c * 3]! + nx;
		NRM[c * 3 + 1] = NRM[c * 3 + 1]! + ny;
		NRM[c * 3 + 2] = NRM[c * 3 + 2]! + nz;
		// (Turned away from the camera, the face itself - not its corners'
		// normals, which a fold of him can turn: behind the rest of him.)
		const tw = nx * m.toward.f + ny * m.toward.s + nz * m.toward.u;
		AWAY[t] =
			wt !== WEAR.uniform &&
			wt !== WEAR.staff &&
			tw < -0.15 * Math.sqrt(nx * nx + ny * ny + nz * nz)
				? 1
				: 0;
	}
	// Onto the sprite (at SS times its pixels), and the normals into the
	// camera's frame.
	const L = m.lens;
	for (let i = 0; i < n; i++) {
		const pf = POS[i * 3]!;
		const ps = POS[i * 3 + 1]!;
		const pu = POS[i * 3 + 2]!;
		if (L) {
			const depth = Math.max(0.5, L[0]! + L[1]! * pf + L[2]! * ps + L[3]! * pu);
			const k = L[14]! / depth / L[15]!;
			SCR[i * 3] =
				(L[12]! / L[15]! + (L[4]! + L[5]! * pf + L[6]! * ps + L[7]! * pu) * k) *
				SS;
			SCR[i * 3 + 1] =
				(L[13]! / L[15]! -
					(L[8]! + L[9]! * pf + L[10]! * ps + L[11]! * pu) * k) *
				SS;
			SCR[i * 3 + 2] = depth;
		} else {
			const p = m.see(v3(pf, ps, pu));
			SCR[i * 3] = p.x * SS;
			SCR[i * 3 + 1] = p.y * SS;
			SCR[i * 3 + 2] = p.depth;
		}
		const nf = NRM[i * 3]!;
		const ns = NRM[i * 3 + 1]!;
		const nu = NRM[i * 3 + 2]!;
		const x = nf * m.rt.f + ns * m.rt.s + nu * m.rt.u;
		const y = nf * m.dn.f + ns * m.dn.s + nu * m.dn.u;
		const zz = nf * m.toward.f + ns * m.toward.s + nu * m.toward.u;
		const l = Math.sqrt(x * x + y * y + zz * zz) || 1;
		NRM[i * 3] = x / l;
		NRM[i * 3 + 1] = y / l;
		NRM[i * 3 + 2] = zz / l;
	}
	return { pos, posT, posP: cloth ? posP : pos, nrm, scr, away };
};
// Him drawn into the sheet `d` (w x h, RGBA): `z` takes how far each pixel
// of him is from the camera (Infinity where he isn't), `owner` its group.
export const drawMesh = (
	bones: Posed[],
	H: number,
	m: MeshDraw,
	d: Uint8ClampedArray,
	z: Float32Array,
	owner?: Int8Array,
): { x0: number; y0: number; x1: number; y1: number } => {
	const me = meshOf();
	const T = me.tris;
	const nt = T.length / 3;
	const {
		pos: POS,
		posT: POST,
		nrm: NRM,
		scr: SCR,
		away: AWAY,
	} = meshPoints(bones, H, m);
	const W2 = m.w * SS;
	const H2 = m.h * SS;
	if (zb.length < W2 * H2) {
		zb = new Float32Array(W2 * H2);
		tb = new Int32Array(W2 * H2);
		wb = new Float32Array(W2 * H2 * 2);
	}
	const ZB = zb;
	const TB = tb;
	const WB = wb;
	ZB.fill(Infinity, 0, W2 * H2);
	// First where he is - the face of him nearest the camera at each pixel,
	// and where on it - then each of those painted and lit, once.
	// (What is read for every face held here, not looked up each time; and
	// the box round all that is drawn kept, for going down to the sprite's
	// pixels - nothing of him outside it.)
	const KIND = me.kind;
	const HIDDEN = m.hidden;
	const CUTS = m.cuts;
	const LIFT = m.lift;
	let sx0 = W2;
	let sy0 = H2;
	let sx1 = -1;
	let sy1 = -1;
	for (let t = 0; t < nt; t++) {
		if (AWAY[t]) {
			continue;
		}
		const kind = KIND[t]!;
		if (HIDDEN[kind]) {
			continue;
		}
		const a = T[t * 3]!;
		const b = T[t * 3 + 1]!;
		const c = T[t * 3 + 2]!;
		const ax = SCR[a * 3]!;
		const ay = SCR[a * 3 + 1]!;
		const bx = SCR[b * 3]!;
		const by = SCR[b * 3 + 1]!;
		const cx = SCR[c * 3]!;
		const cy = SCR[c * 3 + 1]!;
		// (Each of these as the plain sums they were: the same to the last
		// bit, worked out once a face or a row rather than at every pixel.)
		const A0 = by - cy;
		const B0 = cx - bx;
		const A1 = cy - ay;
		const B1 = ax - cx;
		const den = A0 * B1 + B0 * (ay - cy);
		if (Math.abs(den) < 1e-9) {
			continue;
		}
		let lox = ax < bx ? ax : bx;
		let hix = ax > bx ? ax : bx;
		let loy = ay < by ? ay : by;
		let hiy = ay > by ? ay : by;
		if (cx < lox) {
			lox = cx;
		}
		if (cx > hix) {
			hix = cx;
		}
		if (cy < loy) {
			loy = cy;
		}
		if (cy > hiy) {
			hiy = cy;
		}
		// (Only the pixels whose middles are inside its box, give or take a
		// hair: no pixel further out than that is ever inside it.)
		const x0 = Math.max(0, Math.ceil(lox - 0.5 - BOX_HAIR));
		const x1 = Math.min(W2 - 1, Math.floor(hix - 0.5 + BOX_HAIR));
		const y0 = Math.max(0, Math.ceil(loy - 0.5 - BOX_HAIR));
		const y1 = Math.min(H2 - 1, Math.floor(hiy - 0.5 + BOX_HAIR));
		if (x0 > x1 || y0 > y1) {
			continue;
		}
		if (x0 < sx0) {
			sx0 = x0;
		}
		if (x1 > sx1) {
			sx1 = x1;
		}
		if (y0 < sy0) {
			sy0 = y0;
		}
		if (y1 > sy1) {
			sy1 = y1;
		}
		const cuts = CUTS[kind];
		const lift = LIFT[kind]!;
		const az = SCR[a * 3 + 2]! - lift;
		const bz = SCR[b * 3 + 2]! - lift;
		const cz = SCR[c * 3 + 2]! - lift;
		const id = 1 / den;
		for (let y = y0; y <= y1; y++) {
			const py = y + 0.5;
			const dy = py - cy;
			const r0 = B0 * dy;
			const r1 = B1 * dy;
			const row = y * W2;
			for (let x = x0; x <= x1; x++) {
				const dx = x + 0.5 - cx;
				const w0 = (A0 * dx + r0) * id;
				if (w0 < 0) {
					continue;
				}
				const w1 = (A1 * dx + r1) * id;
				const w2 = 1 - w0 - w1;
				if (w1 < 0 || w2 < 0) {
					continue;
				}
				const dz = w0 * az + w1 * bz + w2 * cz;
				const o = row + x;
				if (dz >= ZB[o]!) {
					continue;
				}
				if (cuts) {
					// (Cut away there - past the top of his shoe, say: what is
					// behind it shows.)
					const Pf = w0 * POS[a * 3]! + w1 * POS[b * 3]! + w2 * POS[c * 3]!;
					const Ps =
						w0 * POS[a * 3 + 1]! + w1 * POS[b * 3 + 1]! + w2 * POS[c * 3 + 1]!;
					const Pu =
						w0 * POS[a * 3 + 2]! + w1 * POS[b * 3 + 2]! + w2 * POS[c * 3 + 2]!;
					const arm =
						(w0 * me.arm[a]! + w1 * me.arm[b]! + w2 * me.arm[c]!) / 255;
					if (!m.keep(kind, Pf, Ps, Pu, arm)) {
						continue;
					}
				}
				ZB[o] = dz;
				TB[o] = t;
				WB[o * 2] = w0;
				WB[o * 2 + 1] = w1;
			}
		}
	}
	const ink = m.ink;
	// A point of him, painted and lit - once for each of the sprite's own
	// pixels, where the nearest of its SS x SS samples is (his edges as
	// smooth as SS x SS, the painting and the light a pixel at a time).
	const shaded = new Float64Array(3);
	let shadedGroup = -1;
	const shadeAt = (o: number) => {
		const t = TB[o]!;
		const a = T[t * 3]!;
		const b = T[t * 3 + 1]!;
		const c = T[t * 3 + 2]!;
		const w0 = WB[o * 2]!;
		const w1 = WB[o * 2 + 1]!;
		const w2 = 1 - w0 - w1;
		const kind = me.kind[t]!;
		// The point of him there, painted and lit.
		const Pf = w0 * POS[a * 3]! + w1 * POS[b * 3]! + w2 * POS[c * 3]!;
		const Ps =
			w0 * POS[a * 3 + 1]! + w1 * POS[b * 3 + 1]! + w2 * POS[c * 3 + 1]!;
		const Pu =
			w0 * POS[a * 3 + 2]! + w1 * POS[b * 3 + 2]! + w2 * POS[c * 3 + 2]!;
		const arm = (w0 * me.arm[a]! + w1 * me.arm[b]! + w2 * me.arm[c]!) / 255;
		if (m.faced[kind]) {
			const fa = me.face;
			const fo = m.faceAt;
			for (let j = 0; j < 4; j++) {
				fo[j] =
					(w0 * fa[a * 4 + j]! + w1 * fa[b * 4 + j]! + w2 * fa[c * 4 + j]!) /
					(j < 2 ? 8 : 1000);
			}
		}
		const Tf = w0 * POST[a * 3]! + w1 * POST[b * 3]! + w2 * POST[c * 3]!;
		const Ts =
			w0 * POST[a * 3 + 1]! + w1 * POST[b * 3 + 1]! + w2 * POST[c * 3 + 1]!;
		const Tu =
			w0 * POST[a * 3 + 2]! + w1 * POST[b * 3 + 2]! + w2 * POST[c * 3 + 2]!;
		ink.tone = 0;
		// (`paint` says which part of him it is: for what is drawn over his
		// head - see sculpt.ts.)
		shadedGroup = m.paint(kind, Pf, Ps, Pu, arm, Tf, Ts, Tu);
		let sx = w0 * NRM[a * 3]! + w1 * NRM[b * 3]! + w2 * NRM[c * 3]!;
		let sy = w0 * NRM[a * 3 + 1]! + w1 * NRM[b * 3 + 1]! + w2 * NRM[c * 3 + 1]!;
		let sz = w0 * NRM[a * 3 + 2]! + w1 * NRM[b * 3 + 2]! + w2 * NRM[c * 3 + 2]!;
		const nl = Math.sqrt(sx * sx + sy * sy + sz * sz) || 1;
		sx /= nl;
		sy /= nl;
		sz /= nl;
		const cloth = ink.cloth;
		const lam = sx * LIGHT[0] + sy * LIGHT[1] + sz * LIGHT[2];
		const key = cloth ? Math.max(0, lam) : Math.max(0, (lam + 0.32) / 1.32);
		const amb = 0.34 + 0.22 * (0.5 - 0.5 * sy);
		const k = (amb + 0.66 * key) * (1 + (ink.tone ?? 0));
		const shade1 = 1 - key;
		let r = ink.r * k;
		let g = ink.g * k * (cloth ? 1 : 1 - 0.06 * shade1);
		let bb = ink.b * k * (cloth ? 1 : 1 - 0.1 * shade1);
		const e3 = Math.min(
			1,
			Math.max(
				0,
				(sx * BACK_LIGHT[0] + sy * BACK_LIGHT[1] + sz * BACK_LIGHT[2] - 0.55) /
					0.4,
			),
		);
		let lift = e3 * e3 * (3 - 2 * e3) * shade1 * (cloth ? 0.11 : 0.15);
		const h0 = sx * SHINE_AT[0] + sy * SHINE_AT[1] + sz * SHINE_AT[2];
		if (h0 > 0) {
			lift += Math.pow(h0, cloth ? 6 : 18) * (cloth ? 0.05 : 0.2);
		}
		if (lift > 0) {
			const l = Math.min(1, lift);
			r += (255 - r) * l;
			g += (255 - g) * l;
			bb += (255 - bb) * l;
		}
		shaded[0] = r;
		shaded[1] = g;
		shaded[2] = bb;
	};
	// Down to the sprite's own pixels: each the share of its SS x SS that he
	// covers, the nearest of them its depth.
	let bx0 = m.w;
	let by0 = m.h;
	let bx1 = -1;
	let by1 = -1;
	const inv = 1 / (SS * SS);
	const yTo = Math.min(m.h - 1, Math.floor(sy1 / SS));
	const xFrom = Math.floor(sx0 / SS);
	const xTo = Math.min(m.w - 1, Math.floor(sx1 / SS));
	for (let y = Math.floor(sy0 / SS); y <= yTo; y++) {
		for (let x = xFrom; x <= xTo; x++) {
			let cov = 0;
			let near = Infinity;
			let at = -1;
			for (let j = 0; j < SS; j++) {
				for (let i = 0; i < SS; i++) {
					const o = (y * SS + j) * W2 + x * SS + i;
					const zz = ZB[o]!;
					if (zz === Infinity) {
						continue;
					}
					cov++;
					if (zz < near) {
						near = zz;
						at = o;
					}
				}
			}
			if (cov === 0) {
				continue;
			}
			shadeAt(at);
			const grp = shadedGroup;
			const q = y * m.w + x;
			const o4 = q * 4;
			d[o4] = shaded[0]!;
			d[o4 + 1] = shaded[1]!;
			d[o4 + 2] = shaded[2]!;
			d[o4 + 3] = 255 * cov * inv;
			z[q] = near;
			if (owner) {
				owner[q] = grp;
			}
			if (x < bx0) {
				bx0 = x;
			}
			if (x > bx1) {
				bx1 = x;
			}
			if (y < by0) {
				by0 = y;
			}
			if (y > by1) {
				by1 = y;
			}
		}
	}
	return { x0: bx0, y0: by0, x1: bx1, y1: by1 };
};
