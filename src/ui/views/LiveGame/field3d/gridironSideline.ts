import type { FarMan } from "../court3d/gpu/farMen.ts";
import type { Look } from "../court3d/dress.ts";
import { rgbOf } from "../court3d/colors.ts";
import type { Body } from "../court3d/poses.ts";
import { dress, inCloth } from "../court3d/crewWho.ts";
import { makeCourtRng } from "../courtRng.ts";
import { gridironState } from "./gridiron.ts";
import type { ChainMan } from "./chains.ts";
import { BLAZERS, CAPS, type FieldKit, SHIRTS } from "./kit.ts";
import type { FieldMoment } from "./evaluate.ts";
import { cameraUpAt, type Photographer, photographersAt } from "./media.ts";
import { loopRate, type Move, moveKind } from "./poses.ts";
import { type FieldPlayerState, liftOfMan } from "./sprite.ts";

// THE SIDELINES ON THE COURT'S ENGINE: everybody not in the play - the backups
// and the unit resting on the benches, the coaches, the staff (see
// sideline.ts) - told to it as those far off (see court3d/gpu/farMen.ts): a
// hundred men and more, each a picture of himself till the camera is near him.

export type Dressed = { body: Body; look: Look };
type Clothes = Pick<Look, "kit" | "gear" | "outfit" | "champCap">;

// WHAT A COACH WEARS, or one of the staff: his team's color, or black or gray -
// a quarter-zip, a coach's; a polo, the staff's, most of them - khakis or dark
// trousers, and a cap in the team's colors.
const DARK = "#1c1d22";
const KHAKI = "#b3a07e";
export const sidelineDress = (
	kit: FieldKit,
	seed: string,
	coach: boolean,
): Clothes => {
	const r = makeCourtRng(`${coach ? "coach" : "staff"}|${seed}`);
	const k = r();
	const top = k < 0.6 ? kit.helmet : k < 0.85 ? DARK : "#c9ccd1";
	const zip = coach || r() < 0.3;
	const trim = kit.helmetStripe ?? kit.collar;
	return {
		...inCloth(
			dress(
				top,
				r() < (coach ? 0.45 : 0.7) ? KHAKI : DARK,
				zip
					? { sleeves: "long", trousers: true, cloth: "quarterZip" }
					: { sleeves: "short", trousers: true },
				r() < 0.5 ? "#141416" : "#e9e9e6",
				trim,
			),
		),
		champCap: cap(kit.helmet, trim),
	};
};
// A cap, his crown one color and its trim another.
export const cap = (
	crown: string,
	trim: string,
): NonNullable<Look["champCap"]> => {
	const c = rgbOf(crown);
	return { crown: c, panel: c, trim: rgbOf(trim) };
};
// An official's: black, its piping white - the referee's the other way round.
export const officialCap = (referee: boolean) =>
	referee ? cap("#f2f2ef", "#16161a") : cap("#16161a", "#f2f2ef");

// THE CHAIN CREW: a white shirt under a bright vest - the man with the box in
// red - black trousers, a black cap.
export const chainDress = (c: ChainMan): Clothes => {
	const worn = dress(
		c === "box" ? "#c4202b" : "#f4581c",
		DARK,
		{ sleeves: "long", trousers: true, plain: true },
		"#141416",
	);
	return {
		...worn,
		outfit: {
			...worn.outfit,
			street: { top: "vest", bottom: "jeans", bottomStyle: "chinos" },
			under: "#f2f2ef",
		},
		champCap: cap("#16161a", "#16161a"),
	};
};

// THE PEOPLE WHO SHOW IT: a man at a TV camera, in black; a photographer, in a
// dark shirt under the press's vest; and the sideline reporter, in a jacket,
// her microphone in her hand.
export const tvDress = (seed: string): Clothes => {
	const r = makeCourtRng(`tv|${seed}`);
	return {
		...inCloth(
			dress("#202125", r() < 0.7 ? DARK : KHAKI, {
				sleeves: "short",
				trousers: true,
			}),
		),
		champCap: cap("#16161a", "#2b2c31"),
	};
};
// (Each with his camera up at his eye while there is something to shoot, and in
// both hands at his chest between - on his way from the one to the other,
// some of each.)
export const pressMen = (
	men: Photographer[],
	m: FieldMoment,
): FieldPlayerState[] =>
	photographersAt(men, m).map((st, k) => {
		const up = cameraUpAt(men[k]!, m);
		const rest = { move: "holdPole" as const, phase: 0 };
		return {
			...st,
			arms: up > 0 ? { move: "shoot" as const, phase: 0 } : rest,
			...(up > 0 && up < 1
				? { from: { move: st.move, phase: 0, arms: rest, w: 1 - up } }
				: {}),
		};
	});
const PRESS = "#2456a8";
export const photographerDress = (seed: string): Clothes => {
	const r = makeCourtRng(`photographer|${seed}`);
	const pick = (from: string[]) => from[Math.floor(r() * from.length)]!;
	const shirt = pick(SHIRTS);
	const worn = dress(PRESS, pick([DARK, KHAKI, "#34405a"]), {
		sleeves: "long",
		trousers: true,
		plain: true,
	});
	const hat = pick(CAPS);
	return {
		...worn,
		outfit: {
			...worn.outfit,
			street: { top: "vest", bottom: "jeans", bottomStyle: "chinos" },
			under: shirt,
		},
		champCap: cap(hat, hat),
	};
};
export const reporterDress = (seed: string): Clothes => {
	const r = makeCourtRng(`reporter|${seed}`);
	const worn = dress(BLAZERS[Math.floor(r() * BLAZERS.length)]!, DARK, {
		sleeves: "long",
		trousers: true,
		plain: true,
		mic: true,
	});
	return {
		...worn,
		outfit: {
			...worn.outfit,
			street: { top: "bomber", bottom: "jeans", bottomStyle: "chinos" },
		},
	};
};

// How long a picture of him is good for (ms of the game's): stood or sat there,
// till he turns or is at something else; clapping, jumping, on his way
// somewhere, so many of them a second.
const LOOP_PICTURES = 8;
const ACT_MS = 80;
const STRIDE_MS = 70;
const BLEND_MS = 60;
const goodAt = (move: Move): number => {
	const kind = moveKind(move);
	if (kind === "still") {
		return Infinity;
	}
	return kind === "loop"
		? 1000 / (Math.max(0.2, loopRate(move)) * LOOP_PICTURES)
		: kind === "cycle"
			? STRIDE_MS
			: ACT_MS;
};
const goodFor = (st: FieldPlayerState): number =>
	st.from
		? BLEND_MS
		: Math.min(goodAt(st.move), st.arms ? goodAt(st.arms.move) : Infinity);
// As high as he is sat on a bench, of all he is stood.
const SAT_TALL = 0.74;

// Those of a moment's `men` who are not in the play (`inIt`), each in what `who`
// has him in - nobody `who` has nothing for yet.
export const sidelineMen = (
	men: readonly FieldPlayerState[],
	inIt: (id: number) => boolean,
	who: (st: FieldPlayerState) => Dressed | undefined,
): FarMan[] => {
	const out: FarMan[] = [];
	for (const st of men) {
		const as = inIt(st.id) ? undefined : who(st);
		if (!as) {
			continue;
		}
		const { body, look } = as;
		const sat = st.move === "sit";
		const good = goodFor(st);
		out.push({
			pid: st.id,
			x: st.x,
			y: st.y,
			z: good === Infinity ? st.z : liftOfMan(st),
			yaw: st.faces ?? st.yaw,
			tall: body.H * (sat ? SAT_TALL : 1),
			at: `${st.move}|${st.arms?.move ?? ""}|${st.mirrored ? 1 : 0}|${st.bare ? 1 : 0}`,
			good,
			like: `${st.team}|${st.id >= 0 ? "player" : "staff"}|${sat ? 1 : 0}|${st.bare ? 1 : 0}`,
			body,
			look,
			st: () => gridironState(st, body),
		});
	}
	return out;
};
