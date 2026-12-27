import type { FarMan } from "../court3d/gpu/farMen.ts";
import { type Look, rgbOf } from "../court3d/figure.ts";
import type { Body } from "../court3d/poses.ts";
import { dress, inCloth } from "../court3d/crew.ts";
import { makeCourtRng } from "../courtRng.ts";
import { gridironState } from "./gridiron.ts";
import type { ChainMan } from "./chains.ts";
import type { FieldKit } from "./kit.ts";
import { loopRate, moveKind } from "./poses.ts";
import { type FieldPlayerState, liftOfMan } from "./sprite.ts";

// THE SIDELINES ON THE COURT'S ENGINE: everybody not in the play - the backups
// and the unit resting on the benches, the coaches, the staff (see
// sideline.ts) - told to it as those far off (see court3d/gpu/farMen.ts): a
// hundred men and more, each a picture of himself till the camera is near him.

export type Dressed = { body: Body; look: Look };

// WHAT A COACH WEARS, or one of the staff: his team's color, or black or gray -
// a quarter-zip, a coach's; a polo, the staff's, most of them - khakis or dark
// trousers, and a cap in the team's colors.
const DARK = "#1c1d22";
const KHAKI = "#b3a07e";
export const sidelineDress = (
	kit: FieldKit,
	seed: string,
	coach: boolean,
): Pick<Look, "kit" | "gear" | "outfit" | "champCap"> => {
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
export const chainDress = (
	c: ChainMan,
): Pick<Look, "kit" | "gear" | "outfit" | "champCap"> => {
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

// How long a picture of him is good for (ms of the game's): stood or sat there,
// till he turns or is at something else; clapping, jumping, on his way
// somewhere, so many of them a second.
const LOOP_PICTURES = 8;
const ACT_MS = 80;
const STRIDE_MS = 70;
const BLEND_MS = 60;
const goodFor = (st: FieldPlayerState): number => {
	if (st.from || st.arms) {
		return BLEND_MS;
	}
	const kind = moveKind(st.move);
	if (kind === "still") {
		return Infinity;
	}
	return kind === "loop"
		? 1000 / (Math.max(0.2, loopRate(st.move)) * LOOP_PICTURES)
		: kind === "cycle"
			? STRIDE_MS
			: ACT_MS;
};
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
			at: `${st.move}|${st.mirrored ? 1 : 0}|${st.bare ? 1 : 0}`,
			good,
			like: `${st.team}|${st.id >= 0 ? "player" : "staff"}|${sat ? 1 : 0}|${st.bare ? 1 : 0}`,
			body,
			look,
			st: () => gridironState(st, body),
		});
	}
	return out;
};
