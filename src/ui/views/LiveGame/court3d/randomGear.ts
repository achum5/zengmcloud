// GEAR AT RANDOM, AS A PLAYER COULD REALLY HAVE IT ON (Customize Player's
// Random button). Not each piece drawn out of a hat: he is dressed as the
// game dresses somebody else his age, on his team, that season (figure.ts
// gearFor) - each piece as often as it was really worn then, together as it
// was worn, in his team's colors - and that is picked for him, piece by
// piece. His shoes are of a maker the league wore, as many with each as were
// (common/realShoes.ts) - or his own maker's, where that is known.

import {
	CALF_SLEEVES_FROM,
	gearTrait,
	nearestSock,
	sockStripeShare,
} from "./gearEra.ts";
import {
	type Gear,
	gearFor,
	hemFor,
	kitsFor,
	type TeamDress,
} from "./figure.ts";
import { leftyOf } from "./lefty.ts";
import { nearestLength } from "./shortsEra.ts";
import type { Hurt, HurtPart } from "../../../../common/hurtGear.ts";
import {
	GEAR_BLACK,
	GEAR_WHITE,
	type GearColor,
	type GearShoe,
	type Hand,
	type KneeStyle,
	type PlayerGear,
	type TightsLength,
} from "../../../../common/playerGear.ts";
import {
	commonShoeFor,
	readShoe,
	type RealShoes,
} from "../../../../common/realShoes.ts";

// One of so many, as many in each, from a number 0 - 1.
const oneOf = <T>(all: readonly (readonly [T, number])[], at: number): T => {
	let left = at * all.reduce((sum, [, n]) => sum + n, 0);
	for (const [x, n] of all) {
		left -= n;
		if (left < 0) {
			return x;
		}
	}
	return all.at(-1)![0];
};

// Something on for an old injury - tape round two fingers, an ankle brace, a
// sleeve on a calf: on about one player in four, the commonest injuries'
// most.
const TAPED_UP = 0.25;
const OLD_HURTS: readonly (readonly [HurtPart, number])[] = [
	["hand", 5],
	["ankle", 4],
	["knee", 3],
	["calf", 3],
	["wrist", 2],
	["thigh", 1],
	["elbow", 1],
];

// The lengths of tights and the kinds of knee sleeve, which the game leaves at
// the plainest (see common/playerGear.ts).
const TIGHTS: readonly (readonly [TightsLength, number])[] = [
	["full", 6],
	["three", 3],
	["knee", 1],
];
const kneesOf = (season: number): readonly (readonly [KneeStyle, number])[] =>
	season < 1990
		? [["pad", 1]]
		: season < 2009
			? [
					["sleeve", 3],
					["brace", 1],
				]
			: [
					["sleeve", 5],
					["padded", 5],
					["brace", 1],
				];

// A color as it is picked: his team's, where it is one of those - so that it
// follows him - or itself.
const pickOf = (
	hex: string,
	colors: readonly [string, string, string],
): GearColor => {
	const c = hex.toLowerCase();
	if (c === GEAR_BLACK) {
		return "black";
	}
	if (c === GEAR_WHITE || c === "#f4f4f4" || c === "#ffffff") {
		return "white";
	}
	const team = colors.findIndex((x) => x.toLowerCase() === c);
	return team >= 0
		? (["team1", "team2", "team3"] as const)[team]!
		: (c as GearColor);
};

export const randomGear = (
	// (Which one: another number, other gear.)
	roll: number,
	{
		pid,
		dress,
		colors,
		season,
		age,
		hand,
		real,
		shoes,
		maker,
	}: {
		pid: number;
		dress: TeamDress | undefined;
		colors: readonly [string, string, string];
		season: number;
		age?: number;
		// The hand picked for him: kept.
		hand?: Hand;
		// What the real man wore, under what is picked.
		real?: PlayerGear;
		// The real shoes there are, and whose he is known to wear (their brand).
		shoes: Pick<RealShoes, "list" | "common">;
		maker?: string;
	},
): PlayerGear => {
	const his = hand ?? real?.hand;
	const shoot = leftyOf(pid, his) ? "L" : "R";
	const old: Hurt[] =
		gearTrait(roll, "random-hurt") < TAPED_UP
			? [
					{
						part: oneOf(OLD_HURTS, gearTrait(roll, "random-hurt-part")),
						n: 0,
						games: 30,
						ago: 0,
					},
				]
			: [];
	const [road, home] = kitsFor(dress, dress);
	const wears = (kit: typeof home): Gear =>
		gearFor(roll, kit, {
			colors,
			season,
			age,
			hurt: old,
			real: { hand: shoot },
		});
	const gear = wears(home);

	const out: PlayerGear = hand ? { hand } : {};

	// (Of no color of their own: his gear's, whatever his team wears.)
	out.sleeve = gear.sleeve
		? {
				arm:
					gear.sleeve.arms === "RL"
						? "both"
						: gear.sleeve.arms === shoot
							? "shoot"
							: "other",
				length: gear.sleeve.elbow ? "forearm" : "full",
			}
		: null;
	out.wrist = gear.wrist ? { arms: gear.wrist.arms } : null;
	const length = oneOf(TIGHTS, gearTrait(roll, "random-tights"));
	out.tights = gear.tights
		? {
				legs: gear.tights.legs,
				...(length === "full" ? {} : { length }),
			}
		: null;
	const style = oneOf(kneesOf(season), gearTrait(roll, "random-knee"));
	out.knee = gear.knee
		? {
				legs: gear.knee.legs,
				...(style === "sleeve" ? {} : { style }),
			}
		: null;
	out.tee = gear.tee ? pickOf(gear.tee, colors) : null;
	// (What he wears only for an injury: none of it is left as it is, for the
	// day he has one - unless the real man wore it.)
	if (gear.calf && season >= CALF_SLEEVES_FROM) {
		out.calf = { legs: gear.calf.legs };
	} else if (real?.calf) {
		out.calf = null;
	}
	if (gear.elbow) {
		out.elbow = { arms: gear.elbow.arms };
	} else if (real?.elbow) {
		out.elbow = null;
	}
	if (gear.ankle) {
		out.ankle = { legs: gear.ankle.legs };
	} else if (real?.ankle) {
		out.ankle = null;
	}
	if (gear.tape) {
		out.tape = { hands: gear.tape.hands, fingers: gear.tape.fingers };
	} else if (real?.tape) {
		out.tape = null;
	}

	out.sockTop = nearestSock(gear.sockTop);
	if (gear.sockStripes) {
		out.sockStripes = { n: gear.sockStripes.length === 3 ? 3 : 2 };
	} else if (sockStripeShare(season) > 0 || real?.sockStripes) {
		out.sockStripes = null;
	}
	out.shorts = nearestLength(hemFor(roll, { season }));

	// HIS SHOES: at home, and on the road in the same ones - in other colors, if
	// they would be with that uniform.
	const art = commonShoeFor(shoes, roll, season, maker);
	const made = art === undefined ? undefined : readShoe(art);
	const pair = (g: Gear): GearShoe => ({
		color: pickOf(made?.colors?.color ?? g.shoe, colors),
		sole: pickOf(made?.colors?.sole ?? g.sole, colors),
		stripe: pickOf(made?.colors?.stripe ?? g.accent ?? GEAR_WHITE, colors),
		...(art === undefined ? {} : { art }),
	});
	out.shoe = pair(gear);
	const away = pair(wears(road));
	if (
		away.color !== out.shoe.color ||
		away.sole !== out.shoe.sole ||
		away.stripe !== out.shoe.stripe
	) {
		out.shoeRoad = away;
	}
	if (!made?.cut) {
		out.cut = gear.cut ?? "mid";
	}
	return out;
};
