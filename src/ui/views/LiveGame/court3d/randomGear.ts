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
	gearColorOf,
	gearFor,
	hemFor,
	kitsFor,
	type TeamDress,
} from "./figure.ts";
import { leftyOf } from "./lefty.ts";
import { pickOf, sameShoe, sleeveArm } from "./ownGear.ts";
import { nearestLength } from "./shortsEra.ts";
import type { Hurt, HurtPart } from "../../../../common/hurtGear.ts";
import {
	GEAR_WHITE,
	type GearShoe,
	type Hand,
	type KneeStyle,
	type PlayerGear,
	type TightsLength,
	UNIFORM,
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
		// What the real man wore: his hand, the one thing of it that stays.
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

	// (What he doesn't wear is left out: put on for an injury alone.)
	const out: PlayerGear = { whole: true, ...(hand ? { hand } : {}) };

	// (Of no color of their own: his gear's, whatever his team wears.)
	if (gear.sleeve) {
		out.sleeve = {
			arm: sleeveArm(gear.sleeve.arms, shoot),
			length: gear.sleeve.elbow ? "forearm" : "full",
		};
	}
	if (gear.wrist) {
		out.wrist = { arms: gear.wrist.arms };
	}
	if (gear.tights) {
		const length = oneOf(TIGHTS, gearTrait(roll, "random-tights"));
		out.tights = {
			legs: gear.tights.legs,
			...(length === "full" ? {} : { length }),
		};
	}
	if (gear.knee) {
		const style = oneOf(kneesOf(season), gearTrait(roll, "random-knee"));
		out.knee = {
			legs: gear.knee.legs,
			...(style === "sleeve" ? {} : { style }),
		};
	}
	if (gear.tee) {
		out.tee =
			gear.tee === gearColorOf(roll, home, season)
				? UNIFORM
				: pickOf(gear.tee, colors);
	}
	if (gear.calf && season >= CALF_SLEEVES_FROM) {
		out.calf = { legs: gear.calf.legs };
	}
	if (gear.elbow) {
		out.elbow = { arms: gear.elbow.arms };
	}
	if (gear.ankle) {
		out.ankle = { legs: gear.ankle.legs };
	}
	if (gear.tape) {
		out.tape = { hands: gear.tape.hands, fingers: gear.tape.fingers };
	}

	out.sockTop = nearestSock(gear.sockTop);
	if (gear.sockStripes) {
		out.sockStripes = { n: gear.sockStripes.length === 3 ? 3 : 2 };
	} else if (sockStripeShare(season) > 0) {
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
	if (!sameShoe(away, out.shoe)) {
		out.shoeRoad = away;
	}
	if (!made?.cut) {
		out.cut = gear.cut ?? "mid";
	}
	return out;
};
