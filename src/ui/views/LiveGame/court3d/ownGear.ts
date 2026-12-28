// ALL HE HAS ON, TO BE SAVED: what the game dresses him in, from who he is and
// the season (figure.ts gearFor), said piece by piece the way it is picked
// (common/playerGear.ts). It is what Customize Player shows of him, and what
// is saved once any of it is changed (`whole`) - so that he looks the same
// after as before, but for what was changed.
//
// What goes with the uniform is left to it (his socks' color, his team's
// shoes), and what he wears for an injury to the injury: it comes off again.

import {
	GEAR_BLACK,
	GEAR_WHITE,
	type GearColor,
	type GearShoe,
	type PlayerGear,
	UNIFORM,
} from "../../../../common/playerGear.ts";
import { readShoe } from "../../../../common/realShoes.ts";
import { type Gear, gearColorOf, gearFor, type Kit } from "./figure.ts";
import { nearestSock, SOCK_TOP, sockTopFor } from "./gearEra.ts";
import { leftyOf } from "./lefty.ts";

type TeamColors = readonly [string, string, string];

// A color as it is picked: his team's, where it is one of those - so that it
// follows him - or itself.
export const pickOf = (hex: string, colors: TeamColors): GearColor => {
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

// Which arm a sleeve is on, for a man who shoots with that hand.
export const sleeveArm = (
	arms: "R" | "L" | "RL",
	shoot: "R" | "L",
): "shoot" | "other" | "both" =>
	arms === "RL" ? "both" : arms === shoot ? "shoot" : "other";

export const sameShoe = (a: GearShoe, b: GearShoe): boolean =>
	a.color === b.color &&
	a.sole === b.sole &&
	a.stripe === b.stripe &&
	a.art === b.art;

export const wholeGear = (
	pid: number,
	// The uniforms of his team, on the road and at home.
	kits: readonly [Kit, Kit],
	{
		colors,
		picks,
		realShoe,
		season,
		real,
		age,
	}: {
		colors: TeamColors;
		picks?: PlayerGear;
		realShoe?: string;
		season?: number;
		real?: PlayerGear;
		age?: number;
	},
): PlayerGear => {
	if (picks?.whole) {
		return picks;
	}
	const about = { colors, season, age };
	const [road, home] = kits;
	const hand = picks?.hand ?? real?.hand;

	// His own, before what the real man wore and what was picked. A piece in
	// the color his gear is with both uniforms has none of its own.
	const own = kits.map((kit) =>
		gearFor(pid, kit, { ...about, real: hand ? { hand } : undefined }),
	) as [Gear, Gear];
	const theirs = kits.map((kit) => gearColorOf(pid, kit, season));
	const goesWith = (of: (gear: Gear) => string | undefined) =>
		own.every((gear, i) => of(gear) === theirs[i]);
	const colored = (piece: "sleeve" | "tights" | "wrist" | "knee") =>
		goesWith((gear) => gear[piece]?.color)
			? {}
			: { color: pickOf(own[1][piece]!.color, colors) };
	const { sleeve, tights, wrist, knee, tee, sockTop } = own[1];
	const height = sockTop ?? SOCK_TOP.crew;

	const { marks: _m, brands: _b, hand: _h, ...real_ } = real ?? {};
	const { shoe: realPair, shoeRoad: realRoad, ...man } = real_;
	const out: PlayerGear = {
		...(sleeve && {
			sleeve: {
				arm: sleeveArm(sleeve.arms, leftyOf(pid, hand) ? "L" : "R"),
				length: sleeve.elbow ? "forearm" : "full",
				...colored("sleeve"),
			},
		}),
		...(tights && { tights: { legs: tights.legs, ...colored("tights") } }),
		...(wrist && { wrist: { arms: wrist.arms, ...colored("wrist") } }),
		...(knee && { knee: { legs: knee.legs, ...colored("knee") } }),
		...(tee && {
			tee: goesWith((gear) => gear.tee) ? UNIFORM : pickOf(tee, colors),
		}),
		// (How high he wears them himself - as everybody does that season, the
		// season's.)
		...(Math.abs(height - sockTopFor(season)) > 0.004 && {
			sockTop: nearestSock(height),
		}),
		...man,
	};

	// HIS SHOES, as he has them on with each uniform - unless they are his
	// team's, with both.
	const on = kits.map((kit, i) =>
		gearFor(pid, kit, { ...about, picks, realShoe, real, road: i === 0 }),
	) as [Gear, Gear];
	if (
		realShoe !== undefined ||
		realPair ||
		!(road.teamShoes && home.teamShoes)
	) {
		const pair = (gear: Gear, art: string | undefined): GearShoe => ({
			color: pickOf(gear.shoe, colors),
			sole: pickOf(gear.sole, colors),
			stripe: pickOf(gear.accent ?? GEAR_WHITE, colors),
			...(art === undefined ? {} : { art }),
		});
		out.shoe = pair(on[1], realShoe ?? realPair?.art);
		const away = pair(on[0], realShoe ?? (realRoad ?? realPair)?.art);
		if (!picks?.shoe && !sameShoe(away, out.shoe)) {
			out.shoeRoad = away;
		}
	}
	Object.assign(out, picks);
	// (Shoes that are cut one way, so cut.)
	const art = out.shoe?.art;
	if (!picks?.cut) {
		if (art !== undefined && readShoe(art).cut) {
			delete out.cut;
		} else {
			out.cut = on[1].cut ?? "mid";
		}
	}
	out.whole = true;
	return out;
};
