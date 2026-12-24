import { isSchoolTid } from "../../common/college.ts";
import { PLAYER } from "../../common/constants.ts";
import { bySport } from "../../common/sportFunctions.ts";
import type { Player } from "../../common/types.ts";
import { idb } from "../db/index.ts";
import g from "./g.ts";

// HOW BIG A MAN'S NEWS IS. Not by his rating, which means one thing in one
// league and another in the next, but by where it puts him among everybody
// playing: a star's signing leads the page in any league, and the twelfth
// man's isn't news in any. (And by what he's won: a former MVP is still one.)

// His place in the league, in men a team, and what it's worth. The first few
// are places in all.
const PLACES: [men: (teams: number) => number, fame: number][] = [
	[() => 1, 54],
	[(teams) => teams / 3, 40],
	[(teams) => teams, 27],
	[(teams) => 2.5 * teams, 13],
	[(teams) => 5 * teams, 4],
	[(teams) => 8 * teams, 0],
];
const MOST = 62;
// (Men in a team's rotation, against basketball's.)
const DEPTH = bySport({ default: 1, basketball: 1, football: 4, hockey: 2 });
// Schools are too many for a man a team to be known.
const KNOWN_SCHOOLS = 40;

export type FameScale = (value: number) => number;

export const fameScaleOf = (values: number[], teams: number): FameScale => {
	const sorted = [...values].sort((a, b) => b - a);
	if (sorted.length === 0) {
		return () => 0;
	}
	const points = PLACES.map(([men, fame], i) => {
		const place = men(teams) * (i === 0 ? 1 : DEPTH);
		return {
			value:
				sorted[Math.min(sorted.length, Math.max(1, Math.round(place))) - 1]!,
			fame,
		};
	});
	return (value) => {
		const i = points.findIndex((x) => value >= x.value);
		if (i < 0) {
			return 0;
		}
		const [above, below] = i === 0 ? points : [points[i - 1]!, points[i]!];
		const spread = above!.value - below!.value;
		const share = spread > 0 ? (value - below!.value) / spread : 0;
		return Math.min(MOST, below!.fame + share * (above!.fame - below!.fame));
	};
};

export const fameScale = async (college: boolean) =>
	fameScaleOf(
		(await idb.cache.players.getAll()).flatMap((p) =>
			p.tid >= PLAYER.FREE_AGENT && isSchoolTid(p.tid) === college
				? [p.valueFuzz]
				: [],
		),
		college ? KNOWN_SCHOOLS : g.get("numActiveTeams"),
	);

// What he has won before, for a man no longer at the top.
const STAR = 27;
export const onceA = (
	p: Pick<Player, "awards">,
	fame: number,
	season: number,
) => {
	if (fame >= STAR) {
		return undefined;
	}
	const won = (type: string) =>
		p.awards.some((award) => award.type === type && award.season < season);
	return won("Most Valuable Player")
		? { once: "former MVP", fame: 24 }
		: won("All-Star")
			? { once: "former All-Star", fame: 14 }
			: undefined;
};
