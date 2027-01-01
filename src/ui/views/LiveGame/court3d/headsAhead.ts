import type { ReplayLooks } from "../../../../common/types.ts";
import { isCollegeGid } from "../../../../common/collegeGid.ts";
import { photoOf } from "../../../../common/playerPhoto.ts";
import type { PlayerFace } from "../../../util/playerFaces.ts";
import { local } from "../../../util/local.ts";
import { qualityHere } from "./quality.ts";
import { toWorker } from "../../../util/toWorker.ts";
import { whenFree } from "./aheadAsk.ts";
import { courtFace } from "./courtFace.ts";
import { courtRosterOf, courtTeamsOf } from "./courtInput.ts";
import { crewFor } from "./crewWho.ts";
import { headAhead } from "./faces.ts";
import { LOOK } from "./gpu/look.ts";

// THE HEADS OF A GAME LIKELY TO BE WATCHED NEXT, made before it is and kept on
// the device (see faces.ts headAhead, headStore.ts): a recap's games after the
// one on the screen, the games staged ahead (see prestage.ts, ahead.ts). A clip
// is a few seconds long; its forty heads, made as it came up, were in as it
// ended.
//
// (Everyone there as its court will have him - see courtLooks.ts: the players
// first, then the officials and the coaches, then the rest round the floor.)
type Ahead = Parameters<typeof headAhead>;
const headsOf = async (
	boxScore: any,
): Promise<{ men: Ahead[]; crew: Ahead[] }> => {
	const { gid }: { gid: number } = boxScore;
	const season: number | undefined = boxScore.season;
	const looksThen: ReplayLooks | undefined = boxScore.replayLooks;
	const [home, away] = courtTeamsOf(boxScore.teams, looksThen);
	const roster = courtRosterOf(away, home);
	const asked = roster.filter(({ pid }) => !looksThen?.players[pid]);
	const now: Record<string, PlayerFace> | undefined =
		asked.length > 0
			? await toWorker(
					"main",
					"getPlayerFaces",
					asked.map(({ pid }) => ({
						pid,
						...(season === undefined ? {} : { season }),
					})),
				)
			: undefined;
	const men: Ahead[] = [];
	const crew: Ahead[] = [];
	for (const { pid, team } of roster) {
		const raw = looksThen?.players[pid] ?? now?.[`${pid}:${season ?? ""}`];
		// (A photo's drawn as a silhouette: no head.)
		if (!raw?.face || photoOf(raw.imgURL)) {
			continue;
		}
		const { face, colors } = courtFace(pid, raw, season);
		men.push([face!, colors ?? (team === 0 ? away : home)?.colors]);
	}
	for (const m of crewFor(
		gid,
		away,
		home,
		undefined,
		season,
		isCollegeGid(gid),
	)) {
		const coach = m.role === "coach" || m.role === "assistant";
		(coach || m.role === "ref" ? men : crew).push([
			m.face,
			coach ? (m.team === 0 ? away : home)?.colors : undefined,
		]);
	}
	return { men, crew };
};

const ahead = new Set<string>();
export const headsAhead = async (boxScore: any): Promise<void> => {
	const gid: unknown = boxScore?.gid;
	const key = `${local.getState().lid}|${gid}|${boxScore?.season}`;
	if (!LOOK.head3d || typeof gid !== "number" || ahead.has(key)) {
		return;
	}
	ahead.add(key);
	const { men, crew } = await headsOf(boxScore);
	await Promise.all([...men, ...crew].map((one) => headAhead(...one)));
};

// THE HEADS OF GAMES STILL TO BE PLAYED, the likeliest to be watched first
// (see the worker's courtGamesNext): every game's men before anybody's crew,
// one head at a time while nothing else is on, a breath between them - the
// page in front is being read meanwhile. Each man's is made once for as long
// as he has his face, so all but the first night of it finds most of them
// kept.
const BREATH_MS = 300;
// (One already kept is answered sooner than this: no breath after it.)
const KEPT_MS = 40;
let nights = 0;
export const headsNext = (games: readonly object[]): void => {
	if (!LOOK.head3d) {
		return;
	}
	nights += 1;
	const night = nights;
	const { lid } = local.getState();
	const over = () =>
		night !== nights || local.getState().lid !== lid || !qualityHere().ahead;
	void (async () => {
		const crews: Ahead[] = [];
		const make = async (heads: readonly Ahead[]) => {
			for (const one of heads) {
				await whenFree();
				if (over()) {
					return;
				}
				const from = performance.now();
				await headAhead(...one);
				if (performance.now() - from > KEPT_MS) {
					await new Promise((resolve) => {
						setTimeout(resolve, BREATH_MS);
					});
				}
			}
		};
		for (const game of games) {
			await whenFree();
			if (over()) {
				return;
			}
			const { men, crew } = await headsOf(game);
			crews.push(...crew);
			await make(men);
		}
		await make(crews);
	})().catch((error) => {
		console.error("3D: heads made ahead", error);
	});
};
